package service

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/agiledragon/gomonkey/v2"
	modctlBackend "github.com/modelpack/modctl/pkg/backend"
	"github.com/modelpack/model-csi-driver/pkg/config"
	"github.com/modelpack/model-csi-driver/pkg/config/auth"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"
)

// patchInspect makes inspection succeed only for the references in ok and
// records every reference that was inspected.
func patchInspect(t *testing.T, ok ...string) *[]string {
	t.Helper()
	inspected := &[]string{}
	patches := gomonkey.ApplyPrivateMethod(reflect.TypeOf(&ModelArtifact{}), "inspectWithRetry",
		func(_ *ModelArtifact, _ context.Context, ref string, _ int) (*modctlBackend.InspectedModelArtifact, error) {
			*inspected = append(*inspected, ref)
			for _, r := range ok {
				if r == ref {
					return &modctlBackend.InspectedModelArtifact{ID: ref}, nil
				}
			}
			return nil, errors.New("not found")
		})
	t.Cleanup(patches.Reset)
	return inspected
}

func TestResolveModelArtifact_NoMirrors(t *testing.T) {
	inspected := patchInspect(t)
	keyChain := &auth.PassKeyChain{ServerScheme: "http"}

	for _, cfg := range []*config.PullConfig{nil, {}} {
		m, err := resolveModelArtifact(context.Background(), nil, keyChain, cfg, "ghcr.io/org/m:v1")
		require.NoError(t, err)
		require.Equal(t, "ghcr.io/org/m:v1", m.Reference)
		require.True(t, m.plainHTTP)
	}
	require.Empty(t, *inspected, "no probe without mirrors")
}

func TestResolveModelArtifact_FirstWorkingMirror(t *testing.T) {
	inspected := patchInspect(t, "second.example.com/org/m:v1")
	cfg := &config.PullConfig{Mirrors: map[string][]string{
		"ghcr.io": {"https://first.example.com/proxy", "http://second.example.com", "https://third.example.com"},
	}}

	m, err := resolveModelArtifact(context.Background(), nil, &auth.PassKeyChain{}, cfg, "ghcr.io/org/m:v1")
	require.NoError(t, err)
	require.Equal(t, "second.example.com/org/m:v1", m.Reference)
	require.True(t, m.plainHTTP)
	require.Equal(t, []string{"first.example.com/proxy/org/m:v1", "second.example.com/org/m:v1"}, *inspected)

	// The probe result is kept, so asking for the artifact does not inspect again.
	artifact, err := m.Artifact(context.Background())
	require.NoError(t, err)
	require.Equal(t, "second.example.com/org/m:v1", artifact.ID)
	require.Len(t, *inspected, 2)
}

func TestResolveModelArtifact_FallbackToUpstream(t *testing.T) {
	patchInspect(t)
	cfg := &config.PullConfig{Mirrors: map[string][]string{"ghcr.io": {"https://down.example.com"}}}

	m, err := resolveModelArtifact(context.Background(), nil, &auth.PassKeyChain{ServerScheme: "https"}, cfg, "ghcr.io/org/m:v1")
	require.NoError(t, err)
	require.Equal(t, "ghcr.io/org/m:v1", m.Reference)
	require.False(t, m.plainHTTP)
}

func TestResolveModelArtifact_BrokenHostsFileFallsBack(t *testing.T) {
	inspected := patchInspect(t)
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "ghcr.io"), 0755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "ghcr.io", "hosts.toml"), []byte(`[host."https://x`), 0644))

	m, err := resolveModelArtifact(context.Background(), nil, &auth.PassKeyChain{}, &config.PullConfig{RegistryConfigPath: dir}, "ghcr.io/org/m:v1")
	require.NoError(t, err)
	require.Equal(t, "ghcr.io/org/m:v1", m.Reference)
	require.Empty(t, *inspected)
}

func TestResolveModelArtifact_CanceledContext(t *testing.T) {
	patchInspect(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cfg := &config.PullConfig{Mirrors: map[string][]string{"ghcr.io": {"https://m.example.com"}}}

	_, err := resolveModelArtifact(ctx, nil, &auth.PassKeyChain{}, cfg, "ghcr.io/org/m:v1")
	require.ErrorIs(t, err, context.Canceled)
}

func TestPullerPull_UsesMirror(t *testing.T) {
	patchInspect(t, "harbor.example.com/proxy/org/m:v1")
	patches := gomonkey.NewPatches()
	defer patches.Reset()

	patches.ApplyFunc(auth.GetKeyChainByRef, func(string) (*auth.PassKeyChain, error) {
		return &auth.PassKeyChain{}, nil
	})
	patches.ApplyFunc(modctlBackend.New, func(string) (modctlBackend.Backend, error) {
		return nil, nil
	})
	var patternsRef string
	patches.ApplyMethod(reflect.TypeOf(&ModelArtifact{}), "GetPatterns", func(m *ModelArtifact, _ context.Context, _ bool, _ []string) ([]string, int, error) {
		patternsRef = m.Reference
		return nil, 1, nil
	})

	p := &puller{pullCfg: &config.PullConfig{
		Concurrency: 1,
		Mirrors:     map[string][]string{"ghcr.io": {"https://harbor.example.com/proxy"}},
	}}
	err := p.Pull(context.Background(), "ghcr.io/org/m:v1", filepath.Join(t.TempDir(), "model"), true, nil)
	require.NoError(t, err)
	require.Equal(t, "harbor.example.com/proxy/org/m:v1", patternsRef)
}
