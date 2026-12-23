package service

import (
	"context"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"syscall"
	"testing"
	"time"

	"github.com/agiledragon/gomonkey/v2"
	modctlBackend "github.com/modelpack/modctl/pkg/backend"
	"github.com/modelpack/model-csi-driver/pkg/config"
	"github.com/modelpack/model-csi-driver/pkg/config/auth"
	"github.com/modelpack/model-csi-driver/pkg/status"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"
	"oras.land/oras-go/v2/errdef"
	"oras.land/oras-go/v2/registry/remote/errcode"
)

// patchInspect makes inspection succeed only for the references in ok and
// records every reference that was inspected.
func patchInspect(t *testing.T, ok ...string) *[]string {
	t.Helper()
	penalizedMirrors = &mirrorPenalties{until: map[string]time.Time{}}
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

	p := &puller{hook: status.NewHook(context.Background(), ""), pullCfg: &config.PullConfig{
		Concurrency: 1,
		Mirrors:     map[string][]string{"ghcr.io": {"https://harbor.example.com/proxy"}},
	}}
	err := p.Pull(context.Background(), "ghcr.io/org/m:v1", filepath.Join(t.TempDir(), "model"), true, nil)
	require.NoError(t, err)
	require.Equal(t, "harbor.example.com/proxy/org/m:v1", patternsRef)
}

func TestResolveModelArtifact_PenalizedMirrorsGoBehindUpstream(t *testing.T) {
	const down, upstream = "down.example.com/org/m:v1", "ghcr.io/org/m:v1"
	cfg := &config.PullConfig{Mirrors: map[string][]string{"ghcr.io": {"https://down.example.com"}}}
	resolve := func() string {
		m, err := resolveModelArtifact(context.Background(), nil, &auth.PassKeyChain{}, cfg, upstream)
		require.NoError(t, err)
		return m.Reference
	}

	inspected := patchInspect(t, upstream)
	require.Equal(t, upstream, resolve())
	require.Equal(t, []string{down}, *inspected)

	// The mirror is not asked again as long as upstream works.
	require.Equal(t, upstream, resolve())
	require.Equal(t, []string{down, upstream}, *inspected)

	oldTTL := mirrorPenaltyTTL
	defer func() { mirrorPenaltyTTL = oldTTL }()
	mirrorPenaltyTTL = 0
	penalizedMirrors.add("https://down.example.com")
	*inspected = nil
	require.Equal(t, upstream, resolve())
	require.Equal(t, []string{down}, *inspected, "expired")
}

func TestResolveModelArtifact_PenalizedMirrorWhenUpstreamIsUnreachable(t *testing.T) {
	const mirrored = "m.example.com/org/m:v1"
	patchInspect(t, mirrored)
	penalizedMirrors.add("https://m.example.com")
	cfg := &config.PullConfig{Mirrors: map[string][]string{"ghcr.io": {"https://m.example.com"}}}

	m, err := resolveModelArtifact(context.Background(), nil, &auth.PassKeyChain{}, cfg, "ghcr.io/org/m:v1")
	require.NoError(t, err)
	require.Equal(t, mirrored, m.Reference)
}

func TestEndpointResolver_UpstreamIsLastResort(t *testing.T) {
	patchInspect(t)
	penalizedMirrors.add("https://m.example.com")
	cfg := &config.PullConfig{Mirrors: map[string][]string{"ghcr.io": {"https://m.example.com"}}}

	resolver, err := newEndpointResolver(context.Background(), nil, &auth.PassKeyChain{}, cfg, "ghcr.io/org/m:v1")
	require.NoError(t, err)
	m, err := resolver.next(context.Background())
	require.NoError(t, err)
	require.Equal(t, "ghcr.io/org/m:v1", m.Reference)
	require.False(t, resolver.hasNext())
}

func TestIsPermanentError(t *testing.T) {
	response := func(code int) error {
		return errors.Wrap(&errcode.ErrorResponse{URL: &url.URL{}, StatusCode: code}, "pull")
	}
	for _, err := range []error{
		response(401), response(403), response(404), errors.Wrap(errdef.ErrNotFound, "x"),
		errors.Wrap(&os.PathError{Op: "write", Err: syscall.ENOSPC}, "x"), errors.Wrap(syscall.ENOSPC, "x"),
	} {
		require.True(t, isPermanentError(err), err)
	}
	for _, err := range []error{
		response(500), response(503), response(429), context.DeadlineExceeded, io.ErrUnexpectedEOF,
		&net.OpError{Op: "read", Err: syscall.ECONNRESET},
	} {
		require.False(t, isPermanentError(err), err)
	}
}
