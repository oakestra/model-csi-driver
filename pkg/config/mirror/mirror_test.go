package mirror

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/distribution/reference"
	"github.com/stretchr/testify/require"
)

func rewriteAll(t *testing.T, ref string, mirrors map[string][]string, hostsDir string) []string {
	t.Helper()
	named, endpoints, err := Endpoints(ref, mirrors, hostsDir)
	require.NoError(t, err)
	refs := []string{}
	for _, ep := range endpoints {
		refs = append(refs, ep.Rewrite(named))
	}
	return refs
}

func writeHosts(t *testing.T, dir, registry, content string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, registry), 0755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, registry, hostsFileName), []byte(content), 0644))
}

func TestParseEndpoint(t *testing.T) {
	tests := []struct {
		raw      string
		expected Endpoint
	}{
		{"https://harbor.example.com/dockerhub-proxy", Endpoint{Host: "harbor.example.com", Prefix: "dockerhub-proxy"}},
		{"harbor.example.com/a/b/", Endpoint{Host: "harbor.example.com", Prefix: "a/b"}},
		{"http://10.0.0.1:5000", Endpoint{Host: "10.0.0.1:5000", PlainHTTP: true}},
	}
	for _, tt := range tests {
		ep, err := ParseEndpoint(tt.raw)
		require.NoError(t, err, tt.raw)
		require.Equal(t, tt.expected, ep, tt.raw)
	}

	for _, raw := range []string{"ftp://mirror.example.com", "https://", "https://m.example.com?ns=docker.io", "http://[::1"} {
		_, err := ParseEndpoint(raw)
		require.Error(t, err, raw)
	}
}

func TestEndpointString(t *testing.T) {
	require.Equal(t, "https://h.io/p", Endpoint{Host: "h.io", Prefix: "p"}.String())
	require.Equal(t, "http://h.io", Endpoint{Host: "h.io", PlainHTTP: true}.String())
}

func TestEndpointRewrite(t *testing.T) {
	ep := Endpoint{Host: "harbor.example.com", Prefix: "proxy"}
	tests := map[string]string{
		"ghcr.io/org/model:v1": "harbor.example.com/proxy/org/model:v1",
		"model":                "harbor.example.com/proxy/library/model:latest",
		"localhost:5000/m@sha256:0123456789012345678901234567890123456789012345678901234567890123": "harbor.example.com/proxy/m@sha256:0123456789012345678901234567890123456789012345678901234567890123",
	}
	for in, expected := range tests {
		named, err := reference.ParseDockerRef(in)
		require.NoError(t, err)
		require.Equal(t, expected, ep.Rewrite(named), in)
	}
}

func TestNormalizeRegistry(t *testing.T) {
	require.Equal(t, "docker.io", NormalizeRegistry("registry-1.docker.io"))
	require.Equal(t, "docker.io", NormalizeRegistry("index.docker.io"))
	require.Equal(t, "ghcr.io", NormalizeRegistry("ghcr.io"))
}

func TestEndpoints_ConfigMirrors(t *testing.T) {
	mirrors := map[string][]string{
		"registry-1.docker.io": {"https://harbor.example.com/dockerhub", "http://cache.local:5000"},
		"ghcr.io":              {"harbor.example.com/ghcr"},
	}

	require.Equal(t, []string{
		"harbor.example.com/dockerhub/library/model:v1",
		"cache.local:5000/library/model:v1",
	}, rewriteAll(t, "docker.io/library/model:v1", mirrors, ""))
	require.Equal(t, []string{"harbor.example.com/ghcr/org/m:v1"}, rewriteAll(t, "ghcr.io/org/m:v1", mirrors, ""))
	require.Empty(t, rewriteAll(t, "quay.io/org/m:v1", mirrors, ""))

	_, _, err := Endpoints("docker.io/x:v1", map[string][]string{"docker.io": {"ftp://bad"}}, "")
	require.Error(t, err)

	_, _, err = Endpoints(":::bad", nil, "")
	require.Error(t, err)
}

func TestEndpoints_ConfigMirrorsWinOverHostsDir(t *testing.T) {
	dir := t.TempDir()
	writeHosts(t, dir, "ghcr.io", `[host."https://from-hosts.example.com"]`)

	refs := rewriteAll(t, "ghcr.io/org/m:v1", map[string][]string{"ghcr.io": {"https://from-config.example.com"}}, dir)
	require.Equal(t, []string{"from-config.example.com/org/m:v1"}, refs)
}

func TestEndpoints_HostsDir(t *testing.T) {
	dir := t.TempDir()
	writeHosts(t, dir, "docker.io", `
server = "https://registry-1.docker.io"

[host."https://z-first.example.com"]
  capabilities = ["pull", "resolve"]

[host."https://harbor.example.com/v2/dockerhub-proxy"]
  capabilities = ["pull", "resolve"]
  override_path = true

[host."http://a-last.example.com:5000"]
`)

	// File order is kept, independent of key sorting.
	require.Equal(t, []string{
		"z-first.example.com/library/model:v1",
		"harbor.example.com/dockerhub-proxy/library/model:v1",
		"a-last.example.com:5000/library/model:v1",
	}, rewriteAll(t, "model:v1", nil, dir))

	named, endpoints, err := Endpoints("model:v1", nil, dir)
	require.NoError(t, err)
	require.NotNil(t, named)
	require.True(t, endpoints[2].PlainHTTP)
	require.False(t, endpoints[0].PlainHTTP)
}

func TestEndpoints_HostsDirDefaultAndMissing(t *testing.T) {
	dir := t.TempDir()
	require.Empty(t, rewriteAll(t, "ghcr.io/org/m:v1", nil, dir))
	require.Empty(t, rewriteAll(t, "ghcr.io/org/m:v1", nil, filepath.Join(dir, "does-not-exist")))

	writeHosts(t, dir, defaultHostsDir, `[host."https://catch-all.example.com"]`)
	require.Equal(t, []string{"catch-all.example.com/org/m:v1"}, rewriteAll(t, "ghcr.io/org/m:v1", nil, dir))
}

func TestEndpoints_HostsDirCapabilities(t *testing.T) {
	dir := t.TempDir()
	writeHosts(t, dir, "ghcr.io", `
[host."https://pull-only.example.com"]
  capabilities = ["pull"]
[host."https://push-only.example.com"]
  capabilities = ["push"]
`)

	require.Empty(t, rewriteAll(t, "ghcr.io/org/m:v1", nil, dir))

	digestRef := "ghcr.io/org/m@sha256:0123456789012345678901234567890123456789012345678901234567890123"
	require.Equal(t, []string{
		"pull-only.example.com/org/m@sha256:0123456789012345678901234567890123456789012345678901234567890123",
	}, rewriteAll(t, digestRef, nil, dir))
}

func TestEndpoints_HostsDirErrors(t *testing.T) {
	tests := map[string]string{
		"invalid toml":         `[host."https://x`,
		"path without v2 root": `[host."https://x.example.com/some/path"]`,
		"override without v2": `[host."https://x.example.com/proxy"]
  override_path = true`,
	}
	for name, content := range tests {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			writeHosts(t, dir, "ghcr.io", content)
			_, _, err := Endpoints("ghcr.io/org/m:v1", nil, dir)
			require.Error(t, err)
		})
	}
}

func TestEndpoints_HostsDirUnreadable(t *testing.T) {
	dir := t.TempDir()
	// A directory where the file should be makes the read fail with an error
	// other than "not exist".
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "ghcr.io", hostsFileName), 0755))
	_, _, err := Endpoints("ghcr.io/org/m:v1", nil, dir)
	require.Error(t, err)
}

func TestHostsEndpoint(t *testing.T) {
	tests := []struct {
		server   string
		override bool
		expected Endpoint
	}{
		{"https://m.example.com", false, Endpoint{Host: "m.example.com"}},
		{"m.example.com", false, Endpoint{Host: "m.example.com"}},
		{"https://m.example.com/v2", true, Endpoint{Host: "m.example.com"}},
		{"https://m.example.com/v2/a/b/", true, Endpoint{Host: "m.example.com", Prefix: "a/b"}},
	}
	for _, tt := range tests {
		ep, err := hostsEndpoint(tt.server, tt.override)
		require.NoError(t, err, tt.server)
		require.Equal(t, tt.expected, ep, tt.server)
	}

	_, err := hostsEndpoint("https://m.example.com/v2x", true)
	require.Error(t, err)
	_, err = hostsEndpoint("https://m.example.com/%zz", false)
	require.Error(t, err)
}
