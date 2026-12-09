package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestValidateMirrors(t *testing.T) {
	require.NoError(t, validateMirrors(nil))
	require.NoError(t, validateMirrors(map[string][]string{
		"docker.io": {"https://harbor.example.com/dockerhub", "http://10.0.0.1:5000"},
		"ghcr.io":   {"harbor.example.com/ghcr"},
	}))

	err := validateMirrors(map[string][]string{"docker.io": {"ftp://bad"}})
	require.ErrorContains(t, err, "pull_config.mirrors[docker.io]")

	err = validateMirrors(map[string][]string{
		"docker.io":            {"https://a.example.com"},
		"registry-1.docker.io": {"https://b.example.com"},
	})
	require.ErrorContains(t, err, "refer to the same registry")
}

func TestParse_Mirrors(t *testing.T) {
	t.Setenv("X_CSI_MODE", "node")
	t.Setenv("CSI_NODE_ID", "test-node")
	// parse exports DOCKER_CONFIG; registering it here restores it afterwards.
	t.Setenv("DOCKER_CONFIG", os.Getenv("DOCKER_CONFIG"))

	write := func(t *testing.T, content string) string {
		path := filepath.Join(t.TempDir(), "config.yaml")
		require.NoError(t, os.WriteFile(path, []byte(content), 0644))
		return path
	}
	base := "service_name: test\nroot_dir: /tmp/model-csi\ncsi_endpoint: unix:///tmp/csi.sock\n"

	cfg, err := parse(write(t, base+`
pull_config:
  registry_config_path: /etc/containerd/certs.d
  mirrors:
    docker.io:
      - https://harbor.example.com/dockerhub
`))
	require.NoError(t, err)
	require.Equal(t, "/etc/containerd/certs.d", cfg.PullConfig.RegistryConfigPath)
	require.Equal(t, []string{"https://harbor.example.com/dockerhub"}, cfg.PullConfig.Mirrors["docker.io"])

	_, err = parse(write(t, base+`
pull_config:
  mirrors:
    docker.io:
      - ftp://bad
`))
	require.Error(t, err)
}
