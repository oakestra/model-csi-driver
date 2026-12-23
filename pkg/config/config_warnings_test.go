package config

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/modelpack/model-csi-driver/pkg/logger"
	"github.com/stretchr/testify/require"
)

// parseWithLog parses a minimal node config plus extra and returns what was
// logged meanwhile.
func parseWithLog(t *testing.T, extra string) (*RawConfig, string) {
	t.Helper()
	t.Setenv("X_CSI_MODE", "node")
	t.Setenv("CSI_NODE_ID", "test-node")
	// parse exports DOCKER_CONFIG; registering it here restores it afterwards.
	t.Setenv("DOCKER_CONFIG", os.Getenv("DOCKER_CONFIG"))

	log := logger.Logger()
	out := log.Out
	defer log.SetOutput(out)
	var buf bytes.Buffer
	log.SetOutput(&buf)

	path := filepath.Join(t.TempDir(), "config.yaml")
	content := "service_name: test\nroot_dir: /tmp/model-csi\ncsi_endpoint: unix:///tmp/csi.sock\n" + extra
	require.NoError(t, os.WriteFile(path, []byte(content), 0644))
	cfg, err := parse(path)
	require.NoError(t, err)
	return cfg, buf.String()
}

func TestParse_WarnsAboutUnknownKeys(t *testing.T) {
	cfg, log := parseWithLog(t, "pull_config:\n  proxyUrl: http://x\n  concurrency: 7\n")
	require.Contains(t, log, "proxyUrl")
	require.Equal(t, uint(7), cfg.PullConfig.Concurrency, "the rest of the config still applies")

	_, log = parseWithLog(t, "pull_config:\n  proxy_url: http://x\n")
	require.NotContains(t, log, "unknown")
}

func TestParse_WarnsAboutMissingRegistryConfigPath(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "certs.d")
	_, log := parseWithLog(t, "pull_config:\n  registry_config_path: "+missing+"\n")
	require.Contains(t, log, missing)

	_, log = parseWithLog(t, "pull_config:\n  registry_config_path: "+t.TempDir()+"\n")
	require.NotContains(t, log, "registry_config_path")
}

func TestParse_RaisesLowPullLayerTimeout(t *testing.T) {
	for value, want := range map[string]uint{"0": 0, "5": MinPullLayerTimeoutInSeconds, "300": 300} {
		cfg, _ := parseWithLog(t, "pull_config:\n  pull_layer_timeout_in_seconds: "+value+"\n")
		require.Equal(t, want, cfg.PullConfig.PullLayerTimeoutInSeconds)
	}
}
