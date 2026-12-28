package service

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/modelpack/model-csi-driver/pkg/config"
	modelStatus "github.com/modelpack/model-csi-driver/pkg/status"
	"github.com/stretchr/testify/require"
)

func newTestDynamicServerManager(t *testing.T) (*DynamicServerManager, string) {
	t.Helper()
	svc, tmpDir := newNodeService(t)
	rawCfg := &config.RawConfig{
		ServiceName: "test.csi.example.com",
		RootDir:     tmpDir,
	}
	cfg := config.NewWithRaw(rawCfg)
	mgr := NewDynamicServerManager(cfg, svc)
	return mgr, tmpDir
}

func TestDynamicServerManager_CloseServer_NotExists(t *testing.T) {
	mgr, _ := newTestDynamicServerManager(t)
	// Closing a server that doesn't exist should return nil
	err := mgr.CloseServer(context.Background(), "/tmp/nonexistent.sock")
	require.NoError(t, err)
}

func TestDynamicServerManager_CreateServer(t *testing.T) {
	mgr, tmpDir := newTestDynamicServerManager(t)
	sockPath := filepath.Join(tmpDir, "test.sock")

	server, err := mgr.CreateServer(context.Background(), sockPath, "")
	require.NoError(t, err)
	require.NotNil(t, server)

	// cleanup
	_ = mgr.CloseServer(context.Background(), sockPath)
}

func TestDynamicServerManager_CloseServer_AfterCreate(t *testing.T) {
	mgr, tmpDir := newTestDynamicServerManager(t)
	sockPath := filepath.Join(tmpDir, "close-test.sock")

	_, err := mgr.CreateServer(context.Background(), sockPath, "")
	require.NoError(t, err)

	err = mgr.CloseServer(context.Background(), sockPath)
	require.NoError(t, err)

	// Closing again should be a no-op
	err = mgr.CloseServer(context.Background(), sockPath)
	require.NoError(t, err)
}

func TestDynamicServerManager_CreateServer_ExistingReplaced(t *testing.T) {
	mgr, tmpDir := newTestDynamicServerManager(t)
	sockPath := filepath.Join(tmpDir, "replace-test.sock")

	// Create server twice - should replace the existing one
	_, err := mgr.CreateServer(context.Background(), sockPath, "")
	require.NoError(t, err)

	_, err = mgr.CreateServer(context.Background(), sockPath, "")
	require.NoError(t, err)

	_ = mgr.CloseServer(context.Background(), sockPath)
}

func TestDynamicServerManager_RecoverServers_NoVolumesDir(t *testing.T) {
	mgr, _ := newTestDynamicServerManager(t)
	// No volumes dir → should handle gracefully (empty or error)
	// RecoverServers reads volumes dir - if it doesn't exist, it should return error or nil
	err := mgr.RecoverServers(context.Background())
	// Error is expected since volumes dir doesn't exist
	_ = err // may or may not error; just ensure no panic
}

func TestDynamicServerManager_RecoverServers_EmptyDir(t *testing.T) {
	mgr, tmpDir := newTestDynamicServerManager(t)
	// Create empty volumes dir
	volumesDir := filepath.Join(tmpDir, "volumes")
	require.NoError(t, os.MkdirAll(volumesDir, 0750))

	err := mgr.RecoverServers(context.Background())
	require.NoError(t, err)
}

func TestDynamicServerManager_RecoverServers_WithDynamicVolume(t *testing.T) {
	mgr, tmpDir := newTestDynamicServerManager(t)
	volumesDir := filepath.Join(tmpDir, "volumes")
	require.NoError(t, os.MkdirAll(volumesDir, 0750))

	// Create a dynamic volume dir structure
	volumeName := fmt.Sprintf("csi-dyn-test-%d", os.Getpid())
	sockDir := filepath.Join(volumesDir, volumeName, "csi")
	require.NoError(t, os.MkdirAll(sockDir, 0750))

	// Create a status.json in models dir to simulate a running mount
	mountID := "mount-1"
	mountIDDir := mgr.cfg.Get().GetMountIDDirForDynamic(volumeName, mountID)
	require.NoError(t, os.MkdirAll(mountIDDir, 0750))
	statusPath := filepath.Join(mountIDDir, "status.json")
	_, err := mgr.svc.sm.Set(statusPath, modelStatus.Status{
		VolumeName: volumeName,
		MountID:    mountID,
		Reference:  "test/model:latest",
		State:      modelStatus.StatePullSucceeded,
	})
	require.NoError(t, err)

	// None of these may keep the volume above from being recovered.
	require.NoError(t, os.WriteFile(filepath.Join(volumesDir, "a-stray-file"), nil, 0644))
	require.NoError(t, os.WriteFile(filepath.Join(volumesDir, "z-stray-file"), nil, 0644))
	symlinkTarget := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(volumesDir, "csi-a-symlink"), 0750))
	require.NoError(t, os.Symlink(symlinkTarget, filepath.Join(volumesDir, "csi-a-symlink", "csi")))
	require.NoError(t, os.MkdirAll(filepath.Join(volumesDir, "pvc-static"), 0750))

	require.NoError(t, mgr.RecoverServers(context.Background()))
	require.Len(t, mgr.servers, 1)
	sockPath := mgr.cfg.Get().GetCSISockPathForDynamic(volumeName)
	defer func() { _ = mgr.CloseServer(context.Background(), sockPath) }()

	entries, err := os.ReadDir(symlinkTarget)
	require.NoError(t, err)
	require.Empty(t, entries, "must not create a socket behind a symlink")

	code, _ := requestSock(t, sockPath, http.MethodGet, "/api/v1/volumes/"+volumeName+"/mounts", "")
	require.Equal(t, http.StatusOK, code)
	// A recovered server is bound to its volume like a new one.
	code, _ = requestSock(t, sockPath, http.MethodGet, "/api/v1/volumes/other/mounts", "")
	require.Equal(t, http.StatusNotFound, code)
}

// requestSock sends a request to the server listening on sockPath.
func requestSock(t *testing.T, sockPath, method, path, body string) (int, string) {
	t.Helper()
	// Relative to the socket's dir, the full path exceeds the length limit
	// for unix sockets on macOS.
	t.Chdir(filepath.Dir(sockPath))
	client := http.Client{Transport: &http.Transport{
		DisableKeepAlives:     true,
		ExpectContinueTimeout: 5 * time.Second,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", filepath.Base(sockPath))
		},
	}}
	req, err := http.NewRequest(method, "http://unix"+path, strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	if body != "" {
		// Lets the server refuse a large body before it is sent. Otherwise
		// the write may fail before the response is read.
		req.Header.Set("Expect", "100-continue")
	}
	resp, err := client.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, string(data)
}

func TestDynamicServer_OnlyServesItsVolume(t *testing.T) {
	svc, tmpDir := newNodeService(t)
	mgr := svc.DynamicServerManager
	for _, volumeName := range []string{"csi-own", "csi-other"} {
		require.NoError(t, os.MkdirAll(svc.cfg.Get().GetMountIDDirForDynamic(volumeName, "m1"), 0755))
	}
	sockPath := filepath.Join(tmpDir, "own.sock")
	_, err := mgr.CreateServer(context.Background(), sockPath, "csi-own")
	require.NoError(t, err)
	defer func() { _ = mgr.CloseServer(context.Background(), sockPath) }()

	other := "/api/v1/volumes/csi-other/mounts"
	for _, tt := range []struct{ method, path, body string }{
		{http.MethodPost, other, `{"mount_id":"m2","reference":"test/model:v1"}`},
		{http.MethodGet, other, ""},
		{http.MethodGet, other + "/m1", ""},
		{http.MethodDelete, other + "/m1", ""},
	} {
		code, body := requestSock(t, sockPath, tt.method, tt.path, tt.body)
		require.Equal(t, http.StatusNotFound, code, "%s %s", tt.method, tt.path)
		require.Contains(t, body, ERR_CODE_NOT_FOUND)
	}
	require.DirExists(t, svc.cfg.Get().GetMountIDDirForDynamic("csi-other", "m1"))

	code, _ := requestSock(t, sockPath, http.MethodGet, "/api/v1/volumes/csi-own/mounts", "")
	require.Equal(t, http.StatusOK, code)
	code, _ = requestSock(t, sockPath, http.MethodDelete, "/api/v1/volumes/csi-own/mounts/m1", "")
	require.Equal(t, http.StatusNoContent, code)
}

func TestDynamicServer_LimitsRequestBody(t *testing.T) {
	mgr, tmpDir := newTestDynamicServerManager(t)
	sockPath := filepath.Join(tmpDir, "limit.sock")
	_, err := mgr.CreateServer(context.Background(), sockPath, "csi-own")
	require.NoError(t, err)
	defer func() { _ = mgr.CloseServer(context.Background(), sockPath) }()

	body := `{"mount_id":"m1","reference":"` + strings.Repeat("a", 2<<20) + `"}`
	code, _ := requestSock(t, sockPath, http.MethodPost, "/api/v1/volumes/csi-own/mounts", body)
	require.Equal(t, http.StatusRequestEntityTooLarge, code)
}
