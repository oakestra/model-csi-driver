package service

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/modelpack/model-csi-driver/pkg/config"
	"github.com/modelpack/model-csi-driver/pkg/status"
	pkgerrors "github.com/pkg/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	grpcStatus "google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
)

// newNodeService creates a Service wired up for node-mode testing.
func newNodeService(t *testing.T) (*Service, string) {
	t.Helper()
	tmpDir := t.TempDir()
	rawCfg := &config.RawConfig{
		ServiceName: "test.csi.example.com",
		NodeID:      "test-node-1",
		RootDir:     tmpDir,
	}
	cfg := config.NewWithRaw(rawCfg)
	sm, err := status.NewStatusManager()
	require.NoError(t, err)
	worker, err := NewWorker(cfg, sm)
	require.NoError(t, err)
	svc := &Service{cfg: cfg, sm: sm, worker: worker}
	svc.DynamicServerManager = NewDynamicServerManager(cfg, svc)
	return svc, tmpDir
}

// ─── Simple stub controller methods ────────────────────────────────────────────

func TestControllerPublishVolume(t *testing.T) {
	svc := newTestService(t)
	resp, err := svc.ControllerPublishVolume(context.Background(), &csi.ControllerPublishVolumeRequest{})
	require.NoError(t, err)
	require.NotNil(t, resp)
}

func TestControllerUnpublishVolume(t *testing.T) {
	svc := newTestService(t)
	resp, err := svc.ControllerUnpublishVolume(context.Background(), &csi.ControllerUnpublishVolumeRequest{})
	require.NoError(t, err)
	require.NotNil(t, resp)
}

func TestValidateVolumeCapabilities_Unimplemented(t *testing.T) {
	svc := newTestService(t)
	_, err := svc.ValidateVolumeCapabilities(context.Background(), &csi.ValidateVolumeCapabilitiesRequest{})
	require.Error(t, err)
	st, _ := grpcStatus.FromError(err)
	require.Equal(t, codes.Unimplemented, st.Code())
}

func TestGetCapacity_Unimplemented(t *testing.T) {
	svc := newTestService(t)
	_, err := svc.GetCapacity(context.Background(), &csi.GetCapacityRequest{})
	require.Error(t, err)
	st, _ := grpcStatus.FromError(err)
	require.Equal(t, codes.Unimplemented, st.Code())
}

func TestControllerGetCapabilities(t *testing.T) {
	svc := newTestService(t)
	resp, err := svc.ControllerGetCapabilities(context.Background(), &csi.ControllerGetCapabilitiesRequest{})
	require.NoError(t, err)
	require.NotEmpty(t, resp.Capabilities)
}

func TestCreateSnapshot_Unimplemented(t *testing.T) {
	svc := newTestService(t)
	_, err := svc.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{})
	require.Error(t, err)
	st, _ := grpcStatus.FromError(err)
	require.Equal(t, codes.Unimplemented, st.Code())
}

func TestDeleteSnapshot_Unimplemented(t *testing.T) {
	svc := newTestService(t)
	_, err := svc.DeleteSnapshot(context.Background(), &csi.DeleteSnapshotRequest{})
	require.Error(t, err)
	st, _ := grpcStatus.FromError(err)
	require.Equal(t, codes.Unimplemented, st.Code())
}

func TestListSnapshots_Unimplemented(t *testing.T) {
	svc := newTestService(t)
	_, err := svc.ListSnapshots(context.Background(), &csi.ListSnapshotsRequest{})
	require.Error(t, err)
	st, _ := grpcStatus.FromError(err)
	require.Equal(t, codes.Unimplemented, st.Code())
}

func TestControllerExpandVolume_Unimplemented(t *testing.T) {
	svc := newTestService(t)
	_, err := svc.ControllerExpandVolume(context.Background(), &csi.ControllerExpandVolumeRequest{})
	require.Error(t, err)
	st, _ := grpcStatus.FromError(err)
	require.Equal(t, codes.Unimplemented, st.Code())
}

// ─── getDynamicVolume / ListDynamicVolumes ─────────────────────────────────────

func TestGetDynamicVolume_NotFound(t *testing.T) {
	svc, _ := newNodeService(t)
	_, err := svc.GetDynamicVolume(context.Background(), "csi-vol", "mount-1")
	require.Error(t, err)
}

func TestGetDynamicVolume_Found(t *testing.T) {
	svc, tmpDir := newNodeService(t)

	volumeName := "csi-vol-1"
	mountID := "mount-abc"
	_ = tmpDir

	mountIDDir := svc.cfg.Get().GetMountIDDirForDynamic(volumeName, mountID)
	require.NoError(t, os.MkdirAll(mountIDDir, 0755))
	statusPath := filepath.Join(mountIDDir, "status.json")
	_, err := svc.sm.Set(statusPath, status.Status{
		Reference: "registry/model:v1",
		State:     status.StatePullSucceeded,
	})
	require.NoError(t, err)

	st, err := svc.GetDynamicVolume(context.Background(), volumeName, mountID)
	require.NoError(t, err)
	require.Equal(t, "registry/model:v1", st.Reference)
}

func TestListDynamicVolumes_EmptyDir(t *testing.T) {
	svc, _ := newNodeService(t)

	// Non-existent directory should return error.
	_, err := svc.ListDynamicVolumes(context.Background(), "csi-vol-nonexistent")
	require.Error(t, err)
}

func TestListDynamicVolumes_WithItems(t *testing.T) {
	svc, _ := newNodeService(t)

	volumeName := "csi-list-vol"

	// Create two mounts.
	for _, mountID := range []string{"mount-1", "mount-2"} {
		mountIDDir := svc.cfg.Get().GetMountIDDirForDynamic(volumeName, mountID)
		require.NoError(t, os.MkdirAll(mountIDDir, 0755))
		statusPath := filepath.Join(mountIDDir, "status.json")
		_, err := svc.sm.Set(statusPath, status.Status{
			MountID:   mountID,
			Reference: "reg/model:v1",
			State:     status.StatePullSucceeded,
		})
		require.NoError(t, err)
	}

	statuses, err := svc.ListDynamicVolumes(context.Background(), volumeName)
	require.NoError(t, err)
	require.Len(t, statuses, 2)
}

// ─── localCreateVolume validation ──────────────────────────────────────────────

func TestLocalCreateVolume_MissingVolumeName(t *testing.T) {
	svc, _ := newNodeService(t)
	_, _, err := svc.localCreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "",
	})
	require.Error(t, err)
	st, _ := grpcStatus.FromError(err)
	require.Equal(t, codes.InvalidArgument, st.Code())
}

func TestLocalCreateVolume_MissingModelType(t *testing.T) {
	svc, _ := newNodeService(t)
	_, _, err := svc.localCreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name:       "pvc-test",
		Parameters: map[string]string{},
	})
	require.Error(t, err)
	st, _ := grpcStatus.FromError(err)
	require.Equal(t, codes.InvalidArgument, st.Code())
}

func TestLocalCreateVolume_MissingReference(t *testing.T) {
	svc, _ := newNodeService(t)
	_, _, err := svc.localCreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "pvc-test",
		Parameters: map[string]string{
			svc.cfg.Get().ParameterKeyType(): "image",
		},
	})
	require.Error(t, err)
	st, _ := grpcStatus.FromError(err)
	require.Equal(t, codes.InvalidArgument, st.Code())
}

func TestLocalCreateVolume_UnsupportedModelType(t *testing.T) {
	svc, _ := newNodeService(t)
	_, _, err := svc.localCreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "pvc-test",
		Parameters: map[string]string{
			svc.cfg.Get().ParameterKeyType():      "oci",
			svc.cfg.Get().ParameterKeyReference(): "registry/model:v1",
		},
	})
	require.Error(t, err)
	st, _ := grpcStatus.FromError(err)
	require.Equal(t, codes.InvalidArgument, st.Code())
}

func TestLocalCreateVolume_InvalidCheckDiskQuota(t *testing.T) {
	svc, _ := newNodeService(t)
	_, _, err := svc.localCreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "pvc-test",
		Parameters: map[string]string{
			svc.cfg.Get().ParameterKeyType():           "image",
			svc.cfg.Get().ParameterKeyReference():      "registry/model:v1",
			svc.cfg.Get().ParameterKeyCheckDiskQuota(): "invalid",
		},
	})
	require.Error(t, err)
	st, _ := grpcStatus.FromError(err)
	require.Equal(t, codes.InvalidArgument, st.Code())
}

func TestLocalCreateVolume_InvalidExcludeModelWeights(t *testing.T) {
	svc, _ := newNodeService(t)
	_, _, err := svc.localCreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "pvc-test",
		Parameters: map[string]string{
			svc.cfg.Get().ParameterKeyType():                 "image",
			svc.cfg.Get().ParameterKeyReference():            "registry/model:v1",
			svc.cfg.Get().ParameterKeyExcludeModelWeights():  "notabool",
		},
	})
	require.Error(t, err)
	st, _ := grpcStatus.FromError(err)
	require.Equal(t, codes.InvalidArgument, st.Code())
}

func TestLocalCreateVolume_InvalidExcludeFilePatterns(t *testing.T) {
	svc, _ := newNodeService(t)
	_, _, err := svc.localCreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "pvc-test",
		Parameters: map[string]string{
			svc.cfg.Get().ParameterKeyType():                "image",
			svc.cfg.Get().ParameterKeyReference():           "registry/model:v1",
			svc.cfg.Get().ParameterKeyExcludeFilePatterns(): `not-valid-json`,
		},
	})
	require.Error(t, err)
	st, _ := grpcStatus.FromError(err)
	require.Equal(t, codes.InvalidArgument, st.Code())
}

// ─── localDeleteVolume validation ──────────────────────────────────────────────

func TestLocalDeleteVolume_EmptyVolumeID(t *testing.T) {
	svc, _ := newNodeService(t)
	_, _, err := svc.localDeleteVolume(context.Background(), &csi.DeleteVolumeRequest{VolumeId: ""})
	require.Error(t, err)
	st, _ := grpcStatus.FromError(err)
	require.Equal(t, codes.InvalidArgument, st.Code())
}

func TestLocalDeleteVolume_StaticVolume_NonExistent(t *testing.T) {
	svc, _ := newNodeService(t)
	resp, _, err := svc.localDeleteVolume(context.Background(), &csi.DeleteVolumeRequest{VolumeId: "pvc-nonexistent"})
	require.NoError(t, err)
	require.NotNil(t, resp)
}

func TestLocalDeleteVolume_DynamicVolume_NonExistent(t *testing.T) {
	svc, _ := newNodeService(t)
	resp, _, err := svc.localDeleteVolume(context.Background(), &csi.DeleteVolumeRequest{
		VolumeId: "csi-vol/mount-abc",
	})
	require.NoError(t, err)
	require.NotNil(t, resp)
}

func TestLocalDeleteVolume_InvalidFormat(t *testing.T) {
	svc, _ := newNodeService(t)
	_, _, err := svc.localDeleteVolume(context.Background(), &csi.DeleteVolumeRequest{
		VolumeId: "a/b/c",
	})
	require.Error(t, err)
	st, _ := grpcStatus.FromError(err)
	require.Equal(t, codes.InvalidArgument, st.Code())
}

func TestPathTraversalIsRejected(t *testing.T) {
	svc, tmpDir := newNodeService(t)
	ctx := context.Background()
	keep := filepath.Join(tmpDir, "keep")
	require.NoError(t, os.WriteFile(keep, nil, 0644))
	require.NoError(t, os.MkdirAll(filepath.Join(tmpDir, "volumes", "vol", "models", "m1"), 0755))

	for _, id := range []string{".", "..", "../x", "vol/", "/m1", "vol/..", "../vol", "vol/m1/..", "a\x00b"} {
		_, err := svc.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: id})
		require.Equal(t, codes.InvalidArgument, grpcStatus.Code(err), "delete %q", id)
	}

	create := func(name, mountID string) error {
		_, err := svc.CreateVolume(ctx, &csi.CreateVolumeRequest{Name: name, Parameters: map[string]string{
			svc.cfg.Get().ParameterKeyType():      "image",
			svc.cfg.Get().ParameterKeyReference(): "registry/model:v1",
			svc.cfg.Get().ParameterKeyMountID():   mountID,
		}})
		return err
	}
	for _, name := range []string{"..", "../../x", "a/b", "a\x00b"} {
		require.Equal(t, codes.InvalidArgument, grpcStatus.Code(create(name, "")), "create %q", name)
		require.Equal(t, codes.InvalidArgument, grpcStatus.Code(create("vol", name)), "create mount %q", name)
		if name == "a/b" {
			continue // fine for kubelet, see checkVolumeHandle
		}

		_, err := svc.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{VolumeId: name, TargetPath: t.TempDir()})
		require.Equal(t, codes.InvalidArgument, grpcStatus.Code(err), "publish %q", name)
		_, err = svc.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: name, TargetPath: t.TempDir()})
		require.Equal(t, codes.InvalidArgument, grpcStatus.Code(err), "unpublish %q", name)
	}

	require.FileExists(t, keep)
	require.DirExists(t, filepath.Join(tmpDir, "volumes", "vol", "models", "m1"))
	require.NoError(t, checkPathComponent("volumeId", "my.volume..1"))

	require.NoError(t, checkVolumeHandle("volumeId", "team/qwen"))
	for _, handle := range []string{"", ".", "..", "../x", "a/../..", "a/..", "/etc", "a\x00"} {
		require.Error(t, checkVolumeHandle("volumeId", handle), "%q", handle)
	}
}

func TestDeleteVolume_DoesNotFollowModelsSymlink(t *testing.T) {
	svc, tmpDir := newNodeService(t)
	victim := filepath.Join(tmpDir, "victim", "m1")
	require.NoError(t, os.MkdirAll(victim, 0755))
	volumeDir := svc.cfg.Get().GetVolumeDir("csi-vol")
	require.NoError(t, os.MkdirAll(volumeDir, 0755))
	require.NoError(t, os.Symlink(filepath.Dir(victim), filepath.Join(volumeDir, "models")))

	_, err := svc.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{VolumeId: "csi-vol/m1"})
	require.Equal(t, codes.FailedPrecondition, grpcStatus.Code(err))
	require.DirExists(t, victim)
}

// ─── remote calls ────────────────────────────────────────────────────────────

func TestToStatusError(t *testing.T) {
	remote := pkgerrors.Wrap(grpcStatus.Error(codes.InvalidArgument, "bad"), "call grpc server")
	require.Equal(t, codes.InvalidArgument, grpcStatus.Code(toStatusError(remote)))
	require.Equal(t, codes.Internal, grpcStatus.Code(toStatusError(pkgerrors.New("boom"))))
}

type stubNodes struct {
	corev1client.NodeInterface
	node *corev1.Node
}

func (n *stubNodes) Get(context.Context, string, metav1.GetOptions) (*corev1.Node, error) {
	return n.node, nil
}

type stubController struct {
	csi.UnimplementedControllerServer
}

func (stubController) DeleteVolume(context.Context, *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error) {
	return nil, grpcStatus.Error(codes.ResourceExhausted, "from node")
}

func TestRemoteCalls_IPv6NodeKeepsStatusCode(t *testing.T) {
	lis, err := net.Listen("tcp", "[::1]:0")
	if err != nil {
		t.Skip("no IPv6 loopback")
	}
	server := grpc.NewServer()
	csi.RegisterControllerServer(server, &stubController{})
	go func() { _ = server.Serve(lis) }()
	defer server.Stop()

	_, port, err := net.SplitHostPort(lis.Addr().String())
	require.NoError(t, err)
	svc := &Service{
		cfg:            config.NewWithRaw(&config.RawConfig{ServiceName: "test", Mode: "controller"}),
		remoteGRPCPort: port,
		node: &stubNodes{node: &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelHostname: "node-1"}},
			Status:     corev1.NodeStatus{Addresses: []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "::1"}}},
		}},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err = svc.DeleteVolume(ctx, &csi.DeleteVolumeRequest{
		VolumeId: "pvc-1",
		Secrets:  map[string]string{annotationSelectedNode: "node-1"},
	})
	require.Equal(t, codes.ResourceExhausted, grpcStatus.Code(err), "%v", err)

	_, err = svc.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:       "pvc-1",
		Parameters: map[string]string{annotationSelectedNode: "node-1"},
	})
	require.Equal(t, codes.Unimplemented, grpcStatus.Code(err), "%v", err)

	_, err = svc.ListVolumes(ctx, &csi.ListVolumesRequest{})
	require.Equal(t, codes.Unimplemented, grpcStatus.Code(err))
}

// ─── StatusManager helper ────────────────────────────────────────────────────

func TestService_StatusManager(t *testing.T) {
	svc, _ := newNodeService(t)
	require.NotNil(t, svc.StatusManager())
}

// --- CreateVolume / DeleteVolume / ListVolumes (controller.go) ---

func TestCreateVolume_NodeMode_MissingParams(t *testing.T) {
	svc, _ := newNodeService(t)
	ctx := context.Background()
	// Missing type parameter – localCreateVolume should return error
	_, err := svc.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:       "pvc-test",
		Parameters: map[string]string{},
	})
	require.Error(t, err)
}

func TestCreateVolume_NodeMode_InvalidType(t *testing.T) {
	svc, _ := newNodeService(t)
	ctx := context.Background()
	_, err := svc.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: "pvc-test",
		Parameters: map[string]string{
			svc.cfg.Get().ParameterKeyType():      "unsupported",
			svc.cfg.Get().ParameterKeyReference(): "test/model:latest",
		},
	})
	require.Error(t, err)
}

func TestDeleteVolume_NodeMode_EmptyID(t *testing.T) {
	svc, _ := newNodeService(t)
	ctx := context.Background()
	_, err := svc.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: ""})
	require.Error(t, err)
}

func TestDeleteVolume_NodeMode_StaticVolume(t *testing.T) {
	svc, tmpDir := newNodeService(t)
	ctx := context.Background()
	volDir := filepath.Join(tmpDir, "volumes", "pvc-del-static")
	require.NoError(t, os.MkdirAll(volDir, 0750))
	_, err := svc.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: "pvc-del-static"})
	require.NoError(t, err)
}

func TestListVolumes_NodeMode(t *testing.T) {
	svc, _ := newNodeService(t)
	ctx := context.Background()
	cfg := svc.cfg.Get()

	statusPath := filepath.Join(cfg.GetVolumeDir("vol-1"), "status.json")
	_, err := svc.sm.Set(statusPath, status.Status{
		VolumeName: "vol-1",
		Reference:  "test/model:latest",
		State:      status.StatePullRunning,
	})
	require.NoError(t, err)
	hook := status.NewHook(ctx, "")
	hook.SetTotal(3)
	hook.SetTotalBytes(1024)
	svc.sm.HookManager.Set(statusPath, hook)
	// A volume dir without status.json, e.g. one being cleaned up, is skipped.
	require.NoError(t, os.MkdirAll(cfg.GetVolumeDir("vol-2"), 0750))

	resp, err := svc.ListVolumes(ctx, &csi.ListVolumesRequest{})
	require.NoError(t, err)
	require.Len(t, resp.Entries, 1)
	vol := resp.Entries[0].Volume
	require.Equal(t, "vol-1", vol.VolumeId)
	require.Equal(t, "test/model:latest", vol.VolumeContext[cfg.ParameterKeyReference()])
	require.Equal(t, status.StatePullRunning, vol.VolumeContext[cfg.ParameterKeyStatusState()])
	require.JSONEq(t, `{"total":3,"finished":0,"total_bytes":1024,"downloaded_bytes":0,"items":[]}`,
		vol.VolumeContext[cfg.ParameterKeyStatusProgress()])
}

func TestListVolumes_NodeMode_NoVolumes(t *testing.T) {
	svc, _ := newNodeService(t)
	resp, err := svc.ListVolumes(context.Background(), &csi.ListVolumesRequest{})
	require.NoError(t, err)
	require.Empty(t, resp.Entries)
}

func TestListVolumes_DynamicMountsAndPaging(t *testing.T) {
	svc, _ := newNodeService(t)
	ctx := context.Background()
	cfg := svc.cfg.Get()
	setStatus := func(dir, reference string) {
		_, err := svc.sm.Set(filepath.Join(dir, "status.json"), status.Status{
			VolumeName: "from-pod", MountID: "from-pod", Reference: reference,
		})
		require.NoError(t, err)
	}
	setStatus(cfg.GetVolumeDir("csi-dyn"), "")
	setStatus(cfg.GetMountIDDirForDynamic("csi-dyn", "m1"), "ref-m1")
	setStatus(cfg.GetMountIDDirForDynamic("csi-dyn", "m2"), "ref-m2")
	require.NoError(t, os.MkdirAll(cfg.GetMountIDDirForDynamic("csi-dyn", "no-status"), 0755))
	setStatus(cfg.GetVolumeDir("csi-empty"), "")
	require.NoError(t, os.MkdirAll(cfg.GetModelsDirForDynamic("csi-empty"), 0755))
	setStatus(cfg.GetVolumeDir("pvc-1"), "ref-pvc")

	list := func(maxEntries int32, token string) ([]string, string) {
		resp, err := svc.ListVolumes(ctx, &csi.ListVolumesRequest{MaxEntries: maxEntries, StartingToken: token})
		require.NoError(t, err)
		got := []string{}
		for _, entry := range resp.Entries {
			got = append(got, entry.Volume.VolumeId+"="+entry.Volume.VolumeContext[cfg.ParameterKeyReference()])
		}
		return got, resp.NextToken
	}

	all := []string{"csi-dyn/m1=ref-m1", "csi-dyn/m2=ref-m2", "pvc-1=ref-pvc"}
	got, token := list(0, "")
	require.Equal(t, all, got)
	require.Empty(t, token)

	got, token = list(2, "")
	require.Equal(t, all[:2], got)
	require.NotEmpty(t, token)
	got, token = list(2, token)
	require.Equal(t, all[2:], got)
	require.Empty(t, token)

	_, err := svc.ListVolumes(ctx, &csi.ListVolumesRequest{MaxEntries: -1})
	require.Equal(t, codes.InvalidArgument, grpcStatus.Code(err))
	for _, token := range []string{"x", "-1", "4"} {
		_, err := svc.ListVolumes(ctx, &csi.ListVolumesRequest{StartingToken: token})
		require.Equal(t, codes.Aborted, grpcStatus.Code(err), token)
	}
}

// --- NewDynamicServerManager ---

func TestNewDynamicServerManager(t *testing.T) {
	svc, _ := newNodeService(t)
	mgr := NewDynamicServerManager(svc.cfg, svc)
	require.NotNil(t, mgr)
}


func TestListVolumes_UnreadableDirs(t *testing.T) {
	svc, tmpDir := newNodeService(t)
	volumesDir := filepath.Join(tmpDir, "volumes")
	// models is a file, and status.json is a dir.
	require.NoError(t, os.MkdirAll(filepath.Join(volumesDir, "csi-a"), 0755))
	require.NoError(t, os.WriteFile(filepath.Join(volumesDir, "csi-a", "models"), nil, 0644))
	resp, err := svc.ListVolumes(context.Background(), &csi.ListVolumesRequest{})
	require.NoError(t, err)
	require.Empty(t, resp.GetEntries())

	require.NoError(t, os.MkdirAll(filepath.Join(volumesDir, "pvc-b", "status.json"), 0755))
	_, err = svc.ListVolumes(context.Background(), &csi.ListVolumesRequest{})
	require.Equal(t, codes.Internal, grpcStatus.Code(err))

	require.NoError(t, os.RemoveAll(volumesDir))
	require.NoError(t, os.WriteFile(volumesDir, nil, 0644))
	_, err = svc.ListVolumes(context.Background(), &csi.ListVolumesRequest{})
	require.Equal(t, codes.Internal, grpcStatus.Code(err))
}
