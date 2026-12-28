package service

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/agiledragon/gomonkey/v2"
	"github.com/container-storage-interface/spec/lib/go/csi"
	modctlBackend "github.com/modelpack/modctl/pkg/backend"
	"github.com/modelpack/model-csi-driver/pkg/config"
	"github.com/modelpack/model-csi-driver/pkg/mounter"
	modelStatus "github.com/modelpack/model-csi-driver/pkg/status"
	pkgerrors "github.com/pkg/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	grpcStatus "google.golang.org/grpc/status"
)

// pullFunc is a Puller that also gets the hook and quota checker of the pull.
type pullFunc func(ctx context.Context, reference, targetDir string, hook *modelStatus.Hook, checker *DiskQuotaChecker) error

func (f pullFunc) install(worker *Worker) {
	worker.newPuller = func(_ context.Context, _ *config.PullConfig, hook *modelStatus.Hook, checker *DiskQuotaChecker) Puller {
		return boundPullFunc{f, hook, checker}
	}
}

type boundPullFunc struct {
	pull    pullFunc
	hook    *modelStatus.Hook
	checker *DiskQuotaChecker
}

func (p boundPullFunc) Pull(ctx context.Context, reference, targetDir string, _ bool, _ []string) error {
	return p.pull(ctx, reference, targetDir, p.hook, p.checker)
}

func setDetachedStallTimeout(t *testing.T, timeout time.Duration) {
	t.Helper()
	old := detachedStallTimeout
	detachedStallTimeout = timeout
	t.Cleanup(func() { detachedStallTimeout = old })
}

func TestPullModelDetached_StalledPullIsAborted(t *testing.T) {
	setDetachedStallTimeout(t, 50*time.Millisecond)
	worker, _ := newGatedWorker(t, nil)
	volumeName := "csi-stalled"
	modelDir := worker.cfg.Get().GetModelDir(volumeName)

	var states []string
	patches := gomonkey.ApplyMethodFunc(worker.sm, "Set", func(_ string, st modelStatus.Status) (*modelStatus.Status, error) {
		states = append(states, st.State)
		return &st, nil
	})
	defer patches.Reset()

	err := worker.PullModelDetached(context.Background(), volumeName, "test/model:latest", modelDir, false, false, nil)
	require.ErrorIs(t, err, ErrPullStalled)
	require.ErrorContains(t, err, "no data received for 50ms")
	require.Equal(t, []string{modelStatus.StatePullRunning, modelStatus.StatePullTimeout}, states)
	require.NotEmpty(t, worker.getLastFailure(volumeName))
}

func TestPullModelDetached_SlowPullIsNotAborted(t *testing.T) {
	setDetachedStallTimeout(t, 400*time.Millisecond)
	worker, _ := newGatedWorker(t, nil)
	pullFunc(func(ctx context.Context, _, targetDir string, _ *modelStatus.Hook, _ *DiskQuotaChecker) error {
		if err := os.MkdirAll(targetDir, 0755); err != nil {
			return err
		}
		// Takes longer than the timeout in total, and the file shrinks once.
		for _, size := range []int{1, 2, 3, 4, 1, 2, 3, 4} {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(60 * time.Millisecond):
			}
			if err := os.WriteFile(filepath.Join(targetDir, "weights"), make([]byte, size), 0644); err != nil {
				return err
			}
		}
		return nil
	}).install(worker)

	volumeName := "csi-slow"
	require.NoError(t, worker.PullModelDetached(context.Background(), volumeName, "test/model:latest", worker.cfg.Get().GetModelDir(volumeName), false, false, nil))
}

func TestStallTimeout(t *testing.T) {
	worker, _ := newGatedWorker(t, nil)
	pullCfg := &worker.cfg.Get().PullConfig

	require.Equal(t, 10*time.Minute, stallTimeout(&worker.cfg.Get().PullConfig, true))
	require.Zero(t, stallTimeout(&worker.cfg.Get().PullConfig, false))

	pullCfg.PullLayerTimeoutInSeconds = 300
	require.Equal(t, 5*time.Minute, stallTimeout(&worker.cfg.Get().PullConfig, true))
	require.Equal(t, 5*time.Minute, stallTimeout(&worker.cfg.Get().PullConfig, false))

	pullCfg.DragonflyEndpoint = "unix:///run/dfdaemon.sock"
	require.Zero(t, stallTimeout(&worker.cfg.Get().PullConfig, true))
}

func TestPullModelDetached_AnswersBeforeDeadline(t *testing.T) {
	worker, _ := newGatedWorker(t, nil)
	pullFunc(func(ctx context.Context, _, _ string, hook *modelStatus.Hook, _ *DiskQuotaChecker) error {
		hook.SetTotal(3)
		<-ctx.Done()
		return ctx.Err()
	}).install(worker)
	volumeName := "csi-early"

	ctx, cancel := context.WithTimeout(context.Background(), 800*time.Millisecond)
	defer cancel()
	err := worker.PullModelDetached(ctx, volumeName, "test/model:latest", worker.cfg.Get().GetModelDir(volumeName), false, false, nil)
	require.ErrorIs(t, err, ErrPullInProgress)
	require.NoError(t, ctx.Err(), "the client must still be listening")
	require.EqualError(t, err, "model pull still in progress: test/model:latest, 0/3 layers")

	require.NoError(t, worker.DeleteModel(context.Background(), true, volumeName, ""))
	waitForPullDone(t, worker, volumeName)
}

func TestNodePublishVolume_AsyncMount_ShowsLastFailure(t *testing.T) {
	svc, p := newAsyncNodeService(t, pkgerrors.New("registry unavailable"))
	patchMountHelpers(t, false, &atomic.Int32{})
	patches := gomonkey.ApplyFunc(mounter.UMount, func(context.Context, string, bool) error { return nil })
	defer patches.Reset()
	volumeID := "csi-last-failure"
	req := inlinePublishRequest(svc, volumeID, t.TempDir(), "true")
	publish := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		_, err := svc.NodePublishVolume(ctx, req)
		return err
	}

	require.NotContains(t, publish().Error(), "previous attempt")
	close(p.release)
	require.Eventually(t, func() bool { return svc.worker.getLastFailure(volumeID) != "" }, 5*time.Second, time.Millisecond)

	p.release = make(chan struct{})
	err := publish()
	require.Equal(t, codes.Aborted, grpcStatus.Code(err))
	require.ErrorContains(t, err, "previous attempt failed")
	require.ErrorContains(t, err, "registry unavailable")

	_, err = svc.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{VolumeId: volumeID, TargetPath: req.TargetPath})
	require.NoError(t, err)
	waitForPullDone(t, svc.worker, volumeID)
	require.Empty(t, svc.worker.getLastFailure(volumeID))
}

func TestNodeUnpublishVolume_CancelsPullWithoutStatus(t *testing.T) {
	svc, p := newAsyncNodeService(t, nil)
	patchMountHelpers(t, false, &atomic.Int32{})
	volumeID := "csi-no-status"
	req := inlinePublishRequest(svc, volumeID, t.TempDir(), "true")
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := svc.NodePublishVolume(ctx, req)
	require.Equal(t, codes.Aborted, grpcStatus.Code(err))
	require.Eventually(t, func() bool { return p.pulls.Load() == 1 }, 5*time.Second, time.Millisecond)
	require.NoError(t, os.Remove(filepath.Join(svc.cfg.Get().GetVolumeDir(volumeID), "status.json")))

	_, err = svc.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{VolumeId: volumeID, TargetPath: req.TargetPath})
	require.NoError(t, err)
	require.True(t, p.canceled.Load())
	waitForPullDone(t, svc.worker, volumeID)
}

func TestSetLastFailure_Truncates(t *testing.T) {
	worker, _ := newGatedWorker(t, nil)
	worker.setLastFailure("csi-a", pkgerrors.New("x"+strings.Repeat("ä", maxFailureLength)))
	message := worker.getLastFailure("csi-a")
	require.LessOrEqual(t, len(message), maxFailureLength+3)
	require.True(t, utf8.ValidString(message))
}

func TestPullModel_JoiningAnotherReferenceConflicts(t *testing.T) {
	for name, pullErr := range map[string]error{"success": nil, "failure": pkgerrors.New("boom")} {
		t.Run(name, func(t *testing.T) {
			worker, p := newGatedWorker(t, pullErr)
			volumeName, mountID := "csi-join", "m1"
			modelDir := worker.cfg.Get().GetModelDirForDynamic(volumeName, mountID)
			pull := func(reference string, excludeModelWeights bool) error {
				return worker.PullModel(context.Background(), false, volumeName, mountID, reference, modelDir, false, excludeModelWeights, nil)
			}

			leader := make(chan error, 1)
			go func() { leader <- pull("test/model:a", false) }()
			require.Eventually(t, func() bool { return p.pulls.Load() == 1 }, 5*time.Second, time.Millisecond)

			joiners := make(chan error, 2)
			go func() { joiners <- pull("test/model:b", false) }()
			go func() { joiners <- pull("test/model:a", true) }()
			time.Sleep(50 * time.Millisecond)
			close(p.release)

			require.ErrorIs(t, <-joiners, ErrConflict)
			require.ErrorIs(t, <-joiners, ErrConflict)
			if err := <-leader; pullErr == nil {
				require.NoError(t, err)
				require.DirExists(t, modelDir, "the conflict must not delete the other model")
			} else {
				require.ErrorIs(t, err, pullErr)
			}
			require.Equal(t, int32(1), p.pulls.Load())
		})
	}
}

func TestWorker_RefusesSymlinkedDynamicDirs(t *testing.T) {
	for name, link := range map[string]func(cfg *config.RawConfig, volume string) string{
		"models dir": func(cfg *config.RawConfig, volume string) string { return cfg.GetModelsDirForDynamic(volume) },
		"mount dir":  func(cfg *config.RawConfig, volume string) string { return cfg.GetMountIDDirForDynamic(volume, "m1") },
	} {
		t.Run(name, func(t *testing.T) {
			worker, p := newGatedWorker(t, nil)
			close(p.release)
			cfg, volumeName := worker.cfg.Get(), "csi-hostile"

			outside := t.TempDir()
			victims := []string{filepath.Join(outside, "model", "data"), filepath.Join(outside, "m1", "model", "data")}
			for _, victim := range victims {
				require.NoError(t, os.MkdirAll(filepath.Dir(victim), 0755))
				require.NoError(t, os.WriteFile(victim, nil, 0644))
			}
			path := link(cfg, volumeName)
			require.NoError(t, os.MkdirAll(filepath.Dir(path), 0755))
			require.NoError(t, os.Symlink(outside, path))

			err := worker.PullModel(context.Background(), false, volumeName, "m1", "test/model:v1", cfg.GetModelDirForDynamic(volumeName, "m1"), false, false, nil)
			require.ErrorIs(t, err, modelStatus.ErrUnsafePath)
			require.Zero(t, p.pulls.Load())
			require.ErrorIs(t, worker.DeleteModel(context.Background(), false, volumeName, "m1"), modelStatus.ErrUnsafePath)
			for _, victim := range victims {
				require.FileExists(t, victim)
			}
			require.NoFileExists(t, filepath.Join(outside, "status.json"))
		})
	}
}

func TestPullModel_PersistsFinalProgressAndFilters(t *testing.T) {
	worker, _ := newGatedWorker(t, nil)
	pullFunc(func(_ context.Context, _, targetDir string, hook *modelStatus.Hook, _ *DiskQuotaChecker) error {
		hook.SetTotal(4)
		return os.MkdirAll(targetDir, 0755)
	}).install(worker)
	volumeName := "pvc-progress"
	require.NoError(t, worker.PullModel(context.Background(), true, volumeName, "", "test/model:v1", worker.cfg.Get().GetModelDir(volumeName), false, true, []string{"*.md"}))

	restarted, err := modelStatus.NewStatusManager()
	require.NoError(t, err)
	st, err := restarted.Get(filepath.Join(worker.cfg.Get().GetVolumeDir(volumeName), "status.json"))
	require.NoError(t, err)
	require.Equal(t, 4, st.Progress.Total)
	require.Equal(t, &modelStatus.Filters{ExcludeModelWeights: true, ExcludeFilePatterns: []string{"*.md"}}, st.Filters)
}

func TestSyncDir(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "sub"), 0755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "sub", "file"), []byte("x"), 0644))
	require.NoError(t, os.Symlink("missing", filepath.Join(dir, "link")))
	require.NoError(t, syncDir(context.Background(), dir))
	require.NoError(t, syncDir(context.Background(), filepath.Join(dir, "missing")))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, syncDir(ctx, dir), context.Canceled)
}

func TestIsModelShared(t *testing.T) {
	worker, _ := newGatedWorker(t, nil)
	cfg, volumeName, reference := worker.cfg.Get(), "pvc-copy", "test/model:v1"
	require.NoError(t, os.MkdirAll(cfg.GetModelDir(volumeName), 0755))
	setState := func(state modelStatus.State) {
		_, err := worker.sm.Set(filepath.Join(cfg.GetVolumeDir(volumeName), "status.json"), modelStatus.Status{Reference: reference, State: state})
		require.NoError(t, err)
	}

	setState(modelStatus.StateMounted)
	require.False(t, worker.isModelShared(context.Background(), reference), "every volume has its own copy")

	cfg.PullConfig.DragonflyEndpoint = "unix:///run/dfdaemon.sock"
	require.True(t, worker.isModelShared(context.Background(), reference))
	setState(modelStatus.StatePullRunning)
	require.False(t, worker.isModelShared(context.Background(), reference), "copy is incomplete")
}

func TestPullModel_QuotaCountsRunningPulls(t *testing.T) {
	const mib = 1 << 20
	worker, _ := newGatedWorker(t, nil)
	cfg := worker.cfg.Get()
	cfg.Features = config.Features{CheckDiskQuota: true, DiskUsageLimit: 10 * mib}
	require.NoError(t, os.MkdirAll(cfg.RootDir, 0755))

	artifact := NewModelArtifact(nil, "test/model:v1", false)
	artifact.artifact = &modctlBackend.InspectedModelArtifact{Layers: []modctlBackend.InspectedModelArtifactLayer{{Digest: "sha256:a", Size: 6 * mib}}}

	checked, release := make(chan struct{}, 1), make(chan struct{})
	pullFunc(func(ctx context.Context, _, targetDir string, _ *modelStatus.Hook, checker *DiskQuotaChecker) error {
		if err := checker.Check(ctx, artifact, false, nil); err != nil {
			return err
		}
		checked <- struct{}{}
		<-release
		return nil
	}).install(worker)
	pull := func(volumeName string) error {
		return worker.PullModel(context.Background(), true, volumeName, "", "test/model:v1", cfg.GetModelDir(volumeName), true, false, nil)
	}

	first := make(chan error, 1)
	go func() { first <- pull("pvc-1") }()
	<-checked
	require.ErrorIs(t, pull("pvc-2"), syscall.ENOSPC, "both fit on their own, but not together")

	close(release)
	require.NoError(t, <-first)
	require.Empty(t, worker.quotaReservations.pending)
	require.NoError(t, pull("pvc-3"), "a finished pull holds no reservation")
}

func TestQuotaReservations(t *testing.T) {
	q := newQuotaReservations()
	require.Empty(t, q.reserve("a", 1, nil))
	require.Len(t, q.reserve("b", 1, nil), 1)
	require.Empty(t, q.reserve("a", 2, nil), "a repeated check keeps its place")
	require.Len(t, q.pending, 2)
	q.release("a")
	require.Empty(t, q.reserve("b", 1, nil))
}

func TestNodePublishVolume_CheckDiskQuota(t *testing.T) {
	svc, _ := newAsyncNodeService(t, nil)
	patchMountHelpers(t, false, &atomic.Int32{})
	svc.cfg.Get().Features.CheckDiskQuota = true
	checked := false
	pullFunc(func(_ context.Context, _, _ string, _ *modelStatus.Hook, checker *DiskQuotaChecker) error {
		checked = checker != nil
		return pkgerrors.Wrap(syscall.ENOSPC, "too large")
	}).install(svc.worker)

	for _, asyncMount := range []string{"false", "true"} {
		req := inlinePublishRequest(svc, "csi-quota", t.TempDir(), asyncMount)
		req.VolumeContext[svc.cfg.Get().ParameterKeyCheckDiskQuota()] = "true"
		_, err := svc.NodePublishVolume(context.Background(), req)
		require.Equal(t, codes.ResourceExhausted, grpcStatus.Code(err))
		require.True(t, checked)

		req.VolumeContext[svc.cfg.Get().ParameterKeyCheckDiskQuota()] = "maybe"
		_, err = svc.NodePublishVolume(context.Background(), req)
		require.Equal(t, codes.InvalidArgument, grpcStatus.Code(err))
	}
}

// After a final error kubelet forgets the volume, and nobody removes the model.
func TestNodePublishVolume_ErrorsWithModelOnDiskAreNotFinal(t *testing.T) {
	svc, p := newAsyncNodeService(t, nil)
	close(p.release)
	var isMountedErr, ensureErr, mountErr error
	patches := gomonkey.ApplyFunc(mounter.IsMounted, func(context.Context, string) (bool, error) { return false, isMountedErr })
	defer patches.Reset()
	patches.ApplyFunc(mounter.EnsureMountPoint, func(context.Context, string) error { return ensureErr })
	patches.ApplyFunc(mounter.Mount, func(context.Context, mounter.Builder) error { return mountErr })
	req := inlinePublishRequest(svc, "csi-not-final", t.TempDir(), "")

	for _, target := range []*error{&isMountedErr, &ensureErr, &mountErr} {
		*target = pkgerrors.New("boom")
		_, err := svc.NodePublishVolume(context.Background(), req)
		require.Equal(t, codes.Unavailable, grpcStatus.Code(err))
		*target = nil
	}

	_, err := svc.NodePublishVolume(context.Background(), req)
	require.NoError(t, err)
	require.Equal(t, int32(1), p.pulls.Load(), "the retry must use the model that is already there")
}

func TestNodePublishVolume_FailedCleanupIsNotFinal(t *testing.T) {
	svc, p := newAsyncNodeService(t, pkgerrors.New("registry unavailable"))
	close(p.release)
	patchMountHelpers(t, false, &atomic.Int32{})
	patches := gomonkey.ApplyMethodFunc(svc.worker, "DeleteModel", func(context.Context, bool, string, string) error {
		return pkgerrors.New("device busy")
	})
	defer patches.Reset()

	_, err := svc.NodePublishVolume(context.Background(), inlinePublishRequest(svc, "csi-leftover", t.TempDir(), ""))
	require.Equal(t, codes.Unavailable, grpcStatus.Code(err))
	require.ErrorContains(t, err, "registry unavailable")
}
