package service

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agiledragon/gomonkey/v2"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/modelpack/model-csi-driver/pkg/config"
	"github.com/modelpack/model-csi-driver/pkg/mounter"
	modelStatus "github.com/modelpack/model-csi-driver/pkg/status"
	pkgerrors "github.com/pkg/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	grpcStatus "google.golang.org/grpc/status"
)

// gatedPuller blocks every Pull until release is closed (or the pull context
// ends), then creates the target dir and returns err.
type gatedPuller struct {
	release  chan struct{}
	err      error
	pulls    *atomic.Int32
	canceled *atomic.Bool
}

func (p *gatedPuller) Pull(ctx context.Context, reference, targetDir string, excludeModelWeights bool, excludeFilePatterns []string) error {
	p.pulls.Add(1)
	select {
	case <-p.release:
	case <-ctx.Done():
		p.canceled.Store(true)
		return ctx.Err()
	}
	if p.err != nil {
		return p.err
	}
	return os.MkdirAll(targetDir, 0755)
}

func newGatedWorker(t *testing.T, pullErr error) (*Worker, *gatedPuller) {
	t.Helper()
	cfg := config.NewWithRaw(&config.RawConfig{ServiceName: "test", RootDir: t.TempDir()})
	sm, err := modelStatus.NewStatusManager()
	require.NoError(t, err)
	worker, err := NewWorker(cfg, sm)
	require.NoError(t, err)

	p := &gatedPuller{
		release:  make(chan struct{}),
		err:      pullErr,
		pulls:    &atomic.Int32{},
		canceled: &atomic.Bool{},
	}
	worker.newPuller = func(ctx context.Context, pullCfg *config.PullConfig, hook *modelStatus.Hook, diskQuotaChecker *DiskQuotaChecker) Puller {
		return p
	}
	return worker, p
}

func waitForPullDone(t *testing.T, worker *Worker, volumeName string) {
	t.Helper()
	inflightKey, contextKey := pullKeys(volumeName, "")
	require.Eventually(t, func() bool {
		return worker.contextMap.Get(contextKey) == nil
	}, 5*time.Second, 10*time.Millisecond)
	// The cleanup of a failed pull comes after that. Joining it makes sure that
	// no goroutine is left when gomonkey rewrites code, which crashes the test.
	_, _, _ = worker.inflight.Do(inflightKey, func() (interface{}, error) { return nil, nil })
}

func TestPullModelDetached_Success(t *testing.T) {
	worker, p := newGatedWorker(t, nil)
	close(p.release)
	volumeName := "csi-detached-ok"
	modelDir := worker.cfg.Get().GetModelDir(volumeName)

	require.NoError(t, worker.PullModelDetached(context.Background(), volumeName, "test/model:latest", modelDir, false, false, nil))

	st, err := worker.sm.Get(filepath.Join(worker.cfg.Get().GetVolumeDir(volumeName), "status.json"))
	require.NoError(t, err)
	require.Equal(t, modelStatus.StatePullSucceeded, st.State)
}

func TestPullModelDetached_OutlivesRequestAndIsReused(t *testing.T) {
	worker, p := newGatedWorker(t, nil)
	volumeName := "csi-detached-slow"
	reference := "test/model:latest"
	modelDir := worker.cfg.Get().GetModelDir(volumeName)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := worker.PullModelDetached(ctx, volumeName, reference, modelDir, false, false, nil)
	require.ErrorIs(t, err, ErrPullInProgress)
	require.False(t, p.canceled.Load(), "pull must not be canceled with the request")

	close(p.release)
	waitForPullDone(t, worker, volumeName)

	// The retry after the pull finished must reuse it, not download again.
	require.NoError(t, worker.PullModelDetached(context.Background(), volumeName, reference, modelDir, false, false, nil))
	require.Equal(t, int32(1), p.pulls.Load())
}

func TestPullModelDetached_RetryJoinsInflightPull(t *testing.T) {
	worker, p := newGatedWorker(t, nil)
	volumeName := "csi-detached-join"
	reference := "test/model:latest"
	modelDir := worker.cfg.Get().GetModelDir(volumeName)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, worker.PullModelDetached(ctx, volumeName, reference, modelDir, false, false, nil), ErrPullInProgress)

	done := make(chan error, 1)
	go func() {
		done <- worker.PullModelDetached(context.Background(), volumeName, reference, modelDir, false, false, nil)
	}()
	close(p.release)

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("retry did not return after the pull finished")
	}
	require.Equal(t, int32(1), p.pulls.Load())
}

func TestPullModelDetached_FailureCleansUp(t *testing.T) {
	worker, p := newGatedWorker(t, pkgerrors.New("registry unavailable"))
	close(p.release)
	volumeName := "csi-detached-fail"
	modelDir := worker.cfg.Get().GetModelDir(volumeName)

	err := worker.PullModelDetached(context.Background(), volumeName, "test/model:latest", modelDir, false, false, nil)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrPullInProgress)

	_, statErr := os.Stat(worker.cfg.Get().GetVolumeDir(volumeName))
	require.True(t, os.IsNotExist(statErr))
}

func TestPullModelDetached_FailureWithoutWaiterCleansUp(t *testing.T) {
	worker, p := newGatedWorker(t, pkgerrors.New("registry unavailable"))
	volumeName := "csi-detached-fail-bg"
	modelDir := worker.cfg.Get().GetModelDir(volumeName)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, worker.PullModelDetached(ctx, volumeName, "test/model:latest", modelDir, false, false, nil), ErrPullInProgress)

	close(p.release)
	require.Eventually(t, func() bool {
		_, err := os.Stat(worker.cfg.Get().GetVolumeDir(volumeName))
		return os.IsNotExist(err)
	}, 5*time.Second, 10*time.Millisecond)
}

func TestPullModelDetached_DeleteModelCancelsPull(t *testing.T) {
	worker, p := newGatedWorker(t, nil)
	volumeName := "csi-detached-cancel"
	modelDir := worker.cfg.Get().GetModelDir(volumeName)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, worker.PullModelDetached(ctx, volumeName, "test/model:latest", modelDir, false, false, nil), ErrPullInProgress)

	require.NoError(t, worker.DeleteModel(context.Background(), true, volumeName, ""))
	require.True(t, p.canceled.Load())
	waitForPullDone(t, worker, volumeName)
	require.Eventually(t, func() bool {
		_, err := os.Stat(worker.cfg.Get().GetVolumeDir(volumeName))
		return os.IsNotExist(err)
	}, 5*time.Second, 10*time.Millisecond)
}

func TestPullModel_ReusesFinishedPull(t *testing.T) {
	worker, p := newGatedWorker(t, nil)
	close(p.release)
	volumeName := "pvc-reuse"
	modelDir := worker.cfg.Get().GetModelDir(volumeName)
	pull := func(reference string, excludeModelWeights bool, excludeFilePatterns []string) int32 {
		before := p.pulls.Load()
		require.NoError(t, worker.PullModel(context.Background(), true, volumeName, "", reference, modelDir, false, excludeModelWeights, excludeFilePatterns))
		return p.pulls.Load() - before
	}

	require.Equal(t, int32(1), pull("test/model:latest", false, nil))
	require.Equal(t, int32(0), pull("test/model:latest", false, []string{}))
	require.Equal(t, int32(1), pull("test/model:latest", true, nil), "other filters")
	require.Equal(t, int32(1), pull("test/model:latest", true, []string{"*.md"}), "other filters")
	require.Equal(t, int32(0), pull("test/model:latest", true, []string{"*.md"}))
	require.Equal(t, int32(1), pull("test/model:v2", true, []string{"*.md"}), "other reference")
}

func TestIsPulled(t *testing.T) {
	worker, _ := newGatedWorker(t, nil)
	reference := "test/model:latest"
	none := modelStatus.Filters{}
	noWeights := modelStatus.Filters{ExcludeModelWeights: true}

	volumeName := "csi-is-pulled"
	modelDir := worker.cfg.Get().GetModelDir(volumeName)
	statusPath := filepath.Join(worker.cfg.Get().GetVolumeDir(volumeName), "status.json")
	set := func(state modelStatus.State, filters *modelStatus.Filters) {
		_, err := worker.sm.Set(statusPath, modelStatus.Status{VolumeName: volumeName, Reference: reference, State: state, Filters: filters})
		require.NoError(t, err)
	}
	isPulled := func(reference string, filters modelStatus.Filters) bool {
		return worker.isPulled(statusPath, volumeName, "", reference, modelDir, filters)
	}

	require.False(t, isPulled(reference, none), "no status")

	require.NoError(t, os.MkdirAll(modelDir, 0755))
	for state, want := range map[modelStatus.State]bool{
		modelStatus.StatePullSucceeded: true,
		modelStatus.StateMounted:       true,
		modelStatus.StateUmounted:      true,
		modelStatus.StatePullRunning:   false,
		modelStatus.StatePullFailed:    false,
	} {
		set(state, &none)
		require.Equal(t, want, isPulled(reference, none), state)
	}

	set(modelStatus.StatePullSucceeded, &noWeights)
	require.True(t, isPulled(reference, noWeights))
	require.False(t, isPulled(reference, none), "partial model must not pass as a full one")
	require.False(t, isPulled("other/model:latest", noWeights), "reference mismatch")

	// Status files of older drivers.
	set(modelStatus.StatePullSucceeded, nil)
	require.True(t, isPulled(reference, none), "inline volumes never change their filters")
	require.False(t, isPulled(reference, noWeights))
	require.False(t, worker.isPulled(statusPath, "pvc-a", "", reference, modelDir, none))
	require.False(t, worker.isPulled(statusPath, volumeName, "mount-1", reference, modelDir, none))

	require.NoError(t, os.RemoveAll(modelDir))
	require.False(t, isPulled(reference, none), "model dir gone")
}

func patchMountHelpers(t *testing.T, isMounted bool, mounts *atomic.Int32) {
	t.Helper()
	patches := gomonkey.ApplyFunc(mounter.IsMounted, func(ctx context.Context, mountPoint string) (bool, error) {
		return isMounted, nil
	})
	patches.ApplyFunc(mounter.EnsureMountPoint, func(ctx context.Context, mountPoint string) error {
		return nil
	})
	patches.ApplyFunc(mounter.Mount, func(ctx context.Context, builder mounter.Builder) error {
		mounts.Add(1)
		return nil
	})
	t.Cleanup(patches.Reset)
}

func newAsyncNodeService(t *testing.T, pullErr error) (*Service, *gatedPuller) {
	t.Helper()
	svc, _ := newNodeService(t)
	p := &gatedPuller{
		release:  make(chan struct{}),
		err:      pullErr,
		pulls:    &atomic.Int32{},
		canceled: &atomic.Bool{},
	}
	svc.worker.newPuller = func(ctx context.Context, pullCfg *config.PullConfig, hook *modelStatus.Hook, diskQuotaChecker *DiskQuotaChecker) Puller {
		return p
	}
	return svc, p
}

func inlinePublishRequest(svc *Service, volumeID, targetPath, asyncMount string) *csi.NodePublishVolumeRequest {
	attrs := map[string]string{svc.cfg.Get().ParameterKeyReference(): "test/model:latest"}
	if asyncMount != "" {
		attrs[svc.cfg.Get().ParameterKeyAsyncMount()] = asyncMount
	}
	return &csi.NodePublishVolumeRequest{VolumeId: volumeID, TargetPath: targetPath, VolumeContext: attrs}
}

func TestNodePublishVolume_AsyncMount_InvalidValue(t *testing.T) {
	svc, _ := newAsyncNodeService(t, nil)
	mounts := &atomic.Int32{}
	patchMountHelpers(t, false, mounts)

	_, err := svc.NodePublishVolume(context.Background(), inlinePublishRequest(svc, "csi-async-bad", t.TempDir(), "maybe"))
	require.Equal(t, codes.InvalidArgument, grpcStatus.Code(err))
}

func TestNodePublishVolume_AsyncMount_AbortsThenMountsOnRetry(t *testing.T) {
	svc, p := newAsyncNodeService(t, nil)
	mounts := &atomic.Int32{}
	patchMountHelpers(t, false, mounts)
	volumeID := "csi-async-retry"
	targetPath := t.TempDir()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := svc.NodePublishVolume(ctx, inlinePublishRequest(svc, volumeID, targetPath, "true"))
	require.Equal(t, codes.Aborted, grpcStatus.Code(err))
	require.Equal(t, int32(0), mounts.Load())

	close(p.release)
	waitForPullDone(t, svc.worker, volumeID)

	_, err = svc.NodePublishVolume(context.Background(), inlinePublishRequest(svc, volumeID, targetPath, "true"))
	require.NoError(t, err)
	require.Equal(t, int32(1), mounts.Load())
	require.Equal(t, int32(1), p.pulls.Load())

	st, err := svc.sm.Get(filepath.Join(svc.cfg.Get().GetVolumeDir(volumeID), "status.json"))
	require.NoError(t, err)
	require.True(t, st.Inline)
	require.Equal(t, modelStatus.StateMounted, st.State)
}

func TestNodePublishVolume_SyncMount_CancelsPullWithRequest(t *testing.T) {
	svc, p := newAsyncNodeService(t, nil)
	mounts := &atomic.Int32{}
	patchMountHelpers(t, false, mounts)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := svc.NodePublishVolume(ctx, inlinePublishRequest(svc, "csi-sync-timeout", t.TempDir(), ""))
	require.Equal(t, codes.Internal, grpcStatus.Code(err))
	require.True(t, p.canceled.Load())
}

func TestNodePublishStaticInline_SkipsMountWhenAlreadyMounted(t *testing.T) {
	svc, p := newAsyncNodeService(t, nil)
	close(p.release)
	mounts := &atomic.Int32{}
	// The early IsMounted check in nodePublishVolume is bypassed by calling
	// the inline handler directly, so this exercises the re-check that guards
	// against a concurrent request having mounted the target meanwhile.
	patchMountHelpers(t, true, mounts)

	_, err := svc.nodePublishVolumeStaticInlineVolume(context.Background(), "csi-already-mounted", t.TempDir(), "test/model:latest", false, false, nil, true)
	require.NoError(t, err)
	require.Equal(t, int32(0), mounts.Load())
}

func TestNodeUnpublishVolume_CancelsInflightAsyncPull(t *testing.T) {
	svc, p := newAsyncNodeService(t, nil)
	mounts := &atomic.Int32{}
	patchMountHelpers(t, false, mounts)
	umounts := &atomic.Int32{}
	patchUMount := gomonkey.ApplyFunc(mounter.UMount, func(ctx context.Context, mountPoint string, lazy bool) error {
		umounts.Add(1)
		return nil
	})
	defer patchUMount.Reset()

	volumeID := "csi-async-unpublish"
	targetPath := t.TempDir()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := svc.NodePublishVolume(ctx, inlinePublishRequest(svc, volumeID, targetPath, "true"))
	require.Equal(t, codes.Aborted, grpcStatus.Code(err))
	require.Eventually(t, func() bool { return p.pulls.Load() == 1 }, 5*time.Second, time.Millisecond)

	_, err = svc.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{VolumeId: volumeID, TargetPath: targetPath})
	require.NoError(t, err)

	require.True(t, p.canceled.Load(), "unpublish must cancel the background pull")
	// The static inline path does not touch the dynamic csi socket dir.
	require.Equal(t, int32(0), umounts.Load())
	waitForPullDone(t, svc.worker, volumeID)
	require.Eventually(t, func() bool {
		_, err := os.Stat(svc.cfg.Get().GetVolumeDir(volumeID))
		return os.IsNotExist(err)
	}, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, int32(0), mounts.Load())
}
