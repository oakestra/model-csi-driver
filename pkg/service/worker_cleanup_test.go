package service

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelpack/model-csi-driver/pkg/config"
	"github.com/modelpack/model-csi-driver/pkg/metrics"
	modelStatus "github.com/modelpack/model-csi-driver/pkg/status"
	pkgerrors "github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	grpcStatus "google.golang.org/grpc/status"
)

// failOncePuller fails its first pull once failFirst is closed. Later pulls
// block until release is closed or their context ends.
type failOncePuller struct {
	failFirst chan struct{}
	release   chan struct{}
	pulls     atomic.Int32
	canceled  atomic.Bool
}

func (p *failOncePuller) Pull(ctx context.Context, reference, targetDir string, excludeModelWeights bool, excludeFilePatterns []string) error {
	if p.pulls.Add(1) == 1 {
		<-p.failFirst
		return pkgerrors.New("registry unavailable")
	}
	select {
	case <-p.release:
	case <-ctx.Done():
		p.canceled.Store(true)
		return ctx.Err()
	}
	return os.MkdirAll(targetDir, 0755)
}

// Requests sharing a failed pull all retry right away. Cleaning up the failed
// pull must not cancel the retry or delete its dir.
func TestPullModel_FailedSharedPullDoesNotBreakRetry(t *testing.T) {
	cfg := config.NewWithRaw(&config.RawConfig{ServiceName: "test", RootDir: t.TempDir()})
	sm, err := modelStatus.NewStatusManager()
	require.NoError(t, err)
	worker, err := NewWorker(cfg, sm)
	require.NoError(t, err)

	p := &failOncePuller{failFirst: make(chan struct{}), release: make(chan struct{})}
	worker.newPuller = func(ctx context.Context, pullCfg *config.PullConfig, hook *modelStatus.Hook, diskQuotaChecker *DiskQuotaChecker) Puller {
		return p
	}

	volumeName := "pvc-shared-fail"
	modelDir := cfg.Get().GetModelDir(volumeName)
	pull := func() error {
		return worker.PullModel(context.Background(), true, volumeName, "", "test/model:latest", modelDir, false, false, nil)
	}

	const sharers = 16
	var failed, retried sync.WaitGroup
	failed.Add(sharers)
	retried.Add(sharers)
	retryErrs := make(chan error, sharers)
	for range sharers {
		go func() {
			defer retried.Done()
			err := pull()
			failed.Done()
			if err == nil {
				retryErrs <- pkgerrors.New("first pull unexpectedly succeeded")
				return
			}
			retryErrs <- pull()
		}()
	}

	// Let every request join the first pull before it fails.
	time.Sleep(100 * time.Millisecond)
	close(p.failFirst)
	failed.Wait()
	// Give late cleanups of the first pull a chance to hit the retry.
	time.Sleep(100 * time.Millisecond)
	close(p.release)
	retried.Wait()
	close(retryErrs)

	for err := range retryErrs {
		require.NoError(t, err)
	}
	require.False(t, p.canceled.Load(), "retry was canceled by the cleanup of the failed pull")
	_, err = os.Stat(modelDir)
	require.NoError(t, err, "retry's model dir was removed by the cleanup of the failed pull")
}

func TestNodePublishVolume_FailureIsCounted(t *testing.T) {
	svc, _ := newAsyncNodeService(t, nil)
	failed := metrics.NodeOpFailed.WithLabelValues("publish_dynamic_volume")
	before := testutil.ToFloat64(failed)

	_, err := svc.NodePublishVolume(context.Background(), inlinePublishRequest(svc, "csi-publish-fail", "", ""))
	require.Equal(t, codes.InvalidArgument, grpcStatus.Code(err))
	require.Equal(t, before+1, testutil.ToFloat64(failed))
}

func TestNodePublishVolume_PullInProgressIsNotCountedAsFailure(t *testing.T) {
	svc, p := newAsyncNodeService(t, nil)
	mounts := &atomic.Int32{}
	patchMountHelpers(t, false, mounts)
	failed := metrics.NodeOpFailed.WithLabelValues("publish_dynamic_volume")
	before := testutil.ToFloat64(failed)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := svc.NodePublishVolume(ctx, inlinePublishRequest(svc, "csi-publish-pending", t.TempDir(), "true"))
	require.Equal(t, codes.Aborted, grpcStatus.Code(err))
	require.Equal(t, before, testutil.ToFloat64(failed))

	close(p.release)
	waitForPullDone(t, svc.worker, "csi-publish-pending")
}
