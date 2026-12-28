package service

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/containerd/containerd/pkg/kmutex"
	"github.com/modelpack/model-csi-driver/pkg/config"
	"github.com/modelpack/model-csi-driver/pkg/logger"
	"github.com/modelpack/model-csi-driver/pkg/metrics"
	"github.com/modelpack/model-csi-driver/pkg/status"
	"github.com/modelpack/model-csi-driver/pkg/utils"
	"github.com/pkg/errors"
	"golang.org/x/sync/singleflight"
)

var ErrConflict = errors.New("conflict")

// ErrPullInProgress is returned by PullModelDetached when ctx ends before the
// background pull does.
var ErrPullInProgress = errors.New("model pull still in progress")

// ErrPullStalled ends a pull that no longer receives any data.
var ErrPullStalled = errors.New("pull stalled")

// errCleanupFailed marks a failed pull that left files behind.
var errCleanupFailed = errors.New("cleanup after failed pull")

// errUnsafeVolumeDir marks a volume that was refused before touching it.
var errUnsafeVolumeDir = errors.New("volume dir was tampered with")

// detachedStallTimeout applies to detached pulls when no timeout is
// configured: nothing else would ever end them if the registry went silent.
var detachedStallTimeout = 10 * time.Minute

type ContextMap struct {
	cancelFuncs map[string]*context.CancelFunc
	mutex       sync.Mutex
}

func NewContextMap() *ContextMap {
	return &ContextMap{
		cancelFuncs: make(map[string]*context.CancelFunc),
	}
}

func (cm *ContextMap) Set(key string, cancelFunc *context.CancelFunc) {
	cm.mutex.Lock()
	defer cm.mutex.Unlock()

	if cancelFunc == nil {
		delete(cm.cancelFuncs, key)
		return
	}

	cm.cancelFuncs[key] = cancelFunc
}

func (cm *ContextMap) Get(key string) *context.CancelFunc {
	cm.mutex.Lock()
	defer cm.mutex.Unlock()

	return cm.cancelFuncs[key]
}

type Worker struct {
	cfg        *config.Config
	newPuller  func(ctx context.Context, pullCfg *config.PullConfig, hook *status.Hook, diskQuotaChecker *DiskQuotaChecker) Puller
	sm         *status.StatusManager
	inflight   singleflight.Group
	contextMap *ContextMap
	kmutex     kmutex.KeyedLocker

	quotaReservations *quotaReservations

	// Why the last detached pull of a volume failed. The volume dir is gone by
	// then, and kubelet's retry only sees the next pull.
	lastFailures      map[string]string
	lastFailuresMutex sync.Mutex
}

// pullOptions are the options of a pull besides what to pull and where to.
type pullOptions struct {
	checkDiskQuota bool
	filters        status.Filters
	// The pull is not bound to a request, see PullModelDetached.
	detached bool
}

func NewWorker(cfg *config.Config, sm *status.StatusManager) (*Worker, error) {
	return &Worker{
		cfg:        cfg,
		newPuller:  NewPuller,
		sm:         sm,
		inflight:   singleflight.Group{},
		contextMap: NewContextMap(),
		kmutex:     kmutex.New(),

		quotaReservations: newQuotaReservations(),
		lastFailures:      map[string]string{},
	}, nil
}

func (worker *Worker) deleteModel(ctx context.Context, isStaticVolume bool, volumeName, mountID string) error {
	inflightKey := fmt.Sprintf("delete-%s/%s", volumeName, mountID)
	contextKey := fmt.Sprintf("%s/%s", volumeName, mountID)
	if cancelFunc := worker.contextMap.Get(contextKey); cancelFunc != nil {
		(*cancelFunc)()
		logger.WithContext(ctx).Infof("canceled pulling request: %s", contextKey)
	}
	_, err, _ := worker.inflight.Do(inflightKey, func() (interface{}, error) {
		if err := worker.kmutex.Lock(context.Background(), contextKey); err != nil {
			return nil, errors.Wrapf(err, "lock context key: %s", contextKey)
		}
		defer worker.kmutex.Unlock(contextKey)

		if !isStaticVolume {
			if err := worker.checkDynamicDirs(volumeName, mountID); err != nil {
				return nil, err
			}
		}

		volumeDir := worker.cfg.Get().GetVolumeDir(volumeName)
		if !isStaticVolume {
			volumeDir = worker.cfg.Get().GetMountIDDirForDynamic(volumeName, mountID)
		}
		// Retry as much as possible to ensure that the "directory not empty"
		// error does not occur, such as when other processes are still writing
		// files to the directory.
		if err := utils.WithRetry(ctx, func() error {
			if err := os.RemoveAll(volumeDir); err != nil {
				return errors.Wrapf(err, "remove volume dir: %s", volumeDir)
			}
			return nil
		}, 60, 1*time.Second); err != nil {
			return nil, errors.Wrapf(err, "retry remove volume dir: %s", volumeDir)
		}
		logger.WithContext(ctx).Infof("removed volume dir: %s", volumeDir)

		statusPath := filepath.Join(volumeDir, "status.json")
		worker.sm.HookManager.Delete(statusPath)

		return nil, nil
	})

	return err
}

// checkDynamicDirs refuses to work below directories that the pod replaced with
// a symlink. A pod that wins the race after this check is not covered.
func (worker *Worker) checkDynamicDirs(volumeName, mountID string) error {
	return status.CheckRealDirs(
		worker.cfg.Get().GetModelsDirForDynamic(volumeName),
		worker.cfg.Get().GetMountIDDirForDynamic(volumeName, mountID),
	)
}

func (worker *Worker) DeleteModel(ctx context.Context, isStaticVolume bool, volumeName, mountID string) error {
	start := time.Now()

	err := worker.deleteModel(ctx, isStaticVolume, volumeName, mountID)
	metrics.NodeOpObserve("delete_image", start, err)

	return err
}

// PullModel pulls reference into modelDir. If that already happened with the
// same filters, nothing is downloaded: a mutable tag like "latest" is not
// looked up again.
func (worker *Worker) PullModel(
	ctx context.Context,
	isStaticVolume bool,
	volumeName, mountID,
	reference,
	modelDir string,
	checkDiskQuota bool,
	excludeModelWeights bool,
	excludeFilePatterns []string,
) error {
	start := time.Now()

	statusPath := filepath.Join(filepath.Dir(modelDir), "status.json")
	err := worker.pullModel(ctx, isStaticVolume, statusPath, volumeName, mountID, reference, modelDir, pullOptions{
		checkDiskQuota: checkDiskQuota,
		filters:        status.Filters{ExcludeModelWeights: excludeModelWeights, ExcludeFilePatterns: excludeFilePatterns},
	})
	metrics.NodeOpObserve("pull_image", start, err)

	return err
}

func pullKeys(volumeName, mountID string) (inflightKey, contextKey string) {
	return fmt.Sprintf("pull-%s/%s", volumeName, mountID), fmt.Sprintf("%s/%s", volumeName, mountID)
}

// isPullingInline reports whether a pull for the volume itself is running, as
// opposed to one for a mount inside a dynamic volume.
func (worker *Worker) isPullingInline(volumeName string) bool {
	_, contextKey := pullKeys(volumeName, "")
	return worker.contextMap.Get(contextKey) != nil
}

// pulledContent is what a pull puts into the model dir.
type pulledContent struct {
	reference string
	filters   status.Filters
}

// PullModelDetached is like PullModel, but the pull is not tied to ctx.
// kubelet gives NodePublishVolume 2 minutes and then retries, so a model that
// takes longer than that would otherwise never finish downloading.
//
// If ctx is about to end, the pull keeps going and ErrPullInProgress is
// returned. A retry joins the running pull, or reuses the result if it already
// finished. Only DeleteModel (called from unpublish) and a stalled download end
// it early.
func (worker *Worker) PullModelDetached(ctx context.Context, volumeName, reference, modelDir string, checkDiskQuota, excludeModelWeights bool, excludeFilePatterns []string) error {
	statusPath := filepath.Join(filepath.Dir(modelDir), "status.json")
	inflightKey, _ := pullKeys(volumeName, "")
	bgCtx := context.WithoutCancel(ctx)
	content := pulledContent{
		reference: reference,
		filters:   status.Filters{ExcludeModelWeights: excludeModelWeights, ExcludeFilePatterns: excludeFilePatterns},
	}

	resultCh := worker.inflight.DoChan(inflightKey, func() (interface{}, error) {
		start := time.Now()
		err := worker.pullOrCleanup(bgCtx, true, statusPath, volumeName, "", reference, modelDir, pullOptions{
			checkDiskQuota: checkDiskQuota,
			filters:        content.filters,
			detached:       true,
		})
		metrics.NodeOpObserve("pull_image", start, err)
		if err != nil {
			logger.WithContext(bgCtx).WithError(err).Errorf("detached pull model failed: %s", reference)
			// Canceled means unpublished, so there won't be a retry.
			if !errors.Is(err, context.Canceled) {
				worker.setLastFailure(volumeName, err)
			}
			return content, err
		}
		worker.clearLastFailure(volumeName)
		logger.WithContext(bgCtx).Infof("detached pull model succeeded: %s (%s)", reference, time.Since(start))
		return content, nil
	})

	// ctx has the deadline of the client, which stops listening at the same
	// moment. Answer a bit earlier, or it never sees more than its own timeout.
	waitCtx := ctx
	if deadline, ok := ctx.Deadline(); ok {
		margin := min(5*time.Second, max(0, time.Until(deadline)/10))
		var cancel context.CancelFunc
		waitCtx, cancel = context.WithDeadline(ctx, deadline.Add(-margin))
		defer cancel()
	}

	select {
	case res := <-resultCh:
		if res.Err != nil {
			return errors.Wrapf(res.Err, "pull model image: %s, shared: %v", reference, res.Shared)
		}
		return nil
	case <-waitCtx.Done():
		logger.WithContext(ctx).Infof("request ends before pull finished, pull continues in background: %s", reference)
		details := reference
		progress := worker.sm.HookManager.GetProgress(statusPath)
		if summary := progress.Summary(); summary != "-" {
			details += ", " + summary
		}
		if failure := worker.getLastFailure(volumeName); failure != "" {
			details += ", previous attempt failed: " + failure
		}
		return fmt.Errorf("%w: %s", ErrPullInProgress, details)
	}
}

// maxFailureLength keeps a long list of failed attempts from filling up the
// pod event.
const maxFailureLength = 500

func (worker *Worker) setLastFailure(volumeName string, err error) {
	message := err.Error()
	if len(message) > maxFailureLength {
		// gRPC rejects messages that are not valid UTF-8.
		message = strings.ToValidUTF8(message[:maxFailureLength], "") + "..."
	}

	worker.lastFailuresMutex.Lock()
	defer worker.lastFailuresMutex.Unlock()
	worker.lastFailures[volumeName] = message
}

func (worker *Worker) getLastFailure(volumeName string) string {
	worker.lastFailuresMutex.Lock()
	defer worker.lastFailuresMutex.Unlock()
	return worker.lastFailures[volumeName]
}

func (worker *Worker) clearLastFailure(volumeName string) {
	worker.lastFailuresMutex.Lock()
	defer worker.lastFailuresMutex.Unlock()
	delete(worker.lastFailures, volumeName)
}

func (worker *Worker) pullModel(ctx context.Context, isStaticVolume bool, statusPath, volumeName, mountID, reference, modelDir string, opts pullOptions) error {
	inflightKey, _ := pullKeys(volumeName, mountID)
	value, err, shared := worker.inflight.Do(inflightKey, func() (interface{}, error) {
		return pulledContent{reference, opts.filters}, worker.pullOrCleanup(ctx, isStaticVolume, statusPath, volumeName, mountID, reference, modelDir, opts)
	})
	// This request may have joined a pull of something else.
	if pulled := value.(pulledContent); pulled.reference != reference || !pulled.filters.Equal(opts.filters) {
		return errors.Wrapf(
			ErrConflict, "another pull for the same volume and mount_id is running, its reference: %s %+v, want: %s %+v",
			pulled.reference, pulled.filters, reference, opts.filters,
		)
	}
	if err != nil {
		logger.WithContext(ctx).WithError(err).Errorf("pull model failed (shared=%v)", shared)
		return errors.Wrapf(err, "pull model image: %s, shared: %v", reference, shared)
	}
	logger.WithContext(ctx).Infof("pull model succeeded (shared=%v)", shared)

	return nil
}

// pullOrCleanup removes the volume dir when the pull fails. Only call it from
// inside the pull singleflight: DeleteModel cancels whatever pull is
// registered for the volume, so cleaning up after the singleflight returned
// could kill a retry that already started.
func (worker *Worker) pullOrCleanup(ctx context.Context, isStaticVolume bool, statusPath, volumeName, mountID, reference, modelDir string, opts pullOptions) error {
	err := worker.doPull(ctx, statusPath, volumeName, mountID, reference, modelDir, opts)
	// With an unsafe volume dir nothing was written, and DeleteModel would
	// refuse to touch it as well.
	if err != nil && !errors.Is(err, ErrConflict) && !errors.Is(err, errUnsafeVolumeDir) {
		if err2 := worker.DeleteModel(ctx, isStaticVolume, volumeName, mountID); err2 != nil {
			return fmt.Errorf("%w: %v: %w", errCleanupFailed, err2, err)
		}
	}
	return err
}

// stallTimeout returns how long a pull may go without receiving data, 0 for no
// limit.
func stallTimeout(pullCfg *config.PullConfig, detached bool) time.Duration {
	// dfdaemon writes the files itself, and not necessarily while it downloads.
	if pullCfg.DragonflyEndpoint != "" {
		return 0
	}
	if pullCfg.PullLayerTimeoutInSeconds > 0 {
		return time.Duration(pullCfg.PullLayerTimeoutInSeconds) * time.Second
	}
	if detached {
		return detachedStallTimeout
	}
	return 0
}

// watchStall cancels a pull with ErrPullStalled once hook shows no activity for
// timeout. The returned func stops watching.
func watchStall(ctx context.Context, hook *status.Hook, timeout time.Duration, cancel context.CancelCauseFunc) (stop func()) {
	if timeout <= 0 {
		return func() {}
	}

	watchCtx, stopWatch := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)

		// Every check walks the model dir, so don't do it too often.
		ticker := time.NewTicker(min(timeout/10, 30*time.Second))
		defer ticker.Stop()

		lastBytes, lastFinished := hook.Activity()
		lastChange := time.Now()
		for {
			select {
			case <-watchCtx.Done():
				return
			case <-ticker.C:
			}

			// Any change counts: the size also shrinks, when a layer is retried.
			bytes, finished := hook.Activity()
			if bytes != lastBytes || finished != lastFinished {
				lastBytes, lastFinished = bytes, finished
				lastChange = time.Now()
				continue
			}
			if time.Since(lastChange) >= timeout {
				cancel(errors.Wrapf(ErrPullStalled, "no data received for %s", timeout))
				return
			}
		}
	}()

	return func() {
		stopWatch()
		<-done
	}
}

// syncDir flushes a model to disk. Its status is trusted after a power loss,
// so the data has to be there before the status says so.
func syncDir(ctx context.Context, dir string) error {
	return filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			if path == dir && errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !entry.IsDir() && !entry.Type().IsRegular() {
			return nil
		}

		file, err := os.Open(path)
		if err != nil {
			return err
		}
		defer func() { _ = file.Close() }()
		// Some filesystems can't sync directories.
		if err := file.Sync(); err != nil && (!entry.IsDir() || !errors.Is(err, syscall.ENOTSUP) && !errors.Is(err, syscall.EINVAL)) {
			return err
		}
		return nil
	})
}

// doPull pulls under the per-volume lock and registers a cancel func for
// DeleteModel. An already completed pull of the same reference with the same
// filters is kept instead of downloaded again.
func (worker *Worker) doPull(ctx context.Context, statusPath, volumeName, mountID, reference, modelDir string, opts pullOptions) error {
	_, contextKey := pullKeys(volumeName, mountID)
	if err := worker.kmutex.Lock(context.Background(), contextKey); err != nil {
		return errors.Wrapf(err, "lock context key: %s", contextKey)
	}
	defer worker.kmutex.Unlock(contextKey)

	ctx, cancelCause := context.WithCancelCause(ctx)
	var cancel context.CancelFunc = func() { cancelCause(nil) }
	defer cancel()
	worker.contextMap.Set(contextKey, &cancel)
	defer worker.contextMap.Set(contextKey, nil)

	if mountID != "" {
		if err := worker.checkDynamicDirs(volumeName, mountID); err != nil {
			return fmt.Errorf("%w: %w", errUnsafeVolumeDir, err)
		}
		// re-mount with different reference is not supported.
		if status, _ := worker.sm.Get(statusPath); status != nil {
			if status.Reference != "" && status.Reference != reference {
				return errors.Wrapf(ErrConflict, "mount_id is re-used for different reference, origin: %s, want: %s", status.Reference, reference)
			}
		}
	}

	if worker.isPulled(statusPath, volumeName, mountID, reference, modelDir, opts.filters) {
		logger.WithContext(ctx).Infof("model already pulled, reusing it: %s", reference)
		return nil
	}

	// For hardlinked model files, we need to ensure the model
	// directory is empty before pulling.
	if err := os.RemoveAll(modelDir); err != nil {
		return errors.Wrapf(err, "cleanup model directory before pull: %s", modelDir)
	}

	hook := status.NewHook(ctx, modelDir)
	worker.sm.HookManager.Set(statusPath, hook)

	setStatus := func(state status.State) error {
		newStatus := status.Status{
			VolumeName: volumeName,
			MountID:    mountID,
			Reference:  reference,
			State:      state,
			Filters:    &opts.filters,
		}
		// The hook is gone after a restart. Progress of an unfinished pull
		// would only be misleading then.
		if state == status.StatePullSucceeded {
			newStatus.Progress = hook.GetProgress()
		}
		_, err := worker.sm.Set(statusPath, newStatus)
		return errors.Wrapf(err, "set model status")
	}

	var diskQuotaChecker *DiskQuotaChecker
	if opts.checkDiskQuota {
		if !worker.cfg.Get().Features.CheckDiskQuota {
			logger.WithContext(ctx).Warnf("disk quota check was requested, but features.check_disk_quota is disabled: %s", reference)
		} else if !worker.isModelShared(ctx, reference) {
			diskQuotaChecker = newReservingDiskQuotaChecker(worker.cfg, worker.quotaReservations, statusPath, hook.WrittenBytes)
			defer worker.quotaReservations.release(statusPath)
		}
	}
	puller := worker.newPuller(ctx, &worker.cfg.Get().PullConfig, hook, diskQuotaChecker)
	if err := setStatus(status.StatePullRunning); err != nil {
		return errors.Wrapf(err, "set status before pull model")
	}

	stopWatch := watchStall(ctx, hook, stallTimeout(&worker.cfg.Get().PullConfig, opts.detached), cancelCause)
	err := puller.Pull(ctx, reference, modelDir, opts.filters.ExcludeModelWeights, opts.filters.ExcludeFilePatterns)
	stopWatch()
	if err == nil {
		err = errors.Wrap(syncDir(ctx, modelDir), "flush model to disk")
	}
	if err != nil {
		state := status.StatePullFailed
		// modctl reports a stall as canceled, only the cause has the reason.
		if cause := context.Cause(ctx); errors.Is(cause, ErrPullStalled) {
			err = errors.Wrapf(cause, "pull model timeout")
			state = status.StatePullTimeout
		} else if errors.Is(err, context.Canceled) {
			err = errors.Wrapf(err, "pull model canceled")
			state = status.StatePullCanceled
		} else if errors.Is(err, context.DeadlineExceeded) {
			err = errors.Wrapf(err, "pull model timeout")
			state = status.StatePullTimeout
		} else {
			err = errors.Wrapf(err, "pull model failed")
		}
		if err2 := setStatus(state); err2 != nil {
			return errors.Wrapf(err, "set model status: %v", err2)
		}
		return err
	}
	if err := setStatus(status.StatePullSucceeded); err != nil {
		return errors.Wrapf(err, "set status after pull model succeeded")
	}
	return nil
}

// isPulled reports whether reference was fully pulled with the same filters and
// is still on disk.
func (worker *Worker) isPulled(statusPath, volumeName, mountID, reference, modelDir string, filters status.Filters) bool {
	st, err := worker.sm.Get(statusPath)
	if err != nil || st == nil || st.Reference != reference || !isCompleteState(st.State) {
		return false
	}
	if st.Filters == nil {
		// Written by an older driver. Inline volumes always have the same
		// filters, for all others the model could be a partial one.
		isInline := mountID == "" && !isStaticVolume(volumeName)
		if !isInline || !filters.Equal(status.Filters{}) {
			return false
		}
	} else if !st.Filters.Equal(filters) {
		return false
	}
	_, err = os.Stat(modelDir)
	return err == nil
}

func isCompleteState(state status.State) bool {
	return state == status.StatePullSucceeded || state == status.StateMounted || state == status.StateUmounted
}

// isModelShared reports whether pulling reference needs no extra space, because
// Dragonfly can hardlink it to a copy on this node. That is best effort: modctl
// doesn't insist on hardlinks. Without Dragonfly, every volume has its own copy.
func (worker *Worker) isModelShared(ctx context.Context, reference string) bool {
	return worker.cfg.Get().PullConfig.DragonflyEndpoint != "" && worker.isModelExisted(ctx, reference)
}

func (worker *Worker) isModelExisted(ctx context.Context, reference string) bool {
	volumesDir := worker.cfg.Get().GetVolumesDir()
	volumeDirs, err := os.ReadDir(volumesDir)
	if err != nil {
		if !os.IsNotExist(err) {
			logger.WithContext(ctx).WithError(err).Errorf("read volume dirs from %s", volumesDir)
		}
		return false
	}

	isModelMountedHere := func(modelDir string) bool {
		status, err := worker.sm.Get(filepath.Join(modelDir, "status.json"))
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				logger.WithContext(ctx).WithError(err).Error("failed to get volume status")
			}
			return false
		}
		if status.Reference == reference && isCompleteState(status.State) {
			if _, err := os.Stat(filepath.Join(modelDir, "model")); err == nil {
				return true
			}
		}
		return false
	}
	for _, volumeDir := range volumeDirs {
		if !volumeDir.IsDir() {
			continue
		}
		if isStaticVolume(volumeDir.Name()) {
			if isModelMountedHere(worker.cfg.Get().GetVolumeDir(volumeDir.Name())) {
				return true
			}
		}
		if isDynamicVolume(volumeDir.Name()) {
			modelsDirForDynamic := worker.cfg.Get().GetModelsDirForDynamic(volumeDir.Name())
			modelDirs, err := os.ReadDir(modelsDirForDynamic)
			if err != nil {
				logger.WithContext(ctx).WithError(err).Errorf("failed to read model dirs from %s", modelsDirForDynamic)
				continue
			}
			for _, modelDir := range modelDirs {
				if !modelDir.IsDir() {
					continue
				}

				mountID := modelDir.Name()
				if isModelMountedHere(worker.cfg.Get().GetMountIDDirForDynamic(volumeDir.Name(), mountID)) {
					return true
				}
			}
		}
	}

	return false
}
