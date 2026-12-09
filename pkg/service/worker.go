package service

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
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
}

func NewWorker(cfg *config.Config, sm *status.StatusManager) (*Worker, error) {
	return &Worker{
		cfg:        cfg,
		newPuller:  NewPuller,
		sm:         sm,
		inflight:   singleflight.Group{},
		contextMap: NewContextMap(),
		kmutex:     kmutex.New(),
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

func (worker *Worker) DeleteModel(ctx context.Context, isStaticVolume bool, volumeName, mountID string) error {
	start := time.Now()

	err := worker.deleteModel(ctx, isStaticVolume, volumeName, mountID)
	metrics.NodeOpObserve("delete_image", start, err)

	return err
}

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
	err := worker.pullModel(ctx, isStaticVolume, statusPath, volumeName, mountID, reference, modelDir, checkDiskQuota, excludeModelWeights, excludeFilePatterns)
	metrics.NodeOpObserve("pull_image", start, err)

	return err
}

func pullKeys(volumeName, mountID string) (inflightKey, contextKey string) {
	return fmt.Sprintf("pull-%s/%s", volumeName, mountID), fmt.Sprintf("%s/%s", volumeName, mountID)
}

// PullModelDetached is like PullModel, but the pull is not tied to ctx.
// kubelet gives NodePublishVolume 2 minutes and then retries, so a model that
// takes longer than that would otherwise never finish downloading.
//
// If ctx ends first, the pull keeps going and ErrPullInProgress is returned.
// A retry joins the running pull, or reuses the result if it already finished.
// Only DeleteModel (called from unpublish) cancels it.
func (worker *Worker) PullModelDetached(ctx context.Context, volumeName, reference, modelDir string, excludeModelWeights bool, excludeFilePatterns []string) error {
	statusPath := filepath.Join(filepath.Dir(modelDir), "status.json")
	inflightKey, _ := pullKeys(volumeName, "")
	bgCtx := context.WithoutCancel(ctx)

	resultCh := worker.inflight.DoChan(inflightKey, func() (interface{}, error) {
		start := time.Now()
		err := worker.pullOrCleanup(bgCtx, true, statusPath, volumeName, "", reference, modelDir, false, excludeModelWeights, excludeFilePatterns, true)
		metrics.NodeOpObserve("pull_image", start, err)
		if err != nil {
			logger.WithContext(bgCtx).WithError(err).Errorf("detached pull model failed: %s", reference)
			return nil, err
		}
		logger.WithContext(bgCtx).Infof("detached pull model succeeded: %s (%s)", reference, time.Since(start))
		return nil, nil
	})

	select {
	case res := <-resultCh:
		if res.Err != nil {
			return errors.Wrapf(res.Err, "pull model image: %s, shared: %v", reference, res.Shared)
		}
		return nil
	case <-ctx.Done():
		logger.WithContext(ctx).Infof("request ended before pull finished, pull continues in background: %s", reference)
		return errors.Wrapf(ErrPullInProgress, "%s: %v", reference, ctx.Err())
	}
}

func (worker *Worker) pullModel(ctx context.Context, isStaticVolume bool, statusPath, volumeName, mountID, reference, modelDir string, checkDiskQuota, excludeModelWeights bool, excludeFilePatterns []string) error {
	inflightKey, _ := pullKeys(volumeName, mountID)
	_, err, shared := worker.inflight.Do(inflightKey, func() (interface{}, error) {
		return nil, worker.pullOrCleanup(ctx, isStaticVolume, statusPath, volumeName, mountID, reference, modelDir, checkDiskQuota, excludeModelWeights, excludeFilePatterns, false)
	})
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
func (worker *Worker) pullOrCleanup(ctx context.Context, isStaticVolume bool, statusPath, volumeName, mountID, reference, modelDir string, checkDiskQuota, excludeModelWeights bool, excludeFilePatterns []string, reusePulled bool) error {
	err := worker.doPull(ctx, statusPath, volumeName, mountID, reference, modelDir, checkDiskQuota, excludeModelWeights, excludeFilePatterns, reusePulled)
	if err != nil && !errors.Is(err, ErrConflict) {
		if err2 := worker.DeleteModel(ctx, isStaticVolume, volumeName, mountID); err2 != nil {
			return errors.Wrapf(err, "delete model: %v", err2)
		}
	}
	return err
}

// doPull pulls under the per-volume lock and registers a cancel func for
// DeleteModel. With reusePulled, an already completed pull of the same
// reference is kept instead of downloaded again.
func (worker *Worker) doPull(ctx context.Context, statusPath, volumeName, mountID, reference, modelDir string, checkDiskQuota, excludeModelWeights bool, excludeFilePatterns []string, reusePulled bool) error {
	setStatus := func(state status.State) (*status.Status, error) {
		status, err := worker.sm.Set(statusPath, status.Status{
			VolumeName: volumeName,
			MountID:    mountID,
			Reference:  reference,
			State:      state,
		})
		if err != nil {
			return nil, errors.Wrapf(err, "set model status")
		}
		return status, nil
	}

	_, contextKey := pullKeys(volumeName, mountID)
	if err := worker.kmutex.Lock(context.Background(), contextKey); err != nil {
		return errors.Wrapf(err, "lock context key: %s", contextKey)
	}
	defer worker.kmutex.Unlock(contextKey)

	var cancel context.CancelFunc
	ctx, cancel = context.WithCancel(ctx)
	defer cancel()
	worker.contextMap.Set(contextKey, &cancel)
	defer worker.contextMap.Set(contextKey, nil)

	// re-mount with different reference is not supported.
	if mountID != "" {
		if status, _ := worker.sm.Get(statusPath); status != nil {
			if status.Reference != "" && status.Reference != reference {
				return errors.Wrapf(ErrConflict, "mount_id is re-used for different reference, origin: %s, want: %s", status.Reference, reference)
			}
		}
	}

	if reusePulled && worker.isPulled(statusPath, reference, modelDir) {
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

	var diskQuotaChecker *DiskQuotaChecker
	checkDiskQuota = worker.cfg.Get().Features.CheckDiskQuota && checkDiskQuota && !worker.isModelExisted(ctx, reference)
	if checkDiskQuota {
		diskQuotaChecker = NewDiskQuotaChecker(worker.cfg)
	}
	puller := worker.newPuller(ctx, &worker.cfg.Get().PullConfig, hook, diskQuotaChecker)
	_, err := setStatus(status.StatePullRunning)
	if err != nil {
		return errors.Wrapf(err, "set status before pull model")
	}
	if err := puller.Pull(ctx, reference, modelDir, excludeModelWeights, excludeFilePatterns); err != nil {
		if errors.Is(err, context.Canceled) {
			err = errors.Wrapf(err, "pull model canceled")
			if _, err2 := setStatus(status.StatePullCanceled); err2 != nil {
				return errors.Wrapf(err, "set model status: %v", err2)
			}
		} else if errors.Is(err, context.DeadlineExceeded) {
			err = errors.Wrapf(err, "pull model timeout")
			if _, err2 := setStatus(status.StatePullTimeout); err2 != nil {
				return errors.Wrapf(err, "set model status: %v", err2)
			}
		} else {
			err = errors.Wrapf(err, "pull model failed")
			if _, err2 := setStatus(status.StatePullFailed); err2 != nil {
				return errors.Wrapf(err, "set model status: %v", err2)
			}
		}
		return err
	}
	_, err = setStatus(status.StatePullSucceeded)
	if err != nil {
		return errors.Wrapf(err, "set status after pull model succeeded")
	}
	return nil
}

// isPulled reports whether reference was fully pulled and is still on disk.
func (worker *Worker) isPulled(statusPath, reference, modelDir string) bool {
	st, err := worker.sm.Get(statusPath)
	if err != nil || st == nil || st.Reference != reference {
		return false
	}
	if st.State != status.StatePullSucceeded && st.State != status.StateMounted {
		return false
	}
	_, err = os.Stat(modelDir)
	return err == nil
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
		if status.Reference == reference {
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
