package service

import (
	"context"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/modelpack/model-csi-driver/pkg/status"
	"github.com/pkg/errors"
)

// keysWithPrefix returns the keys of all registered pulls starting with prefix.
func (cm *ContextMap) keysWithPrefix(prefix string) []string {
	cm.mutex.Lock()
	defer cm.mutex.Unlock()

	var keys []string
	for key := range cm.cancelFuncs {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	return keys
}

// volumeMountIDs returns the mounts of a dynamic volume: those on disk plus
// those whose pull is registered but has not created its directory yet.
func (worker *Worker) volumeMountIDs(volumeName string) ([]string, error) {
	modelsDir := worker.cfg.Get().GetModelsDirForDynamic(volumeName)
	seen := map[string]bool{}

	stat, err := os.Lstat(modelsDir)
	switch {
	case err == nil && !stat.IsDir():
		// Pods could write to volumes mounted by older driver versions.
		// Following a symlink here would delete files outside the volume.
		if err := os.Remove(modelsDir); err != nil {
			return nil, errors.Wrapf(err, "remove invalid models dir: %s", modelsDir)
		}
	case err == nil:
		entries, err := os.ReadDir(modelsDir)
		if err != nil && !os.IsNotExist(err) {
			return nil, errors.Wrapf(err, "read models dir: %s", modelsDir)
		}
		for _, entry := range entries {
			if entry.IsDir() {
				seen[entry.Name()] = true
				continue
			}
			// Not a mount. DeleteModel would refuse a symlink, and unpublish
			// would then fail forever. Remove doesn't follow it.
			path := filepath.Join(modelsDir, entry.Name())
			if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
				return nil, errors.Wrapf(err, "remove invalid mount: %s", path)
			}
		}
	case !os.IsNotExist(err):
		return nil, errors.Wrapf(err, "stat models dir: %s", modelsDir)
	}

	prefix := volumeName + "/"
	for _, key := range worker.contextMap.keysWithPrefix(prefix) {
		seen[strings.TrimPrefix(key, prefix)] = true
	}

	mountIDs := make([]string, 0, len(seen))
	for mountID := range seen {
		mountIDs = append(mountIDs, mountID)
	}
	sort.Strings(mountIDs)
	return mountIDs, nil
}

// DeleteVolumeMounts deletes all mounts of a dynamic volume. It cancels their
// running pulls, whichever endpoint started them, and waits for them to stop.
func (worker *Worker) DeleteVolumeMounts(ctx context.Context, volumeName string) error {
	// A pull that was queued behind one of the deletes starts only afterwards,
	// so look again until nothing is left.
	for pass := 0; ; pass++ {
		mountIDs, err := worker.volumeMountIDs(volumeName)
		if err != nil {
			return err
		}
		if len(mountIDs) == 0 {
			return nil
		}
		if err := ctx.Err(); err != nil && pass > 0 {
			return errors.Wrapf(err, "delete mounts of volume: %s", volumeName)
		}
		for _, mountID := range mountIDs {
			// Without a mount ID it is the pull of an inline volume that was
			// unpublished before its status was written.
			err := worker.DeleteModel(ctx, mountID == "", volumeName, mountID)
			if errors.Is(err, status.ErrUnsafePath) {
				// Replaced since it was listed, the next pass removes it.
				continue
			}
			if err != nil {
				return errors.Wrapf(err, "delete mount: %s/%s", volumeName, mountID)
			}
		}
	}
}
