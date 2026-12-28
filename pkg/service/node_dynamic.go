package service

import (
	"context"
	"os"
	"path/filepath"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/modelpack/model-csi-driver/pkg/logger"
	"github.com/modelpack/model-csi-driver/pkg/mounter"
	modelStatus "github.com/modelpack/model-csi-driver/pkg/status"
	"github.com/modelpack/model-csi-driver/pkg/utils"
	"github.com/pkg/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const cleanupUMountTimeout = 10 * time.Second

// tmpfsSize is plenty for the two mount points and status.json.
const tmpfsSize = "1048576"

// mountDynamicVolume makes sourceDir visible at targetPath, read-only.
// Containers must not be able to plant symlinks that the driver, which is
// privileged and works on sourceDir, would then follow. Connecting to csi.sock
// still works on a read-only mount.
//
// A read-only bind mount is not enough. Unless the volumeMount is readOnly, the
// container runtime clears the flag of the mount it gets, but not of those
// below it. So the top level is a tmpfs whose superblock is read-only, with
// the dirs of the volume mounted into it.
//
// It is put together in a staging dir: mounts propagate to the host, where the
// container runtime picks them up, but later remounts don't.
func mountDynamicVolume(ctx context.Context, sourceDir, targetPath string) error {
	stagingDir, err := os.MkdirTemp("", "model-csi-staging-")
	if err != nil {
		return errors.Wrap(err, "create staging dir")
	}
	// Never RemoveAll: if the unmount failed, that would delete the volume.
	defer func() { _ = os.Remove(stagingDir) }()

	if err := mounter.Mount(ctx, mounter.NewBuilder().Tmpfs().Size(tmpfsSize).MountPoint(stagingDir)); err != nil {
		return errors.Wrap(err, "mount staging dir")
	}
	defer func() {
		// Also needed if ctx expiring is what made the publish fail.
		umountCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupUMountTimeout)
		defer cancel()
		if err := mounter.UMount(umountCtx, stagingDir, true); err != nil {
			logger.WithContext(ctx).WithError(err).Errorf("unmount staging dir: %s", stagingDir)
		}
	}()
	// If / is shared, which is the default with systemd, the target would become
	// a peer of the staging mount and lose its dirs when that gets unmounted.
	if err := mounter.Mount(ctx, mounter.NewBuilder().MakePrivate().MountPoint(stagingDir)); err != nil {
		return errors.Wrap(err, "make staging dir private")
	}
	if err := os.Chmod(stagingDir, 0755); err != nil {
		return errors.Wrap(err, "chmod staging dir")
	}

	// model-csi-cli reads the volume name from it. The driver doesn't change it
	// after publishing, so a copy is fine.
	statusBytes, err := os.ReadFile(filepath.Join(sourceDir, "status.json"))
	if err != nil {
		return errors.Wrap(err, "read volume status")
	}
	if err := os.WriteFile(filepath.Join(stagingDir, "status.json"), statusBytes, 0644); err != nil {
		return errors.Wrap(err, "copy volume status")
	}

	for _, name := range []string{"models", "csi"} {
		dir := filepath.Join(stagingDir, name)
		if err := mounter.Mount(ctx, mounter.NewBuilder().Bind().From(filepath.Join(sourceDir, name)).MountPoint(dir)); err != nil {
			return errors.Wrapf(err, "mount %s dir", name)
		}
		if err := mounter.Mount(ctx, mounter.NewBuilder().RemountReadOnly().MountPoint(dir)); err != nil {
			return errors.Wrapf(err, "remount %s dir read-only", name)
		}
	}
	if err := mounter.Mount(ctx, mounter.NewBuilder().RemountFSReadOnly().MountPoint(stagingDir)); err != nil {
		return errors.Wrap(err, "remount staging dir read-only")
	}

	if err := mounter.Mount(ctx, mounter.NewBuilder().RBind().From(stagingDir).MountPoint(targetPath)); err != nil {
		return errors.Wrap(err, "mount target")
	}
	return nil
}

func (s *Service) nodePublishVolumeDynamicForRootMount(ctx context.Context, volumeName, targetPath string) (*csi.NodePublishVolumeResponse, error) {
	sourceModelsDir := s.cfg.Get().GetModelsDirForDynamic(volumeName)
	if err := os.MkdirAll(sourceModelsDir, 0755); err != nil {
		return nil, status.Error(codes.Internal, errors.Wrap(err, "create source models dir").Error())
	}

	sourceCSISockPath := s.cfg.Get().GetCSISockPathForDynamic(volumeName)
	_, err := s.DynamicServerManager.CreateServer(ctx, sourceCSISockPath, volumeName)
	if err != nil {
		return nil, status.Error(codes.Internal, errors.Wrap(err, "create dynamic csi server").Error())
	}

	sourceVolumeDir := s.cfg.Get().GetVolumeDirForDynamic(volumeName)
	statusPath := filepath.Join(sourceVolumeDir, "status.json")
	_, err = s.sm.Set(statusPath, modelStatus.Status{
		VolumeName: volumeName,
	})
	if err != nil {
		return nil, status.Error(codes.Internal, errors.Wrap(err, "create volume status").Error())
	}

	if err = mountDynamicVolume(ctx, sourceVolumeDir, targetPath); err != nil {
		return nil, status.Error(codes.Internal, errors.Wrapf(err, "mount %s to target", sourceVolumeDir).Error())
	}

	return &csi.NodePublishVolumeResponse{}, nil
}

func (s *Service) nodeUnPublishVolumeDynamic(ctx context.Context, volumeName, targetPath string, isMounted bool) (*csi.NodeUnpublishVolumeResponse, error) {
	// Close the server first so that the pod can't start new mounts anymore.
	sourceCSISockPath := s.cfg.Get().GetCSISockPathForDynamic(volumeName)
	if err := s.DynamicServerManager.CloseServer(ctx, sourceCSISockPath); err != nil {
		logger.WithContext(ctx).WithError(err).Errorf("close dynamic csi server")
	}

	sourceCSIDir := s.cfg.Get().GetCSISockDirForDynamic(volumeName)
	volumeDir := s.cfg.Get().GetVolumeDirForDynamic(volumeName)

	sameDevice, err := utils.IsInSameDevice(sourceCSIDir, volumeDir)
	if err != nil {
		logger.WithContext(ctx).WithError(err).Warnf("check same device for csi dir and volume dir")
	}
	logger.WithContext(ctx).Infof("check csi dir and volume dir in same device: %v", sameDevice)
	if err == nil && !sameDevice {
		// Deprecated: use DynamicServerManager to manage dynamic csi.sock servers,
		// keep this for backward compatibility.
		if err := mounter.UMount(ctx, sourceCSIDir, true); err != nil {
			logger.WithContext(ctx).WithError(err).Warnf("unmount csi directory path")
		}
	}

	if isMounted {
		if err := mounter.UMount(ctx, targetPath, true); err != nil {
			return nil, status.Error(codes.Internal, errors.Wrapf(err, "unmount target path").Error())
		}
	}

	// Closing the server only cancels requests without waiting for them, and
	// doesn't reach pulls started over the external endpoint at all. A pull
	// that outlives the volume dir would create it again.
	if err := s.worker.DeleteVolumeMounts(ctx, volumeName); err != nil {
		return nil, status.Error(codes.Internal, errors.Wrap(err, "delete dynamic volume mounts").Error())
	}

	sourceVolumeDir := s.cfg.Get().GetVolumeDirForDynamic(volumeName)
	if err := os.RemoveAll(sourceVolumeDir); err != nil {
		return nil, status.Error(codes.Internal, errors.Wrapf(err, "remove dynamic volume dir").Error())
	}
	// Hooks of mounts the pod didn't delete itself would stay around forever.
	s.sm.HookManager.DeleteByPrefix(sourceVolumeDir + string(filepath.Separator))

	return &csi.NodeUnpublishVolumeResponse{}, nil
}
