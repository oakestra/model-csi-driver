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

// mountReadOnly bind mounts sourceDir to targetPath. Containers must not be
// able to plant symlinks that the driver, which is privileged and works on
// sourceDir, would then follow. Connecting to csi.sock still works on a
// read-only mount.
//
// Remounting targetPath itself is not enough: mounts propagate to the host,
// where the container runtime picks them up, but later remounts don't. So the
// mount is made read-only in a staging dir first, and copied from there.
func mountReadOnly(ctx context.Context, sourceDir, targetPath string) error {
	stagingDir, err := os.MkdirTemp("", "model-csi-staging-")
	if err != nil {
		return errors.Wrap(err, "create staging dir")
	}
	// Never RemoveAll: if the unmount failed, that would delete the volume.
	defer func() { _ = os.Remove(stagingDir) }()

	if err := mounter.Mount(ctx, mounter.NewBuilder().RBind().From(sourceDir).MountPoint(stagingDir)); err != nil {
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

	if err := mounter.Mount(ctx, mounter.NewBuilder().RemountReadOnly().MountPoint(stagingDir)); err != nil {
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

	if err = mountReadOnly(ctx, sourceVolumeDir, targetPath); err != nil {
		return nil, status.Error(codes.Internal, errors.Wrapf(err, "bind mount %s to target", sourceVolumeDir).Error())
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
