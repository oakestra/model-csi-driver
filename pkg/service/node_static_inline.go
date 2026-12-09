package service

import (
	"context"
	"path/filepath"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/modelpack/model-csi-driver/pkg/logger"
	"github.com/modelpack/model-csi-driver/pkg/mounter"
	modelStatus "github.com/modelpack/model-csi-driver/pkg/status"
	"github.com/pkg/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *Service) nodePublishVolumeStaticInlineVolume(ctx context.Context, volumeName, targetPath, reference string, excludeModelWeights bool, excludeFilePatterns []string, asyncMount bool) (*csi.NodePublishVolumeResponse, error) {
	modelDir := s.cfg.Get().GetModelDir(volumeName)

	startedAt := time.Now()
	var err error
	if asyncMount {
		err = s.worker.PullModelDetached(ctx, volumeName, reference, modelDir, excludeModelWeights, excludeFilePatterns)
	} else {
		err = s.worker.PullModel(ctx, true, volumeName, "", reference, modelDir, false, excludeModelWeights, excludeFilePatterns)
	}
	if errors.Is(err, ErrPullInProgress) {
		// kubelet doesn't treat Aborted as final: it keeps retrying, and still
		// calls unpublish if the pod is deleted, which cancels the pull.
		return nil, status.Error(codes.Aborted, err.Error())
	}
	if err != nil {
		return nil, status.Error(codes.Internal, errors.Wrap(err, "pull model").Error())
	}
	duration := time.Since(startedAt)
	logger.WithContext(ctx).Infof("pulled model: %s %s", reference, duration)

	// Several requests can be waiting on the same pull. Without the lock and
	// re-check each would stack another bind mount, and unpublish removes one.
	mountKey := "mount-" + targetPath
	if err := s.worker.kmutex.Lock(ctx, mountKey); err != nil {
		return nil, status.Error(codes.Aborted, errors.Wrapf(err, "lock target path %s", targetPath).Error())
	}
	defer s.worker.kmutex.Unlock(mountKey)

	isMounted, err := mounter.IsMounted(ctx, targetPath)
	if err != nil {
		return nil, status.Error(codes.Internal, errors.Wrap(err, "check if target path is mounted").Error())
	}
	if isMounted {
		logger.WithContext(ctx).Info("target path was mounted by a concurrent request")
		return &csi.NodePublishVolumeResponse{}, nil
	}

	if err := mounter.Mount(
		ctx,
		mounter.NewBuilder().
			Bind().
			From(modelDir).
			MountPoint(targetPath),
	); err != nil {
		return nil, status.Error(codes.Internal, errors.Wrapf(err, "bind mount %s to target %s", modelDir, targetPath).Error())
	}

	statusPath := filepath.Join(s.cfg.Get().GetVolumeDir(volumeName), "status.json")
	volumeStatus, err := s.sm.Get(statusPath)
	if err != nil {
		return nil, status.Error(codes.Internal, errors.Wrap(err, "get volume status").Error())
	}

	// The field distinguishes inline and PVC based volume.
	volumeStatus.Inline = true
	volumeStatus.State = modelStatus.StateMounted
	if _, err := s.sm.Set(statusPath, *volumeStatus); err != nil {
		return nil, status.Error(codes.Internal, errors.Wrap(err, "set volume status").Error())
	}

	return &csi.NodePublishVolumeResponse{}, nil
}

func (s *Service) nodeUnPublishVolumeStaticInlineVolume(ctx context.Context, volumeName, targetPath string, isMounted bool) (*csi.NodeUnpublishVolumeResponse, error) {
	if isMounted {
		if err := mounter.UMount(ctx, targetPath, true); err != nil {
			return nil, status.Error(codes.Internal, errors.Wrapf(err, "unmount target path").Error())
		}
	}

	// Goes through DeleteModel so a still running async pull is canceled
	// before the dir is removed.
	if err := s.worker.DeleteModel(ctx, true, volumeName, ""); err != nil {
		return nil, status.Error(codes.Internal, errors.Wrapf(err, "remove static inline volume dir").Error())
	}

	return &csi.NodeUnpublishVolumeResponse{}, nil
}
