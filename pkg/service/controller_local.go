package service

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/modelpack/model-csi-driver/pkg/logger"
	"github.com/modelpack/model-csi-driver/pkg/tracing"
	"github.com/pkg/errors"
	"go.opentelemetry.io/otel/attribute"
	otelCodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *Service) localCreateVolume(ctx context.Context, req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, bool, error) {
	volumeName := req.GetName()
	parameters := req.GetParameters()

	if parameters == nil {
		parameters = map[string]string{}
	}

	modelType := strings.TrimSpace(parameters[s.cfg.Get().ParameterKeyType()])
	modelReference := strings.TrimSpace(parameters[s.cfg.Get().ParameterKeyReference()])
	mountID := strings.TrimSpace(parameters[s.cfg.Get().ParameterKeyMountID()])
	checkDiskQuotaParam := strings.TrimSpace(parameters[s.cfg.Get().ParameterKeyCheckDiskQuota()])
	excludeModelWeightsParam := strings.TrimSpace(parameters[s.cfg.Get().ParameterKeyExcludeModelWeights()])
	isStaticVolume := mountID == ""

	if volumeName == "" {
		return nil, isStaticVolume, status.Error(codes.InvalidArgument, "missing required parameter: volumeName")
	}
	if err := checkPathComponent("volumeName", volumeName); err != nil {
		return nil, isStaticVolume, err
	}
	if !isStaticVolume {
		if err := checkPathComponent(s.cfg.Get().ParameterKeyMountID(), mountID); err != nil {
			return nil, isStaticVolume, err
		}
	}

	if modelType == "" {
		return nil, isStaticVolume, status.Errorf(codes.InvalidArgument, "missing required parameter: %s", s.cfg.Get().ParameterKeyType())
	}

	if modelReference == "" {
		return nil, isStaticVolume, status.Errorf(codes.InvalidArgument, "missing required parameter: %s", s.cfg.Get().ParameterKeyReference())
	}

	if modelType != "image" {
		return nil, isStaticVolume, status.Error(codes.InvalidArgument, fmt.Sprintf("unsupported model type: %s", modelType))
	}
	checkDiskQuota := false
	if checkDiskQuotaParam != "" {
		var err error
		checkDiskQuota, err = strconv.ParseBool(checkDiskQuotaParam)
		if err != nil {
			return nil, isStaticVolume, status.Errorf(codes.InvalidArgument, "invalid parameter:%s: %v", s.cfg.Get().ParameterKeyCheckDiskQuota(), err)
		}
	}
	excludeModelWeights := false
	if excludeModelWeightsParam != "" {
		var err error
		excludeModelWeights, err = strconv.ParseBool(excludeModelWeightsParam)
		if err != nil {
			return nil, isStaticVolume, status.Errorf(codes.InvalidArgument, "invalid parameter:%s: %v", s.cfg.Get().ParameterKeyExcludeModelWeights(), err)
		}
	}
	excludeFilePatterns := []string{}
	if excludeFilePatternsParam := strings.TrimSpace(parameters[s.cfg.Get().ParameterKeyExcludeFilePatterns()]); excludeFilePatternsParam != "" {
		if err := json.Unmarshal([]byte(excludeFilePatternsParam), &excludeFilePatterns); err != nil {
			return nil, isStaticVolume, status.Errorf(codes.InvalidArgument, "invalid parameter:%s: %v", s.cfg.Get().ParameterKeyExcludeFilePatterns(), err)
		}
	}

	parentSpan := trace.SpanFromContext(ctx)
	parentSpan.SetAttributes(attribute.String("volume_name", volumeName))
	parentSpan.SetAttributes(attribute.String("reference", modelReference))
	parentSpan.SetAttributes(attribute.Bool("static_volume", isStaticVolume))

	if isStaticVolume {
		modelDir := s.cfg.Get().GetModelDir(volumeName)
		startedAt := time.Now()
		ctx, span := tracing.Tracer.Start(ctx, "PullModel")
		span.SetAttributes(attribute.String("model_dir", modelDir))
		if err := s.worker.PullModel(ctx, isStaticVolume, volumeName, "", modelReference, modelDir, checkDiskQuota, excludeModelWeights, excludeFilePatterns); err != nil {
			span.SetStatus(otelCodes.Error, "failed to pull model")
			span.RecordError(err)
			span.End()
			if errors.Is(err, syscall.ENOSPC) {
				return nil, isStaticVolume, status.Error(codes.ResourceExhausted, errors.Wrap(err, "pull model for static volume").Error())
			}
			return nil, isStaticVolume, status.Error(codes.Internal, errors.Wrap(err, "pull model").Error())
		}
		span.End()
		duration := time.Since(startedAt)
		logger.WithContext(ctx).Infof("pulled model: %s %s", modelReference, duration)

		return &csi.CreateVolumeResponse{
			Volume: &csi.Volume{
				VolumeId:      volumeName,
				VolumeContext: map[string]string{},
			},
		}, isStaticVolume, nil
	}

	volumeDir := s.cfg.Get().GetVolumeDirForDynamic(volumeName)
	if _, err := os.Stat(volumeDir); err != nil {
		if os.IsNotExist(err) {
			return nil, isStaticVolume, status.Error(codes.Internal, fmt.Sprintf("volume directory does not exist: %s", volumeDir))
		}
		return nil, isStaticVolume, status.Error(codes.Internal, errors.Wrapf(err, "stat volume directory: %s", volumeDir).Error())
	}

	modelDir := s.cfg.Get().GetModelDirForDynamic(volumeName, mountID)
	startedAt := time.Now()
	ctx, span := tracing.Tracer.Start(ctx, "PullModel")
	span.SetAttributes(attribute.String("model_dir", modelDir))
	if err := s.worker.PullModel(ctx, isStaticVolume, volumeName, mountID, modelReference, modelDir, checkDiskQuota, excludeModelWeights, excludeFilePatterns); err != nil {
		span.SetStatus(otelCodes.Error, "failed to pull model")
		span.RecordError(err)
		span.End()
		if errors.Is(err, syscall.ENOSPC) {
			return nil, isStaticVolume, status.Error(codes.ResourceExhausted, errors.Wrap(err, "pull model for dynamic volume").Error())
		}
		if errors.Is(err, ErrConflict) {
			return nil, isStaticVolume, status.Error(codes.AlreadyExists, errors.Wrap(err, "pull model for dynamic volume").Error())
		}
		return nil, isStaticVolume, status.Error(codes.Internal, errors.Wrap(err, "pull model for dynamic volume").Error())
	}
	span.End()
	duration := time.Since(startedAt)
	logger.WithContext(ctx).Infof("pulled model: %s, mount id: %s %s", modelReference, mountID, duration)
	volumeID := fmt.Sprintf("%s/%s", volumeName, mountID)

	return &csi.CreateVolumeResponse{
		Volume: &csi.Volume{
			VolumeId:      volumeID,
			VolumeContext: map[string]string{},
		},
	}, isStaticVolume, nil
}

func (s *Service) localDeleteVolume(ctx context.Context, req *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, bool, error) {
	volumeID := req.GetVolumeId()
	if volumeID == "" {
		return nil, true, status.Error(codes.InvalidArgument, "missing required parameter: volumeID")
	}

	volumeIDs := strings.Split(volumeID, "/")
	isStaticVolume := len(volumeIDs) == 1
	for _, part := range volumeIDs {
		if err := checkPathComponent("volumeID", part); err != nil {
			return nil, isStaticVolume, err
		}
	}

	parentSpan := trace.SpanFromContext(ctx)
	parentSpan.SetAttributes(attribute.Bool("static_volume", isStaticVolume))

	ctx, span := tracing.Tracer.Start(ctx, "DeleteModel")
	defer span.End()
	if isStaticVolume {
		parentSpan.SetAttributes(attribute.String("volume_name", volumeID))
		err := s.worker.DeleteModel(ctx, isStaticVolume, volumeID, "")
		if err != nil {
			span.SetStatus(otelCodes.Error, "failed to delete model")
			span.RecordError(err)
			return nil, isStaticVolume, status.Error(codes.Internal, errors.Wrap(err, "delete model").Error())
		}
		return &csi.DeleteVolumeResponse{}, isStaticVolume, nil
	} else if len(volumeIDs) == 2 {
		volumeName := volumeIDs[0]
		mountID := volumeIDs[1]
		parentSpan.SetAttributes(attribute.String("volume_name", volumeName))
		parentSpan.SetAttributes(attribute.String("mount_id", mountID))
		// Pods could write to volumes mounted by older driver versions, and
		// following a symlink here would delete files outside the volume.
		modelsDir := s.cfg.Get().GetModelsDirForDynamic(volumeName)
		if stat, err := os.Lstat(modelsDir); err == nil && !stat.IsDir() {
			return nil, isStaticVolume, status.Errorf(codes.FailedPrecondition, "not a directory: %s", modelsDir)
		}
		err := s.worker.DeleteModel(ctx, isStaticVolume, volumeName, mountID)
		if err != nil {
			span.SetStatus(otelCodes.Error, "failed to delete model")
			span.RecordError(err)
			return nil, isStaticVolume, status.Error(codes.Internal, errors.Wrap(err, "delete model").Error())
		}
		return &csi.DeleteVolumeResponse{}, isStaticVolume, nil
	}

	return nil, isStaticVolume, status.Error(codes.InvalidArgument, "invalid volumeId format")
}

// listCandidate is a volume or dynamic mount that localListVolumes may return.
type listCandidate struct {
	volumeID   string
	statusPath string
}

// listCandidates returns everything with a status file, in a stable order.
// IDs come from the directory names, because pods could write to the status
// files of dynamic mounts.
func (s *Service) listCandidates(ctx context.Context) ([]listCandidate, error) {
	volumesDir := s.cfg.Get().GetVolumesDir()
	volumeDirEntries, err := os.ReadDir(volumesDir)
	if errors.Is(err, os.ErrNotExist) {
		// The dir appears with the first volume, so a fresh node has nothing to list.
		return nil, nil
	}
	if err != nil {
		return nil, errors.Wrap(err, "read volumes dir")
	}

	candidates := []listCandidate{}
	add := func(volumeID, statusPath string) {
		// gRPC can't transport strings that are not valid UTF-8.
		if _, err := os.Stat(statusPath); err == nil && utf8.ValidString(volumeID) {
			candidates = append(candidates, listCandidate{volumeID: volumeID, statusPath: statusPath})
		}
	}
	for _, entry := range volumeDirEntries {
		if !entry.IsDir() {
			continue
		}
		volumeName := entry.Name()
		modelsDir := s.cfg.Get().GetModelsDirForDynamic(volumeName)
		mountDirEntries, err := os.ReadDir(modelsDir)
		if errors.Is(err, os.ErrNotExist) {
			add(volumeName, filepath.Join(volumesDir, volumeName, "status.json"))
			continue
		}
		if err != nil {
			logger.WithContext(ctx).WithError(err).Warnf("failed to read models dir of volume: %s", volumeName)
			continue
		}
		// The status file at the root of a dynamic volume only has its name.
		for _, mountEntry := range mountDirEntries {
			if mountEntry.IsDir() {
				add(volumeName+"/"+mountEntry.Name(), filepath.Join(modelsDir, mountEntry.Name(), "status.json"))
			}
		}
	}
	return candidates, nil
}

func (s *Service) localListVolumes(
	ctx context.Context,
	req *csi.ListVolumesRequest) (
	*csi.ListVolumesResponse, error) {
	maxEntries := int(req.GetMaxEntries())
	if maxEntries < 0 {
		return nil, status.Errorf(codes.InvalidArgument, "invalid parameter: max_entries: %d", maxEntries)
	}

	candidates, err := s.listCandidates(ctx)
	if err != nil {
		logger.WithContext(ctx).WithError(err).Errorf("failed to list volume dirs")
		return nil, status.Error(codes.Internal, err.Error())
	}

	next := 0
	if token := req.GetStartingToken(); token != "" {
		next, err = strconv.Atoi(token)
		if err != nil || next < 0 || next > len(candidates) {
			// The CSI spec wants Aborted here, the caller then starts over.
			return nil, status.Errorf(codes.Aborted, "invalid parameter: starting_token: %q", token)
		}
	}

	entries := []*csi.ListVolumesResponse_Entry{}
	for ; next < len(candidates) && (maxEntries == 0 || len(entries) < maxEntries); next++ {
		candidate := candidates[next]
		modelStatus, err := s.sm.Get(candidate.statusPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			logger.WithContext(ctx).WithError(err).Errorf("failed to get status of volume: %s", candidate.volumeID)
			return nil, status.Error(codes.Internal, err.Error())
		}
		progress, err := modelStatus.Progress.String()
		if err != nil {
			logger.WithContext(ctx).WithError(err).Errorf("failed to marshal progress")
			return nil, status.Error(codes.Internal, err.Error())
		}
		entries = append(entries, &csi.ListVolumesResponse_Entry{
			Volume: &csi.Volume{
				VolumeId: candidate.volumeID,
				VolumeContext: map[string]string{
					s.cfg.Get().ParameterKeyReference():      modelStatus.Reference,
					s.cfg.Get().ParameterKeyStatusState():    modelStatus.State,
					s.cfg.Get().ParameterKeyStatusProgress(): progress,
				},
			},
		})
	}

	resp := &csi.ListVolumesResponse{Entries: entries}
	if next < len(candidates) {
		resp.NextToken = strconv.Itoa(next)
	}
	return resp, nil
}
