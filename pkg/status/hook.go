package status

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	oldModelspec "github.com/dragonflyoss/model-spec/specs-go/v1"
	"github.com/dustin/go-humanize"
	"github.com/modelpack/model-csi-driver/pkg/logger"
	"github.com/modelpack/model-csi-driver/pkg/metrics"
	"github.com/modelpack/model-csi-driver/pkg/tracing"
	modelspec "github.com/modelpack/model-spec/specs-go/v1"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"go.opentelemetry.io/otel/attribute"
	otelCodes "go.opentelemetry.io/otel/codes"
)

type HookManager struct {
	mutex sync.RWMutex
	hooks map[string]*Hook
}

func NewHookManager() *HookManager {
	return &HookManager{
		hooks: make(map[string]*Hook),
	}
}

func (hm *HookManager) GetProgress(key string) Progress {
	hm.mutex.RLock()
	defer hm.mutex.RUnlock()

	hook, exists := hm.hooks[key]
	if exists {
		return hook.GetProgress()
	}

	return Progress{}
}

func (hm *HookManager) Set(key string, hook *Hook) {
	hm.mutex.Lock()
	defer hm.mutex.Unlock()

	hm.hooks[key] = hook
}

func (hm *HookManager) Delete(key string) {
	hm.mutex.Lock()
	defer hm.mutex.Unlock()

	delete(hm.hooks, key)
}

func (hm *HookManager) DeleteByPrefix(prefix string) {
	hm.mutex.Lock()
	defer hm.mutex.Unlock()

	for key := range hm.hooks {
		if strings.HasPrefix(key, prefix) {
			delete(hm.hooks, key)
		}
	}
}

type Hook struct {
	ctx        context.Context
	mutex      sync.RWMutex
	manifest   *ocispec.Manifest
	outputDir  string
	total      int
	totalBytes int64
	pulled     atomic.Uint32
	progress   map[digest.Digest]*ProgressItem
}

// outputDir is where layers get extracted. Leave it empty to skip sampling
// in-flight bytes.
func NewHook(ctx context.Context, outputDir string) *Hook {
	return &Hook{
		ctx:       ctx,
		outputDir: outputDir,
		progress:  make(map[digest.Digest]*ProgressItem),
	}
}

func (h *Hook) getProgressDesc() string {
	finished := h.pulled.Load()
	if h.manifest == nil {
		return fmt.Sprintf("%d/unknown", finished)
	}

	total := h.getTotal()

	return fmt.Sprintf("%d/%d", finished, total)
}

func (h *Hook) getTotal() int {
	// Prefer using the total set externally (SetTotal) first.
	if h.total > 0 {
		return h.total
	}

	if h.manifest != nil {
		return len(h.manifest.Layers)
	}

	return 0
}

func (h *Hook) getTotalBytes() int64 {
	if h.totalBytes > 0 {
		return h.totalBytes
	}

	if h.manifest == nil {
		return 0
	}

	// Items are keyed by digest, so count shared blobs once here too.
	seen := make(map[digest.Digest]bool, len(h.manifest.Layers))
	var total int64
	for _, layer := range h.manifest.Layers {
		if seen[layer.Digest] {
			continue
		}
		seen[layer.Digest] = true
		total += layer.Size
	}

	return total
}

func (h *Hook) SetTotal(total int) {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	h.total = total
}

// SetTotalBytes overrides the manifest-based total for partial fetches.
func (h *Hook) SetTotalBytes(totalBytes int64) {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	h.totalBytes = totalBytes
}

func (h *Hook) BeforePullLayer(desc ocispec.Descriptor, manifest ocispec.Manifest) {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	filePath := ""
	if desc.Annotations != nil {
		if desc.Annotations[modelspec.AnnotationFilepath] != "" {
			filePath = fmt.Sprintf("/%s", desc.Annotations[modelspec.AnnotationFilepath])
		} else if desc.Annotations[oldModelspec.AnnotationFilepath] != "" {
			// Support old annotation for backward compatibility
			filePath = fmt.Sprintf("/%s", desc.Annotations[oldModelspec.AnnotationFilepath])
		}
	}

	_, span := tracing.Tracer.Start(h.ctx, "PullLayer")
	span.SetAttributes(attribute.String("digest", desc.Digest.String()))
	span.SetAttributes(attribute.String("media_type", desc.MediaType))
	span.SetAttributes(attribute.String("file_path", filePath))
	span.SetAttributes(attribute.Int64("size", desc.Size))

	h.manifest = &manifest
	h.progress[desc.Digest] = &ProgressItem{
		Digest:     desc.Digest,
		Path:       filePath,
		Size:       desc.Size,
		StartedAt:  time.Now(),
		FinishedAt: nil,
		Span:       span,
	}
}

func (h *Hook) AfterPullLayer(desc ocispec.Descriptor, err error) {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	progress := h.progress[desc.Digest]
	if progress == nil {
		return
	}

	metrics.NodePullOpObserve("pull_layer", progress.Size, progress.StartedAt, err)

	var finishedAt *time.Time
	if err != nil {
		logger.WithContext(h.ctx).WithError(err).Errorf("failed to pull layer: %s%s (%s)", progress.Digest, progress.Path, h.getProgressDesc())
	} else {
		now := time.Now()
		finishedAt = &now
		h.pulled.Add(1)
		duration := time.Since(progress.StartedAt)
		logger.WithContext(h.ctx).Infof(
			"pulled layer: %s %s %s %s (%s) %s",
			desc.MediaType, progress.Digest, progress.Path, humanize.Bytes(uint64(progress.Size)), h.getProgressDesc(), duration,
		)
	}

	progress.FinishedAt = finishedAt
	progress.Error = ""
	if err != nil {
		progress.Error = err.Error()
	}

	if err != nil {
		progress.Span.SetStatus(otelCodes.Error, "failed to pull layer")
		progress.Span.RecordError(err)
	}
	progress.Span.End()
}

func (h *Hook) snapshot() Progress {
	items := make([]ProgressItem, 0, len(h.progress))
	for _, item := range h.progress {
		items = append(items, *item)
	}

	sort.Slice(items, func(i, j int) bool {
		if items[i].StartedAt.Equal(items[j].StartedAt) {
			return items[i].Digest < items[j].Digest
		}
		return items[i].StartedAt.Before(items[j].StartedAt)
	})

	return Progress{
		Total:      h.getTotal(),
		TotalBytes: h.getTotalBytes(),
		Items:      items,
	}
}

// modctl only tells us when a layer starts and ends, so for running layers we
// stat the file being written. Doing it here, on read, keeps the pull path
// free of extra disk I/O. Stat outside the lock so a slow disk can't block
// the pull hooks.
func (h *Hook) GetProgress() Progress {
	h.mutex.RLock()
	progress := h.snapshot()
	outputDir := h.outputDir
	h.mutex.RUnlock()

	for idx := range progress.Items {
		item := &progress.Items[idx]
		switch {
		case item.FinishedAt != nil:
			item.DownloadedBytes = item.Size
			progress.Finished++
		case item.Error == "" && outputDir != "":
			item.DownloadedBytes = min(bytesOnDisk(outputDir, item.Path), item.Size)
		}
		progress.DownloadedBytes += item.DownloadedBytes
	}

	return progress
}

// Raw layers land directly at their annotated path, tar layers get unpacked
// there, and the Dragonfly backend downloads tars to "<path>.tar" first.
// Errors just mean 0, it's an estimate anyway.
func bytesOnDisk(outputDir, relPath string) int64 {
	if relPath == "" {
		return 0
	}

	path := filepath.Join(outputDir, relPath)
	// Path comes from an annotation, don't trust it to stay inside outputDir.
	// "." would walk the whole model dir.
	rel, err := filepath.Rel(outputDir, path)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return 0
	}

	for _, candidate := range []string{path, path + ".tar"} {
		info, err := os.Lstat(candidate)
		if err != nil {
			continue
		}
		if info.Mode().IsRegular() {
			return info.Size()
		}
		if info.IsDir() {
			return dirSize(candidate)
		}
		return 0
	}

	return 0
}

func dirSize(dir string) int64 {
	var size int64
	_ = filepath.WalkDir(dir, func(_ string, entry fs.DirEntry, err error) error {
		if err != nil {
			// Files can disappear mid-extract.
			return nil
		}
		if !entry.Type().IsRegular() {
			return nil
		}
		if info, err := entry.Info(); err == nil {
			size += info.Size()
		}
		return nil
	})
	return size
}
