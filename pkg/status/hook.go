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
	progress, _ := hm.LookupProgress(key)
	return progress
}

// LookupProgress is GetProgress, but also reports whether a hook exists, so
// callers can tell "no progress yet" from "not pulled by this process".
func (hm *HookManager) LookupProgress(key string) (Progress, bool) {
	hm.mutex.RLock()
	hook, exists := hm.hooks[key]
	hm.mutex.RUnlock()

	// Sampling reads the disk. Under the lock, one slow volume would hold up
	// pulls and status reads of all others.
	if !exists {
		return Progress{}, false
	}
	return hook.GetProgress(), true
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

// Files with the same content share a digest but are downloaded and written
// separately, so the digest alone doesn't identify a layer.
type layerKey struct {
	digest digest.Digest
	path   string
}

func keyOf(desc ocispec.Descriptor) layerKey {
	return layerKey{digest: desc.Digest, path: LayerFilepath(desc)}
}

// LayerFilepath returns the annotated path of a layer inside the model, or ""
// if it has none. The path is chosen by whoever pushed the model.
func LayerFilepath(desc ocispec.Descriptor) string {
	if path := desc.Annotations[modelspec.AnnotationFilepath]; path != "" {
		return path
	}
	// Support old annotation for backward compatibility
	return desc.Annotations[oldModelspec.AnnotationFilepath]
}

type Hook struct {
	ctx        context.Context
	mutex      sync.RWMutex
	manifest   *ocispec.Manifest
	outputDir  string
	total      int
	totalBytes int64
	progress   map[layerKey]*ProgressItem
}

// outputDir is where layers get extracted. Leave it empty to skip sampling
// in-flight bytes.
func NewHook(ctx context.Context, outputDir string) *Hook {
	return &Hook{
		ctx:       ctx,
		outputDir: outputDir,
		progress:  make(map[layerKey]*ProgressItem),
	}
}

func (h *Hook) getProgressDesc() string {
	finished := h.countFinished()
	if h.manifest == nil {
		return fmt.Sprintf("%d/unknown", finished)
	}

	total := h.getTotal()

	return fmt.Sprintf("%d/%d", finished, total)
}

func (h *Hook) countFinished() int {
	finished := 0
	for _, item := range h.progress {
		if item.FinishedAt != nil {
			finished++
		}
	}
	return finished
}

func (h *Hook) getTotal() int {
	// Prefer using the total set externally (SetTotal) first.
	if h.total > 0 {
		return h.total
	}

	total, _ := h.manifestTotals()
	return total
}

func (h *Hook) getTotalBytes() int64 {
	if h.totalBytes > 0 {
		return h.totalBytes
	}

	_, totalBytes := h.manifestTotals()
	return totalBytes
}

// manifestTotals counts a layer listed twice once, like the items do.
// Otherwise progress could never reach the total.
func (h *Hook) manifestTotals() (int, int64) {
	if h.manifest == nil {
		return 0, 0
	}

	seen := make(map[layerKey]bool, len(h.manifest.Layers))
	var totalBytes int64
	for _, layer := range h.manifest.Layers {
		key := keyOf(layer)
		if seen[key] {
			continue
		}
		seen[key] = true
		totalBytes += layer.Size
	}

	return len(seen), totalBytes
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

// Reset drops everything recorded so far, for a new attempt from scratch.
func (h *Hook) Reset() {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	for _, item := range h.progress {
		endUnfinishedSpan(item)
	}
	h.progress = make(map[layerKey]*ProgressItem)
	h.manifest = nil
	h.total = 0
	h.totalBytes = 0
}

// TrackLayers registers the layers of a pull that doesn't call the layer
// hooks: modctl's partial fetch only does that with Dragonfly. The items have
// no span and no pull_layer metric, because the time spent on a single layer
// isn't known.
func (h *Hook) TrackLayers(layers []ocispec.Descriptor) {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	now := time.Now()
	h.manifest = &ocispec.Manifest{Layers: layers}
	for _, layer := range layers {
		h.progress[keyOf(layer)] = &ProgressItem{
			Digest:    layer.Digest,
			Path:      itemPath(layer),
			Size:      layer.Size,
			StartedAt: now,
		}
	}
}

// FinishTracked marks all layers from TrackLayers as finished, or as failed
// if err is set.
func (h *Hook) FinishTracked(err error) {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	now := time.Now()
	for _, item := range h.progress {
		if err != nil {
			item.Error = err.Error()
			continue
		}
		item.FinishedAt = &now
	}
}

// Activity returns values that change whenever the pull makes progress. Unlike
// GetProgress it covers layers without a file path and isn't capped at the
// layer size.
func (h *Hook) Activity() (writtenBytes int64, finishedLayers int) {
	h.mutex.RLock()
	finishedLayers = h.countFinished()
	h.mutex.RUnlock()

	return h.WrittenBytes(), finishedLayers
}

// WrittenBytes returns the size of all files in the output dir.
func (h *Hook) WrittenBytes() int64 {
	if h.outputDir == "" {
		return 0
	}
	return dirSize(h.outputDir)
}

func itemPath(desc ocispec.Descriptor) string {
	if path := LayerFilepath(desc); path != "" {
		return "/" + path
	}
	return ""
}

func endUnfinishedSpan(item *ProgressItem) {
	if item.Span != nil && item.FinishedAt == nil && item.Error == "" {
		item.Span.End()
	}
}

func (h *Hook) BeforePullLayer(desc ocispec.Descriptor, manifest ocispec.Manifest) {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	filePath := itemPath(desc)

	_, span := tracing.Tracer.Start(h.ctx, "PullLayer")
	span.SetAttributes(attribute.String("digest", desc.Digest.String()))
	span.SetAttributes(attribute.String("media_type", desc.MediaType))
	span.SetAttributes(attribute.String("file_path", filePath))
	span.SetAttributes(attribute.Int64("size", desc.Size))

	h.manifest = &manifest
	key := keyOf(desc)
	if previous := h.progress[key]; previous != nil {
		endUnfinishedSpan(previous)
	}
	h.progress[key] = &ProgressItem{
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

	progress := h.progress[keyOf(desc)]
	if progress == nil {
		return
	}

	metrics.NodePullOpObserve("pull_layer", progress.Size, progress.StartedAt, err)

	progress.FinishedAt = nil
	progress.Error = ""
	if err != nil {
		progress.Error = err.Error()
		logger.WithContext(h.ctx).WithError(err).Errorf("failed to pull layer: %s%s (%s)", progress.Digest, progress.Path, h.getProgressDesc())
	} else {
		now := time.Now()
		progress.FinishedAt = &now
		duration := time.Since(progress.StartedAt)
		logger.WithContext(h.ctx).Infof(
			"pulled layer: %s %s %s %s (%s) %s",
			desc.MediaType, progress.Digest, progress.Path, humanize.Bytes(uint64(progress.Size)), h.getProgressDesc(), duration,
		)
	}

	if progress.Span == nil {
		return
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
			if items[i].Digest == items[j].Digest {
				return items[i].Path < items[j].Path
			}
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
