package status

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	modelspec "github.com/modelpack/model-spec/specs-go/v1"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
)

func layer(dgst, path string, size int64) ocispec.Descriptor {
	return ocispec.Descriptor{
		Digest:      digest.Digest(dgst),
		MediaType:   "application/vnd.cncf.model.weight.v1.raw",
		Size:        size,
		Annotations: map[string]string{"org.cncf.model.filepath": path},
	}
}

func writeBytes(t *testing.T, path string, n int) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0755))
	require.NoError(t, os.WriteFile(path, make([]byte, n), 0644))
}

func TestHook_GetProgress_SamplesInFlightBytes(t *testing.T) {
	outputDir := t.TempDir()
	h := NewHook(context.Background(), outputDir)

	big := layer("sha256:big", "weights/model.safetensors", 1000)
	small := layer("sha256:small", "config.json", 100)
	manifest := ocispec.Manifest{Layers: []ocispec.Descriptor{big, small, big}}

	h.BeforePullLayer(big, manifest)
	h.BeforePullLayer(small, manifest)

	p := h.GetProgress()
	require.Equal(t, int64(1100), p.TotalBytes, "a layer listed twice counts once")
	require.Equal(t, int64(0), p.DownloadedBytes, "nothing written yet")

	writeBytes(t, filepath.Join(outputDir, "weights/model.safetensors"), 400)
	p = h.GetProgress()
	require.Equal(t, int64(400), p.DownloadedBytes)
	require.Equal(t, 0, p.Finished)

	writeBytes(t, filepath.Join(outputDir, "config.json"), 100)
	h.AfterPullLayer(small, nil)
	p = h.GetProgress()
	require.Equal(t, int64(500), p.DownloadedBytes)
	require.Equal(t, 1, p.Finished)

	h.AfterPullLayer(big, nil)
	p = h.GetProgress()
	require.Equal(t, int64(1100), p.DownloadedBytes)
	require.Equal(t, 2, p.Finished)
	require.Equal(t, 2, p.Total)
}

func TestHook_GetProgress_IdenticalFiles(t *testing.T) {
	h := NewHook(context.Background(), "")
	a := layer("sha256:same", "a.txt", 5)
	b := layer("sha256:same", "b.txt", 5)
	manifest := ocispec.Manifest{Layers: []ocispec.Descriptor{a, b}}

	for _, desc := range manifest.Layers {
		h.BeforePullLayer(desc, manifest)
	}
	h.AfterPullLayer(a, nil)
	progress := h.GetProgress()
	require.Equal(t, "50% (5 B / 10 B, 1/2 layers)", progress.Summary())
	h.AfterPullLayer(b, nil)
	progress = h.GetProgress()
	require.Equal(t, "100% (10 B / 10 B, 2/2 layers)", progress.Summary())
}

func TestHook_TrackLayers(t *testing.T) {
	outputDir := t.TempDir()
	h := NewHook(context.Background(), outputDir)
	h.TrackLayers([]ocispec.Descriptor{layer("sha256:a", "a.txt", 10), layer("sha256:b", "b.txt", 10)})

	writeBytes(t, filepath.Join(outputDir, "a.txt"), 5)
	progress := h.GetProgress()
	require.Equal(t, "25% (5 B / 20 B, 0/2 layers)", progress.Summary())

	h.FinishTracked(errors.New("boom"))
	progress = h.GetProgress()
	require.Equal(t, 0, progress.Finished)
	require.Equal(t, "boom", progress.Items[0].Error)

	h.Reset()
	progress = h.GetProgress()
	require.Equal(t, "-", progress.Summary())
	require.Empty(t, progress.Items)

	h.TrackLayers([]ocispec.Descriptor{layer("sha256:a", "a.txt", 10)})
	h.FinishTracked(nil)
	progress = h.GetProgress()
	require.Equal(t, "100% (10 B / 10 B, 1/1 layers)", progress.Summary())
}

func TestHook_Activity(t *testing.T) {
	outputDir := t.TempDir()
	h := NewHook(context.Background(), outputDir)
	desc := layer("sha256:a", "", 1)
	h.BeforePullLayer(desc, ocispec.Manifest{Layers: []ocispec.Descriptor{desc}})

	// Neither a missing path nor the layer size hides that data arrives.
	writeBytes(t, filepath.Join(outputDir, "dir/unpacked"), 7)
	written, finished := h.Activity()
	require.Equal(t, int64(7), written)
	require.Equal(t, 0, finished)

	h.AfterPullLayer(desc, nil)
	_, finished = h.Activity()
	require.Equal(t, 1, finished)
}

func TestHook_GetProgress_ClampsToLayerSize(t *testing.T) {
	outputDir := t.TempDir()
	h := NewHook(context.Background(), outputDir)

	desc := layer("sha256:a", "a.bin", 10)
	h.BeforePullLayer(desc, ocispec.Manifest{Layers: []ocispec.Descriptor{desc}})
	writeBytes(t, filepath.Join(outputDir, "a.bin"), 50)

	require.Equal(t, int64(10), h.GetProgress().DownloadedBytes)
}

func TestHook_GetProgress_FailedLayerCountsZero(t *testing.T) {
	outputDir := t.TempDir()
	h := NewHook(context.Background(), outputDir)

	desc := layer("sha256:a", "a.bin", 10)
	h.BeforePullLayer(desc, ocispec.Manifest{Layers: []ocispec.Descriptor{desc}})
	writeBytes(t, filepath.Join(outputDir, "a.bin"), 5)
	h.AfterPullLayer(desc, errors.New("boom"))

	p := h.GetProgress()
	require.Equal(t, int64(0), p.DownloadedBytes)
	require.Equal(t, "boom", p.Items[0].Error)
}

func TestHook_GetProgress_NoOutputDir(t *testing.T) {
	h := NewHook(context.Background(), "")

	desc := layer("sha256:a", "a.bin", 10)
	h.BeforePullLayer(desc, ocispec.Manifest{Layers: []ocispec.Descriptor{desc}})

	require.Equal(t, int64(0), h.GetProgress().DownloadedBytes)
}

func TestHook_SetTotalBytes_OverridesManifest(t *testing.T) {
	h := NewHook(context.Background(), "")
	h.SetTotalBytes(42)

	desc := layer("sha256:a", "a.bin", 1000)
	h.BeforePullLayer(desc, ocispec.Manifest{Layers: []ocispec.Descriptor{desc}})

	require.Equal(t, int64(42), h.GetProgress().TotalBytes)
}

func TestBytesOnDisk(t *testing.T) {
	outputDir := t.TempDir()

	writeBytes(t, filepath.Join(outputDir, "file.bin"), 7)
	writeBytes(t, filepath.Join(outputDir, "dir/a"), 3)
	writeBytes(t, filepath.Join(outputDir, "dir/sub/b"), 4)
	writeBytes(t, filepath.Join(outputDir, "d7y.bin.tar"), 9)
	require.NoError(t, os.Symlink(filepath.Join(outputDir, "file.bin"), filepath.Join(outputDir, "link")))

	outside := filepath.Join(filepath.Dir(outputDir), "outside.bin")
	writeBytes(t, outside, 11)
	t.Cleanup(func() { _ = os.Remove(outside) })

	for name, tc := range map[string]struct {
		path string
		want int64
	}{
		"regular file":       {"/file.bin", 7},
		"directory":          {"/dir", 7},
		"dragonfly tar":      {"/d7y.bin", 9},
		"missing":            {"/missing", 0},
		"empty path":         {"", 0},
		"output dir itself":  {"/", 0},
		"path traversal":     {"/../outside.bin", 0},
		"symlink not follow": {"/link", 0},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.want, bytesOnDisk(outputDir, tc.path))
		})
	}
}

func TestProgress_JSONRoundTrip(t *testing.T) {
	h := NewHook(context.Background(), "")
	desc := layer("sha256:a", "a.bin", 10)
	h.BeforePullLayer(desc, ocispec.Manifest{Layers: []ocispec.Descriptor{desc}})
	h.AfterPullLayer(desc, errors.New("boom"))

	data, err := json.Marshal(Status{State: StatePullRunning, Progress: h.GetProgress()})
	require.NoError(t, err)

	// Used to fail as soon as a layer had an error.
	var got Status
	require.NoError(t, json.Unmarshal(data, &got))
	require.Equal(t, "boom", got.Progress.Items[0].Error)
	require.Equal(t, int64(10), got.Progress.TotalBytes)
}

func TestProgress_Summary(t *testing.T) {
	require.Equal(t, "-", (&Progress{}).Summary())
	require.Equal(t, "1/3 layers", (&Progress{Total: 3, Finished: 1}).Summary())
	require.Equal(t,
		"42% (420 MB / 1.0 GB, 2/5 layers)",
		(&Progress{Total: 5, Finished: 2, TotalBytes: 1_000_000_000, DownloadedBytes: 420_000_000}).Summary(),
	)
	require.Equal(t,
		"100% (10 B / 10 B, 1/1 layers)",
		(&Progress{Total: 1, Finished: 1, TotalBytes: 10, DownloadedBytes: 20}).Summary(),
	)
}

func TestHook_RetriedLayerReplacesItem(t *testing.T) {
	hook := NewHook(context.Background(), "")
	desc := func(path string) ocispec.Descriptor {
		return ocispec.Descriptor{Digest: "sha256:a", Size: 5, Annotations: map[string]string{modelspec.AnnotationFilepath: path}}
	}
	manifest := ocispec.Manifest{Layers: []ocispec.Descriptor{desc("b"), desc("a")}}
	for _, layer := range manifest.Layers {
		hook.BeforePullLayer(layer, manifest)
	}
	hook.BeforePullLayer(desc("b"), manifest)
	for _, item := range hook.progress {
		item.StartedAt = time.Unix(0, 0)
	}

	progress := hook.GetProgress()
	require.Len(t, progress.Items, 2)
	require.Equal(t, "/a", progress.Items[0].Path)
	require.Equal(t, "/b", progress.Items[1].Path)
}
