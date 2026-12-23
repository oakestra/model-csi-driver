package service

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelpack/model-csi-driver/pkg/config"
	"github.com/modelpack/model-csi-driver/pkg/status"
	modelspec "github.com/modelpack/model-spec/specs-go/v1"
	"github.com/opencontainers/go-digest"
	"github.com/opencontainers/image-spec/specs-go"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
)

// fakeRegistry serves a single model under every repository and tag.
type fakeRegistry struct {
	host     string
	manifest []byte
	blobs    map[digest.Digest][]byte

	mutex     sync.Mutex
	manifests int
	// Number of requests per file content.
	requests map[string]int
	// blob may answer a request for a file itself. n counts from 1.
	blob func(w http.ResponseWriter, content string, n int) bool
	// failManifest is the number of the manifest request to fail, 0 for none.
	failManifest int
}

type modelFile struct{ path, content string }

func newFakeRegistry(t *testing.T, files ...modelFile) *fakeRegistry {
	t.Helper()
	modelConfig := []byte("{}")
	r := &fakeRegistry{
		blobs:    map[digest.Digest][]byte{digest.FromBytes(modelConfig): modelConfig},
		requests: map[string]int{},
	}
	manifest := ocispec.Manifest{
		Versioned: specs.Versioned{SchemaVersion: 2},
		MediaType: ocispec.MediaTypeImageManifest,
		Config: ocispec.Descriptor{
			MediaType: modelspec.MediaTypeModelConfig,
			Digest:    digest.FromBytes(modelConfig),
			Size:      int64(len(modelConfig)),
		},
	}
	for _, file := range files {
		dgst := digest.FromString(file.content)
		r.blobs[dgst] = []byte(file.content)
		manifest.Layers = append(manifest.Layers, ocispec.Descriptor{
			MediaType:   modelspec.MediaTypeModelWeightRaw,
			Digest:      dgst,
			Size:        int64(len(file.content)),
			Annotations: map[string]string{modelspec.AnnotationFilepath: file.path},
		})
	}
	var err error
	r.manifest, err = json.Marshal(manifest)
	require.NoError(t, err)

	server := httptest.NewServer(r)
	t.Cleanup(server.Close)
	r.host = strings.TrimPrefix(server.URL, "http://")
	return r
}

func (r *fakeRegistry) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if strings.Contains(req.URL.Path, "/manifests/") {
		r.mutex.Lock()
		r.manifests++
		fail := r.manifests == r.failManifest
		r.mutex.Unlock()
		if fail {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", ocispec.MediaTypeImageManifest)
		w.Header().Set("Docker-Content-Digest", digest.FromBytes(r.manifest).String())
		_, _ = w.Write(r.manifest)
		return
	}

	content, ok := r.blobs[digest.Digest(filepath.Base(req.URL.Path))]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	r.mutex.Lock()
	r.requests[string(content)]++
	n := r.requests[string(content)]
	r.mutex.Unlock()
	if string(content) != "{}" && r.blob != nil && r.blob(w, string(content), n) {
		return
	}
	_, _ = w.Write(content)
}

func (r *fakeRegistry) manifestRequests() int {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return r.manifests
}

func (r *fakeRegistry) ref() string { return r.host + "/org/m:v1" }

func unavailable(w http.ResponseWriter, _ string, _ int) bool {
	w.WriteHeader(http.StatusServiceUnavailable)
	return true
}

// newRegistryPuller returns a puller for upstream, with an empty target dir.
func newRegistryPuller(t *testing.T, upstream *fakeRegistry, mirrors ...*fakeRegistry) (*puller, string) {
	t.Helper()
	dockerConfig := t.TempDir()
	content := fmt.Sprintf(`{"auths":{%q:{"serverscheme":"http"}}}`, upstream.host)
	require.NoError(t, os.WriteFile(filepath.Join(dockerConfig, "config.json"), []byte(content), 0600))
	t.Setenv("DOCKER_CONFIG", dockerConfig)

	oldPenalties, oldFailures, oldDelay := penalizedMirrors, mirrorLayerFailures, fetchRetryDelay
	penalizedMirrors = &mirrorPenalties{until: map[string]time.Time{}}
	mirrorLayerFailures = 1
	fetchRetryDelay = time.Millisecond
	t.Cleanup(func() {
		penalizedMirrors, mirrorLayerFailures, fetchRetryDelay = oldPenalties, oldFailures, oldDelay
	})

	cfg := &config.PullConfig{Concurrency: 2, Mirrors: map[string][]string{}}
	for _, m := range mirrors {
		cfg.Mirrors[upstream.host] = append(cfg.Mirrors[upstream.host], "http://"+m.host)
	}
	targetDir := filepath.Join(t.TempDir(), "volume", "model")
	return &puller{pullCfg: cfg, hook: status.NewHook(context.Background(), targetDir)}, targetDir
}

func requireFile(t *testing.T, path, content string) {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, content, string(data))
}

func requireProgress(t *testing.T, p *puller, want string) {
	t.Helper()
	progress := p.hook.GetProgress()
	require.Equal(t, want, progress.Summary())
}

// "full" and "partial" go through different modctl code. The pattern of the
// partial pull excludes nothing that the tests put into a model.
var pullModes = map[string][]string{"full": nil, "partial": {"*.excluded"}}

func TestPullerPull_RejectsPathOutsideModelDir(t *testing.T) {
	for mode, patterns := range pullModes {
		for _, path := range []string{"../../evil", "dir/../../../evil", "/../../evil", "."} {
			t.Run(mode+" "+path, func(t *testing.T) {
				registry := newFakeRegistry(t, modelFile{"ok.txt", "ok"}, modelFile{path, "evil"})
				p, targetDir := newRegistryPuller(t, registry)

				err := p.Pull(context.Background(), registry.ref(), targetDir, false, patterns)
				require.ErrorIs(t, err, status.ErrUnsafePath)
				require.NotErrorIs(t, err, context.Canceled, "would be reported as canceled by the user")

				root := filepath.Dir(filepath.Dir(targetDir))
				require.NoError(t, filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
					require.NoError(t, err)
					require.True(t, entry.IsDir(), "nothing must be written: %s", path)
					return nil
				}))
			})
		}
	}
}

func TestPullerPull_UnsafePathDoesNotFallBack(t *testing.T) {
	mirror := newFakeRegistry(t, modelFile{"../evil", "evil"})
	upstream := newFakeRegistry(t, modelFile{"ok.txt", "ok"})
	p, targetDir := newRegistryPuller(t, upstream, mirror)

	require.ErrorIs(t, p.Pull(context.Background(), upstream.ref(), targetDir, false, nil), status.ErrUnsafePath)
	require.Zero(t, upstream.manifestRequests())
}

func TestCheckLayerPath(t *testing.T) {
	for _, path := range []string{"", "a", "a/b.bin", "a/../b", "..a", "/a", "./a"} {
		require.NoError(t, checkLayerPath(path), path)
	}
	for _, path := range []string{"..", "../a", "a/../../b", "/..", ".", "/", "a/.."} {
		require.ErrorIs(t, checkLayerPath(path), status.ErrUnsafePath, path)
	}
}

func TestPullerPull_FallsBackWhenMirrorLacksLayers(t *testing.T) {
	for mode, patterns := range pullModes {
		t.Run(mode, func(t *testing.T) {
			files := []modelFile{{"a.txt", "aaaa"}, {"dir/b.txt", "bbbb"}}
			mirror, upstream := newFakeRegistry(t, files...), newFakeRegistry(t, files...)
			mirror.blob = unavailable
			p, targetDir := newRegistryPuller(t, upstream, mirror)

			require.NoError(t, p.Pull(context.Background(), upstream.ref(), targetDir, false, patterns))
			requireFile(t, filepath.Join(targetDir, "a.txt"), "aaaa")
			requireFile(t, filepath.Join(targetDir, "dir/b.txt"), "bbbb")
			requireProgress(t, p, "100% (8 B / 8 B, 2/2 layers)")

			// The next pull doesn't start with the broken mirror again.
			probes := mirror.manifestRequests()
			require.Positive(t, probes)
			p.hook.Reset()
			require.NoError(t, p.Pull(context.Background(), upstream.ref(), targetDir, false, patterns))
			require.Equal(t, probes, mirror.manifestRequests())
		})
	}
}

// Without internet access the mirror is the only registry, so it gets as many
// retries as upstream would.
func TestPullerPull_FlakyMirrorIsKeptWithoutUpstream(t *testing.T) {
	mirror := newFakeRegistry(t, modelFile{"a.txt", "aaaa"})
	mirror.blob = func(w http.ResponseWriter, content string, n int) bool {
		return n <= 3 && unavailable(w, content, n)
	}
	upstream := &fakeRegistry{host: "127.0.0.1:1"}
	p, targetDir := newRegistryPuller(t, upstream, mirror)

	require.NoError(t, p.Pull(context.Background(), upstream.ref(), targetDir, false, []string{"*.excluded"}))
	requireFile(t, filepath.Join(targetDir, "a.txt"), "aaaa")
}

func TestPullerPull_FallsBackWhenMirrorStalls(t *testing.T) {
	oldTimeout := detachedStallTimeout
	detachedStallTimeout = 200 * time.Millisecond
	t.Cleanup(func() { detachedStallTimeout = oldTimeout })

	for mode, patterns := range pullModes {
		t.Run(mode, func(t *testing.T) {
			mirror := newFakeRegistry(t, modelFile{"a.txt", "aaaa"})
			upstream := newFakeRegistry(t, modelFile{"a.txt", "aaaa"})
			release := make(chan struct{})
			t.Cleanup(func() { close(release) })
			mirror.blob = func(w http.ResponseWriter, _ string, _ int) bool {
				w.Header().Set("Content-Length", "4")
				w.(http.Flusher).Flush()
				<-release
				return true
			}
			p, targetDir := newRegistryPuller(t, upstream, mirror)

			require.NoError(t, p.Pull(context.Background(), upstream.ref(), targetDir, false, patterns))
			requireFile(t, filepath.Join(targetDir, "a.txt"), "aaaa")
			require.True(t, penalizedMirrors.has("http://"+mirror.host))
		})
	}
}

func TestPullerPull_ReportsAllEndpoints(t *testing.T) {
	mirror := newFakeRegistry(t, modelFile{"a.txt", "aaaa"})
	upstream := newFakeRegistry(t, modelFile{"a.txt", "aaaa"})
	mirror.blob = unavailable
	upstream.blob = func(w http.ResponseWriter, _ string, _ int) bool {
		w.WriteHeader(http.StatusForbidden)
		return true
	}
	p, targetDir := newRegistryPuller(t, upstream, mirror)

	err := p.Pull(context.Background(), upstream.ref(), targetDir, false, []string{"*.excluded"})
	require.ErrorContains(t, err, "503")
	require.ErrorContains(t, err, "403")
}

func TestPullerPull_PartialRetriesTransientErrors(t *testing.T) {
	registry := newFakeRegistry(t, modelFile{"a.txt", "aaaa"}, modelFile{"b.txt", "bbbb"}, modelFile{"c.excluded", "cc"})
	registry.blob = func(w http.ResponseWriter, content string, n int) bool {
		if content != "aaaa" {
			return false
		}
		switch n {
		case 1:
			return unavailable(w, content, n)
		case 2:
			// modctl leaves this on disk, marked as complete.
			_, _ = w.Write([]byte("XXXX"))
			return true
		}
		return false
	}
	p, targetDir := newRegistryPuller(t, registry)

	require.NoError(t, p.Pull(context.Background(), registry.ref(), targetDir, false, []string{"*.excluded"}))
	requireFile(t, filepath.Join(targetDir, "a.txt"), "aaaa")
	requireFile(t, filepath.Join(targetDir, "b.txt"), "bbbb")
	require.NoFileExists(t, filepath.Join(targetDir, "c.excluded"))
	requireProgress(t, p, "100% (8 B / 8 B, 2/2 layers)")
}

func TestPullerPull_PartialDoesNotRetryPermanentErrors(t *testing.T) {
	registry := newFakeRegistry(t, modelFile{"a.txt", "aaaa"})
	registry.blob = func(w http.ResponseWriter, _ string, _ int) bool {
		w.WriteHeader(http.StatusNotFound)
		return true
	}
	p, targetDir := newRegistryPuller(t, registry)

	require.Error(t, p.Pull(context.Background(), registry.ref(), targetDir, false, []string{"*.excluded"}))
	require.Equal(t, 1, registry.requests["aaaa"])
	require.NotEmpty(t, p.hook.GetProgress().Items[0].Error)
}

func TestPullerPull_PartialWithGlobCharactersInNames(t *testing.T) {
	registry := newFakeRegistry(t,
		modelFile{"model[1].bin", "one"}, modelFile{"a[.bin", "two"}, modelFile{"*.txt", "star"}, modelFile{"secret.txt", "secret"},
	)
	p, targetDir := newRegistryPuller(t, registry)

	require.NoError(t, p.Pull(context.Background(), registry.ref(), targetDir, false, []string{"secret.txt"}))
	requireFile(t, filepath.Join(targetDir, "model[1].bin"), "one")
	requireFile(t, filepath.Join(targetDir, "a[.bin"), "two")
	requireFile(t, filepath.Join(targetDir, "*.txt"), "star")
	require.NoFileExists(t, filepath.Join(targetDir, "secret.txt"))
}

func TestEscapePatterns(t *testing.T) {
	for _, path := range []string{"model[1].bin", "a[.bin", "a*", "a?", `a\b`, "plain/file.txt", "a]b"} {
		matched, err := filepath.Match(escapePatterns([]string{path})[0], path)
		require.NoError(t, err, path)
		require.True(t, matched, path)
	}
	require.Equal(t, []string{"a", "b"}, escapePatterns([]string{"a", "b", "a"}))
}

func TestPullerPull_Pinned(t *testing.T) {
	for mode, patterns := range pullModes {
		t.Run(mode, func(t *testing.T) {
			registry := newFakeRegistry(t, modelFile{"a.txt", "aaaa"})
			p, targetDir := newRegistryPuller(t, registry)
			pinned := registry.ref() + "@" + digest.FromBytes(registry.manifest).String()

			require.NoError(t, p.Pull(context.Background(), pinned, targetDir, false, patterns))
			requireFile(t, filepath.Join(targetDir, "a.txt"), "aaaa")
		})
	}

	t.Run("tag points elsewhere", func(t *testing.T) {
		registry := newFakeRegistry(t, modelFile{"a.txt", "aaaa"})
		p, targetDir := newRegistryPuller(t, registry)

		err := p.Pull(context.Background(), registry.ref()+"@"+digest.FromString("other").String(), targetDir, false, nil)
		require.ErrorIs(t, err, errDigestMismatch)
		require.NoDirExists(t, targetDir)
	})

	t.Run("mirror has another model under the tag", func(t *testing.T) {
		mirror := newFakeRegistry(t, modelFile{"a.txt", "outdated"})
		upstream := newFakeRegistry(t, modelFile{"a.txt", "aaaa"})
		p, targetDir := newRegistryPuller(t, upstream, mirror)
		pinned := upstream.ref() + "@" + digest.FromBytes(upstream.manifest).String()

		require.NoError(t, p.Pull(context.Background(), pinned, targetDir, false, nil))
		requireFile(t, filepath.Join(targetDir, "a.txt"), "aaaa")
	})

	t.Run("without tag", func(t *testing.T) {
		registry := newFakeRegistry(t)
		p, targetDir := newRegistryPuller(t, registry)

		err := p.Pull(context.Background(), registry.host+"/org/m@"+digest.FromString("x").String(), targetDir, false, nil)
		require.ErrorIs(t, err, errDigestOnly)
		require.Zero(t, registry.manifestRequests())
	})
}

func TestRecheckPin_RetriesTransientErrors(t *testing.T) {
	registry := newFakeRegistry(t, modelFile{"a.txt", "aaaa"})
	registry.failManifest = 1
	p, _ := newRegistryPuller(t, registry)
	artifact := NewModelArtifact(nil, registry.ref()+"@"+digest.FromBytes(registry.manifest).String(), true)

	require.NoError(t, p.recheckPin(context.Background(), artifact))
	require.Equal(t, 2, registry.manifestRequests())

	artifact.Reference = registry.ref() + "@" + digest.FromString("other").String()
	require.ErrorIs(t, p.recheckPin(context.Background(), artifact), errDigestMismatch)
	require.Equal(t, 3, registry.manifestRequests(), "a moved tag is not retried")
}

func TestPullGuard(t *testing.T) {
	a := ocispec.Descriptor{Digest: "sha256:a", Annotations: map[string]string{modelspec.AnnotationFilepath: "a"}}
	b := ocispec.Descriptor{Digest: "sha256:b", Annotations: map[string]string{modelspec.AnnotationFilepath: "b"}}
	oldFailures := mirrorLayerFailures
	t.Cleanup(func() { mirrorLayerFailures = oldFailures })
	newGuard := func() (*pullGuard, context.Context) {
		ctx, cancel := context.WithCancelCause(context.Background())
		t.Cleanup(func() { cancel(nil) })
		return &pullGuard{Hook: status.NewHook(ctx, ""), targetDir: t.TempDir(), cancel: cancel}, ctx
	}

	t.Run("tag moved after the digest was checked", func(t *testing.T) {
		guard, ctx := newGuard()
		guard.pinned = []ocispec.Descriptor{a}
		guard.BeforePullLayer(b, ocispec.Manifest{Layers: []ocispec.Descriptor{b}})
		require.ErrorIs(t, context.Cause(ctx), errDigestMismatch)
	})

	t.Run("same layer keeps failing", func(t *testing.T) {
		guard, ctx := newGuard()
		mirrorLayerFailures = 2
		guard.canFallBack = func() bool { return true }
		guard.AfterPullLayer(a, os.ErrDeadlineExceeded)
		guard.AfterPullLayer(b, os.ErrDeadlineExceeded)
		require.NoError(t, ctx.Err())
		guard.AfterPullLayer(a, os.ErrDeadlineExceeded)
		require.ErrorIs(t, context.Cause(ctx), os.ErrDeadlineExceeded)
	})

	t.Run("failed layer is not kept", func(t *testing.T) {
		guard, _ := newGuard()
		for _, name := range []string{"a", "b"} {
			require.NoError(t, os.WriteFile(filepath.Join(guard.targetDir, name), []byte("x"), 0644))
		}
		guard.AfterPullLayer(a, os.ErrInvalid)
		guard.AfterPullLayer(b, nil)
		require.NoFileExists(t, filepath.Join(guard.targetDir, "a"))
		require.FileExists(t, filepath.Join(guard.targetDir, "b"))
	})

	t.Run("nowhere to fall back to", func(t *testing.T) {
		guard, ctx := newGuard()
		for range 6 {
			guard.AfterPullLayer(a, os.ErrDeadlineExceeded)
		}
		require.NoError(t, ctx.Err())
	})
}

func TestPullerPull_CanceledWhileRetrying(t *testing.T) {
	registry := newFakeRegistry(t, modelFile{"a.txt", "aaaa"})
	p, targetDir := newRegistryPuller(t, registry)
	fetchRetryDelay = time.Minute
	ctx, cancel := context.WithCancel(context.Background())
	registry.blob = func(w http.ResponseWriter, content string, n int) bool {
		time.AfterFunc(20*time.Millisecond, cancel)
		return unavailable(w, content, n)
	}
	require.ErrorIs(t, p.Pull(ctx, registry.ref(), targetDir, false, []string{"*.excluded"}), context.Canceled)
}

func TestRecheckPin_Fails(t *testing.T) {
	registry := newFakeRegistry(t, modelFile{"a.txt", "aaaa"})
	p, _ := newRegistryPuller(t, registry)
	pin := "@" + digest.FromString("other").String()

	artifact := NewModelArtifact(nil, "127.0.0.1:1/org/m:v1"+pin, true)
	require.ErrorContains(t, p.recheckPin(context.Background(), artifact), "fetch manifest")

	fetchRetryDelay = time.Minute
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, p.recheckPin(ctx, artifact), context.DeadlineExceeded)

	registry.manifest = []byte("not json")
	artifact.Reference = registry.ref() + pin
	_, err := p.checkPin(context.Background(), artifact)
	require.ErrorContains(t, err, "decode manifest")

	artifact.Reference = "INVALID"
	_, err = p.checkPin(context.Background(), artifact)
	require.ErrorContains(t, err, "parse reference")
}

func TestPullerPull_DragonflyRejectsUnsafePath(t *testing.T) {
	for mode, patterns := range pullModes {
		t.Run(mode, func(t *testing.T) {
			registry := newFakeRegistry(t, modelFile{"../evil", "evil"})
			p, targetDir := newRegistryPuller(t, registry)
			p.pullCfg.DragonflyEndpoint = "unix:///nonexistent/dfdaemon.sock"

			err := p.Pull(context.Background(), registry.ref(), targetDir, false, patterns)
			require.ErrorIs(t, err, status.ErrUnsafePath)
		})
	}
}

func TestPullerPull_PartialWithFileListedTwice(t *testing.T) {
	registry := newFakeRegistry(t, modelFile{"a.txt", "aaaa"}, modelFile{"a.txt", "aaaa"})
	p, targetDir := newRegistryPuller(t, registry)

	require.NoError(t, p.Pull(context.Background(), registry.ref(), targetDir, false, []string{"*.excluded"}))
	requireFile(t, filepath.Join(targetDir, "a.txt"), "aaaa")
	requireProgress(t, p, "100% (4 B / 4 B, 1/1 layers)")
}
