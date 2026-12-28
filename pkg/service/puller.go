package service

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/distribution/reference"
	"github.com/modelpack/modctl/pkg/backend"
	"github.com/modelpack/modctl/pkg/backend/remote"
	modctlConfig "github.com/modelpack/modctl/pkg/config"
	"github.com/modelpack/model-csi-driver/pkg/config"
	"github.com/modelpack/model-csi-driver/pkg/config/auth"
	"github.com/modelpack/model-csi-driver/pkg/logger"
	"github.com/modelpack/model-csi-driver/pkg/status"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/pkg/errors"
)

type PullHook interface {
	BeforePullLayer(desc ocispec.Descriptor, manifest ocispec.Manifest)
	AfterPullLayer(desc ocispec.Descriptor, err error)
}

type Puller interface {
	Pull(ctx context.Context, reference, targetDir string, excludeModelWeights bool, excludeFilePatterns []string) error
}

var NewPuller = func(ctx context.Context, pullCfg *config.PullConfig, hook *status.Hook, diskQuotaChecker *DiskQuotaChecker) Puller {
	return &puller{
		pullCfg:          pullCfg,
		hook:             hook,
		diskQuotaChecker: diskQuotaChecker,
	}
}

type puller struct {
	pullCfg          *config.PullConfig
	hook             *status.Hook
	diskQuotaChecker *DiskQuotaChecker
}

// Pull downloads reference into targetDir from the first endpoint that can
// serve it.
//
// An endpoint is used for the whole model rather than per layer: modctl pulls
// layers concurrently, and switching endpoints halfway through would leave a
// mix of partially extracted files. So every endpoint starts from scratch.
func (p *puller) Pull(ctx context.Context, reference, targetDir string, excludeModelWeights bool, excludeFilePatterns []string) error {
	keyChain, err := auth.GetKeyChainByRef(reference)
	if err != nil {
		return errors.Wrapf(err, "get auth for model: %s", reference)
	}

	b, err := backend.New("")
	if err != nil {
		return errors.Wrap(err, "create modctl backend")
	}

	resolver, err := newEndpointResolver(ctx, b, keyChain, p.pullCfg, reference)
	if err != nil {
		return err
	}

	var failures []string
	for {
		modelArtifact, err := resolver.next(ctx)
		if err == nil {
			// Upstream comes last, so it gets all its retries.
			var canFallBack func() bool
			if modelArtifact.mirrorHost != "" {
				canFallBack = func() bool { return resolver.hasWorkingNext(ctx) }
			}
			err = p.pullFrom(ctx, b, modelArtifact, canFallBack, targetDir, excludeModelWeights, excludeFilePatterns)
			if err == nil {
				if modelArtifact.mirrorHost != "" {
					penalizedMirrors.clear(modelArtifact.mirrorHost)
				}
				return nil
			}
			if ctx.Err() == nil && modelArtifact.mirrorHost != "" && !isPermanentError(err) {
				penalizedMirrors.add(modelArtifact.mirrorHost)
			}
		}

		// An unsafe path is a problem of the model, don't try it elsewhere.
		if ctx.Err() != nil || isLocalError(err) || errors.Is(err, status.ErrUnsafePath) {
			return err
		}
		if !resolver.hasNext() {
			if len(failures) > 0 {
				return errors.Wrapf(err, "all endpoints failed, before: [%s], last", strings.Join(failures, "; "))
			}
			return err
		}

		logger.WithContext(ctx).WithError(err).Warnf("failed to pull %s, trying next endpoint", modelArtifact.Reference)
		failures = append(failures, err.Error())
		if err := os.RemoveAll(targetDir); err != nil {
			return errors.Wrapf(err, "cleanup model dir: %s", targetDir)
		}
		p.hook.Reset()
	}
}

// pullFrom pulls modelArtifact from the endpoint its Reference points to. If
// canFallBack is set and returns true it gives up early, because modctl would
// otherwise retry a broken mirror for longer than kubelet waits for a mount.
func (p *puller) pullFrom(
	ctx context.Context, b backend.Backend, modelArtifact *ModelArtifact, canFallBack func() bool,
	targetDir string, excludeModelWeights bool, excludeFilePatterns []string,
) error {
	reference := modelArtifact.Reference
	useDragonfly := p.pullCfg.DragonflyEndpoint != ""

	if p.diskQuotaChecker != nil {
		if err := p.diskQuotaChecker.Check(ctx, modelArtifact, excludeModelWeights, excludeFilePatterns); err != nil {
			return errors.Wrap(err, "check disk quota")
		}
	}

	pinned, err := p.checkPin(ctx, modelArtifact)
	if err != nil {
		return err
	}

	if err := os.MkdirAll(targetDir, 0755); err != nil {
		return errors.Wrapf(err, "create model dir: %s", targetDir)
	}

	// modctl's hooks can't return an error, so the guard stops a pull by
	// canceling its context.
	pullCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	guard := &pullGuard{Hook: p.hook, targetDir: targetDir, cancel: cancel, pinned: pinned}
	if canFallBack != nil {
		// Once the pull is canceled every running layer fails, that is no
		// reason to look for another endpoint.
		guard.canFallBack = func() bool { return pullCtx.Err() == nil && canFallBack() }

		// A mirror that goes silent never fails a layer. The limit is shorter
		// than the one of the whole pull, which would end the pull instead of
		// moving on.
		stopWatch := watchStall(pullCtx, p.hook, stallTimeout(p.pullCfg, true)/2, func(err error) {
			if canFallBack() {
				cancel(err)
			}
		})
		defer stopWatch()
	}
	// The cause says what went wrong, modctl only reports the cancellation.
	pullError := func(err error) error {
		if cause := context.Cause(pullCtx); cause != nil && ctx.Err() == nil {
			return cause
		}
		return err
	}

	if !excludeModelWeights && len(excludeFilePatterns) == 0 {
		if useDragonfly {
			// The guard is too late to keep modctl from creating the parent
			// dir of a file here.
			if err := checkArtifactPaths(ctx, modelArtifact); err != nil {
				return err
			}
		}

		pullConfig := modctlConfig.NewPull()
		pullConfig.Concurrency = int(p.pullCfg.Concurrency)
		pullConfig.PlainHTTP = modelArtifact.plainHTTP
		pullConfig.Proxy = p.pullCfg.ProxyURL
		pullConfig.DragonflyEndpoint = p.pullCfg.DragonflyEndpoint
		pullConfig.Insecure = true
		pullConfig.ExtractDir = targetDir
		pullConfig.ExtractFromRemote = true
		pullConfig.Hooks = guard
		pullConfig.ProgressWriter = io.Discard
		pullConfig.DisableProgress = true

		if err := pullError(b.Pull(pullCtx, reference, pullConfig)); err != nil {
			logger.WithContext(ctx).WithError(err).Errorf("failed to pull model image: %s", reference)
			return errors.Wrap(err, "pull model image")
		}

		return nil
	}

	patterns, total, err := modelArtifact.GetPatterns(ctx, excludeModelWeights, excludeFilePatterns)
	if err != nil {
		return errors.Wrap(err, "get model file patterns without weights")
	}

	if len(patterns) == 0 {
		logger.WithContext(ctx).Infof("no files to fetch from model: %s", reference)
		return nil
	}

	// Without Dragonfly, a fetch doesn't call the hooks at all.
	if err := checkArtifactPaths(ctx, modelArtifact); err != nil {
		return err
	}

	logger.WithContext(ctx).Infof(
		"fetching partial files from model: %s, files: %s (%d/%d)",
		reference, strings.Join(patterns, ", "), len(patterns), total,
	)

	layers, err := modelArtifact.selectedLayers(ctx, excludeModelWeights, excludeFilePatterns)
	if err != nil {
		return errors.Wrap(err, "get layers to fetch")
	}
	// The manifest still lists the excluded layers, so the totals would be too high.
	totalBytes := int64(0)
	for _, layer := range layers {
		totalBytes += layer.Size
	}
	p.hook.SetTotal(len(layers))
	p.hook.SetTotalBytes(totalBytes)

	fetchConfig := modctlConfig.NewFetch()
	fetchConfig.Concurrency = int(p.pullCfg.Concurrency)
	fetchConfig.PlainHTTP = modelArtifact.plainHTTP
	fetchConfig.Proxy = p.pullCfg.ProxyURL
	fetchConfig.DragonflyEndpoint = p.pullCfg.DragonflyEndpoint
	fetchConfig.Insecure = true
	fetchConfig.Output = targetDir
	fetchConfig.Hooks = guard
	fetchConfig.ProgressWriter = io.Discard
	fetchConfig.DisableProgress = true
	fetchConfig.Patterns = escapePatterns(patterns)

	if useDragonfly {
		// Has retries and hooks of its own.
		err = pullError(b.Fetch(pullCtx, reference, fetchConfig))
	} else {
		p.hook.TrackLayers(layers)
		err = pullError(fetchWithRetry(pullCtx, b, reference, fetchConfig, canFallBack))
		if err == nil {
			// The fetch resolved the tag again and there is no hook to see
			// what it got.
			err = p.recheckPin(ctx, modelArtifact)
		}
		p.hook.FinishTracked(err)
	}
	if err != nil {
		logger.WithContext(ctx).WithError(err).Errorf("failed to fetch model: %s", reference)
		return errors.Wrap(err, "fetch model")
	}

	return nil
}

// Tests shorten these.
var (
	// mirrorLayerFailures is how often a layer may fail on a mirror before the
	// next endpoint is tried.
	mirrorLayerFailures = 2
	// fetchRetryDelay is the delay before the first retry, it doubles each time.
	fetchRetryDelay = 2 * time.Second
)

const fetchAttempts = 5

// fetchWithRetry repeats a fetch after transient errors. modctl does that by
// itself for full pulls and with Dragonfly, but not for a plain fetch.
// Like pullFrom, it gives up early if canFallBack is set and returns true.
func fetchWithRetry(ctx context.Context, b backend.Backend, reference string, fetchConfig *modctlConfig.Fetch, canFallBack func() bool) error {
	delay := fetchRetryDelay
	for attempt := 1; ; attempt++ {
		err := b.Fetch(ctx, reference, fetchConfig)
		if err == nil || attempt >= fetchAttempts || ctx.Err() != nil || isPermanentError(err) {
			return err
		}
		if canFallBack != nil && attempt >= mirrorLayerFailures && canFallBack() {
			return err
		}

		logger.WithContext(ctx).WithError(err).Warnf("failed to fetch model: %s, retry %d/%d after %s", reference, attempt, fetchAttempts-1, delay)
		select {
		case <-ctx.Done():
			return errors.Wrapf(ctx.Err(), "retry after: %v", err)
		case <-time.After(delay):
		}
		delay *= 2

		// Files can be marked as complete although their digest is wrong, see
		// AfterPullLayer. The error names only one of the failed layers, so
		// none of the files can be kept.
		if err := os.RemoveAll(fetchConfig.Output); err != nil {
			return errors.Wrapf(err, "cleanup model dir: %s", fetchConfig.Output)
		}
		if err := os.MkdirAll(fetchConfig.Output, 0755); err != nil {
			return errors.Wrapf(err, "create model dir: %s", fetchConfig.Output)
		}
	}
}

var patternEscaper = strings.NewReplacer(`\`, `\\`, `*`, `\*`, `?`, `\?`, `[`, `\[`)

// escapePatterns turns file paths into patterns that match only themselves:
// modctl compares them with filepath.Match. Each path is returned once,
// because modctl downloads a file again for every pattern it matches.
func escapePatterns(paths []string) []string {
	seen := make(map[string]bool, len(paths))
	patterns := make([]string, 0, len(paths))
	for _, path := range paths {
		if !seen[path] {
			seen[path] = true
			patterns = append(patterns, patternEscaper.Replace(path))
		}
	}
	return patterns
}

// checkLayerPath makes sure that a layer is written inside the model dir.
// modctl joins the path from the manifest without checking it, and the driver
// is privileged, so "../" could overwrite anything on the node.
func checkLayerPath(path string) error {
	// Tar layers don't need a path, their entries are checked by modctl.
	if path == "" {
		return nil
	}
	// A leading slash is harmless, the path is appended to the model dir.
	relPath := strings.TrimLeft(path, "/")
	// "." is inside, but Dragonfly downloads tars to "<path>.tar", which would
	// then be next to the model dir.
	if !filepath.IsLocal(relPath) || filepath.Clean(relPath) == "." {
		return errors.Wrapf(status.ErrUnsafePath, "layer file path %q", path)
	}
	return nil
}

func checkArtifactPaths(ctx context.Context, modelArtifact *ModelArtifact) error {
	artifact, err := modelArtifact.Artifact(ctx)
	if err != nil {
		return err
	}
	for _, layer := range artifact.Layers {
		if err := checkLayerPath(layer.Filepath); err != nil {
			return err
		}
	}
	return nil
}

// checkPin verifies that the tag which modctl is going to pull points to the
// digest in the reference, and returns the layers of that manifest. It returns
// nil for a reference without digest.
func (p *puller) checkPin(ctx context.Context, modelArtifact *ModelArtifact) ([]ocispec.Descriptor, error) {
	tag, pin, err := parsePin(modelArtifact.Reference)
	if err != nil || pin == "" {
		return nil, err
	}

	named, err := reference.ParseNormalizedNamed(modelArtifact.Reference)
	if err != nil {
		return nil, errors.Wrapf(err, "parse reference %s", modelArtifact.Reference)
	}
	repo, err := remote.New(
		reference.TrimNamed(named).String(),
		remote.WithPlainHTTP(modelArtifact.plainHTTP),
		remote.WithInsecure(true),
		remote.WithProxy(p.pullCfg.ProxyURL),
	)
	if err != nil {
		return nil, errors.Wrapf(err, "create client for %s", modelArtifact.Reference)
	}
	_, reader, err := repo.Manifests().FetchReference(ctx, tag)
	if err != nil {
		return nil, errors.Wrapf(err, "fetch manifest of %s", modelArtifact.Reference)
	}
	defer func() { _ = reader.Close() }()

	verifier := pin.Verifier()
	body := io.TeeReader(reader, verifier)
	var manifest ocispec.Manifest
	if err := json.NewDecoder(body).Decode(&manifest); err != nil {
		return nil, errors.Wrapf(err, "decode manifest of %s", modelArtifact.Reference)
	}
	// The digest covers everything, also what follows the JSON document.
	if _, err := io.Copy(io.Discard, body); err != nil {
		return nil, errors.Wrapf(err, "read manifest of %s", modelArtifact.Reference)
	}
	if !verifier.Verified() {
		return nil, errors.Wrap(errDigestMismatch, modelArtifact.Reference)
	}

	return append([]ocispec.Descriptor{}, manifest.Layers...), nil
}

// recheckPin repeats checkPin after a download. The files are complete by then,
// so a short outage must not throw them away.
func (p *puller) recheckPin(ctx context.Context, modelArtifact *ModelArtifact) error {
	delay := fetchRetryDelay
	for attempt := 1; ; attempt++ {
		_, err := p.checkPin(ctx, modelArtifact)
		if err == nil || attempt >= fetchAttempts || ctx.Err() != nil || isPermanentError(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return errors.Wrapf(ctx.Err(), "retry after: %v", err)
		case <-time.After(delay):
		}
		delay *= 2
	}
}

// pullGuard checks what modctl is about to pull. modctl calls BeforePullLayer
// for each layer before writing anything, with the manifest it really uses.
type pullGuard struct {
	*status.Hook
	targetDir string
	cancel    context.CancelCauseFunc
	// Layers of the pinned manifest, nil if the reference has no digest.
	pinned []ocispec.Descriptor
	// Asked once a layer failed mirrorLayerFailures times, cancels the pull if
	// it returns true. nil leaves the retries to modctl.
	canFallBack func() bool

	checkManifest sync.Once
	mutex         sync.Mutex
	failures      map[string]int
}

func (g *pullGuard) BeforePullLayer(desc ocispec.Descriptor, manifest ocispec.Manifest) {
	// Other layers wait here until the check is done, so none of them starts
	// before a bad manifest canceled the pull.
	g.checkManifest.Do(func() {
		if err := g.check(manifest); err != nil {
			g.cancel(err)
		}
	})
	g.Hook.BeforePullLayer(desc, manifest)
}

func (g *pullGuard) check(manifest ocispec.Manifest) error {
	for _, layer := range manifest.Layers {
		if err := checkLayerPath(status.LayerFilepath(layer)); err != nil {
			return err
		}
	}
	sameLayer := func(a, b ocispec.Descriptor) bool {
		return a.Digest == b.Digest && status.LayerFilepath(a) == status.LayerFilepath(b)
	}
	if g.pinned != nil && !slices.EqualFunc(g.pinned, manifest.Layers, sameLayer) {
		return errors.Wrap(errDigestMismatch, "tag was moved during the pull")
	}
	return nil
}

func (g *pullGuard) AfterPullLayer(desc ocispec.Descriptor, err error) {
	g.Hook.AfterPullLayer(desc, err)
	if err == nil {
		return
	}

	// modctl marks a file as complete before it checks the digest, and its
	// retry would then accept the corrupted file.
	if path := status.LayerFilepath(desc); path != "" && checkLayerPath(path) == nil {
		_ = os.Remove(filepath.Join(g.targetDir, path))
	}

	if g.canFallBack == nil {
		return
	}

	g.mutex.Lock()
	if g.failures == nil {
		g.failures = map[string]int{}
	}
	key := desc.Digest.String() + " " + status.LayerFilepath(desc)
	g.failures[key]++
	failures := g.failures[key]
	g.mutex.Unlock()

	if failures >= mirrorLayerFailures && g.canFallBack() {
		g.cancel(errors.Wrapf(err, "layer failed %d times: %s", failures, desc.Digest))
	}
}
