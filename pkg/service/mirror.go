package service

import (
	"context"
	"io/fs"
	"net/http"
	"sync"
	"syscall"
	"time"

	"github.com/distribution/reference"
	"github.com/modelpack/modctl/pkg/backend"
	"github.com/modelpack/model-csi-driver/pkg/config"
	"github.com/modelpack/model-csi-driver/pkg/config/auth"
	"github.com/modelpack/model-csi-driver/pkg/config/mirror"
	"github.com/modelpack/model-csi-driver/pkg/logger"
	"github.com/modelpack/model-csi-driver/pkg/status"
	"github.com/opencontainers/go-digest"
	"github.com/pkg/errors"
	"oras.land/oras-go/v2/errdef"
	remoteauth "oras.land/oras-go/v2/registry/remote/auth"
	"oras.land/oras-go/v2/registry/remote/errcode"
)

// mirrorProbeTimeout bounds the manifest lookup on a single endpoint. Without
// it an unreachable mirror would hang until the OS gives up on the TCP dial
// before the next endpoint is tried.
var mirrorProbeTimeout = 10 * time.Second

// mirrorPenaltyTTL is how long a mirror that failed is tried after upstream.
var mirrorPenaltyTTL = time.Minute

var (
	errDigestOnly     = errors.New("references with a digest but no tag are not supported, use name:tag@digest")
	errDigestMismatch = errors.New("tag does not point to the pinned digest")
)

// mirrorPenalties remembers mirrors that recently failed, so that every pull
// and every retry doesn't have to wait for the same broken mirror again.
type mirrorPenalties struct {
	mutex sync.Mutex
	until map[string]time.Time
}

// Shared by all pulls and artifact lookups on the node.
var penalizedMirrors = &mirrorPenalties{until: map[string]time.Time{}}

func (p *mirrorPenalties) add(mirrorHost string) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.until[mirrorHost] = time.Now().Add(mirrorPenaltyTTL)
}

func (p *mirrorPenalties) clear(mirrorHost string) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	delete(p.until, mirrorHost)
}

func (p *mirrorPenalties) has(mirrorHost string) bool {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return time.Now().Before(p.until[mirrorHost])
}

// isLocalError reports whether err comes from writing the model to disk,
// which no other registry and no retry can fix.
func isLocalError(err error) bool {
	var pathErr *fs.PathError
	return errors.As(err, &pathErr) || errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT)
}

// isPermanentError reports whether the same request to the same registry
// would fail again. It covers valid answers like "not found", which say
// nothing about the registry's health.
func isPermanentError(err error) bool {
	if isLocalError(err) ||
		errors.Is(err, status.ErrUnsafePath) ||
		errors.Is(err, errDigestMismatch) ||
		errors.Is(err, errdef.ErrNotFound) ||
		errors.Is(err, remoteauth.ErrBasicCredentialNotFound) {
		return true
	}
	var response *errcode.ErrorResponse
	if errors.As(err, &response) {
		return response.StatusCode < http.StatusInternalServerError &&
			response.StatusCode != http.StatusRequestTimeout &&
			response.StatusCode != http.StatusTooManyRequests
	}
	return false
}

// parsePin returns the tag of ref and the digest it is pinned to, if any.
// modctl pulls by tag, so a digest on its own can't be pulled.
func parsePin(ref string) (tag string, pin digest.Digest, err error) {
	named, err := reference.ParseNormalizedNamed(ref)
	if err != nil {
		return "", "", errors.Wrapf(err, "parse reference %s", ref)
	}
	if tagged, ok := named.(reference.Tagged); ok {
		tag = tagged.Tag()
	}
	if digested, ok := named.(reference.Digested); ok {
		pin = digested.Digest()
		if tag == "" {
			return "", "", errors.Wrap(errDigestOnly, ref)
		}
	}
	return tag, pin, nil
}

// endpointResolver hands out the endpoints that can serve a reference, best
// one first.
type endpointResolver struct {
	reference string
	upstream  *ModelArtifact
	// Endpoints that were not handed out yet.
	remaining []*ModelArtifact
	// Upstream didn't answer its probe, but is still worth a regular try when
	// the mirrors behind it fail as well.
	retryUpstream bool

	// Guards the fields below and remaining: layers that fail concurrently
	// all ask for a fallback.
	mutex sync.Mutex
	// Next endpoint, already probed by hasWorkingNext.
	ready *ModelArtifact
}

func newEndpointResolver(
	ctx context.Context, b backend.Backend, keyChain *auth.PassKeyChain, pullCfg *config.PullConfig, reference string,
) (*endpointResolver, error) {
	if _, _, err := parsePin(reference); err != nil {
		return nil, err
	}

	upstream := NewModelArtifact(b, reference, keyChain.ServerScheme == "http")
	resolver := &endpointResolver{reference: reference, upstream: upstream}
	if pullCfg == nil || (len(pullCfg.Mirrors) == 0 && pullCfg.RegistryConfigPath == "") {
		resolver.remaining = []*ModelArtifact{upstream}
		return resolver, nil
	}

	named, endpoints, err := mirror.Endpoints(reference, pullCfg.Mirrors, pullCfg.RegistryConfigPath)
	if err != nil {
		// A broken hosts.toml must not stop pulls that would work upstream.
		logger.WithContext(ctx).WithError(err).Warnf("failed to resolve mirrors for %s, using upstream registry", reference)
		resolver.remaining = []*ModelArtifact{upstream}
		return resolver, nil
	}

	var penalized []*ModelArtifact
	for _, endpoint := range endpoints {
		candidate := NewModelArtifact(b, endpoint.Rewrite(named), endpoint.PlainHTTP)
		// The penalty is for the server, not for one of its repositories.
		candidate.mirrorHost = mirror.Endpoint{Host: endpoint.Host, PlainHTTP: endpoint.PlainHTTP}.String()
		if penalizedMirrors.has(candidate.mirrorHost) {
			penalized = append(penalized, candidate)
			continue
		}
		resolver.remaining = append(resolver.remaining, candidate)
	}
	// Not dropped: on a node without internet access, a mirror that had a
	// short outage is still the only registry that works.
	resolver.remaining = append(resolver.remaining, upstream)
	resolver.remaining = append(resolver.remaining, penalized...)

	return resolver, nil
}

func (r *endpointResolver) hasNext() bool {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return r.ready != nil || len(r.remaining) > 0 || r.retryUpstream
}

// hasWorkingNext reports whether another endpoint has the manifest. A node may
// have no access to upstream, and giving up on a flaky mirror for it would
// break pulls that only needed another retry.
func (r *endpointResolver) hasWorkingNext(ctx context.Context) bool {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	if r.ready == nil {
		r.ready, _ = r.probeRemaining(ctx, false)
	}
	return r.ready != nil
}

// next returns the next endpoint that has the manifest. The last resort is
// returned without checking, so that its error is the one that gets reported.
// Must not be called when hasNext returns false.
func (r *endpointResolver) next(ctx context.Context) (*ModelArtifact, error) {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	if candidate := r.ready; candidate != nil {
		r.ready = nil
		return candidate, nil
	}
	candidate, err := r.probeRemaining(ctx, true)
	if candidate != nil {
		return candidate, nil
	}
	if ctx.Err() != nil {
		return nil, errors.Wrapf(ctx.Err(), "resolve mirror for %s", r.reference)
	}
	if r.retryUpstream {
		r.retryUpstream = false
		return r.upstream, nil
	}
	return nil, errors.Wrapf(err, "no endpoint left for %s", r.reference)
}

// probeRemaining takes endpoints from remaining until one has the manifest. It
// returns nil and the last error if none has. With trustUpstream, upstream is
// not probed if nothing comes after it. r.mutex must be held.
func (r *endpointResolver) probeRemaining(ctx context.Context, trustUpstream bool) (*ModelArtifact, error) {
	log := logger.WithContext(ctx)

	var lastErr error
	for len(r.remaining) > 0 {
		candidate := r.remaining[0]
		r.remaining = r.remaining[1:]

		if trustUpstream && candidate == r.upstream && len(r.remaining) == 0 {
			return candidate, nil
		}

		probeCtx, cancel := context.WithTimeout(ctx, mirrorProbeTimeout)
		err := candidate.probe(probeCtx)
		cancel()
		if err == nil {
			log.Infof("pulling %s as %s", r.reference, candidate.Reference)
			return candidate, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if candidate == r.upstream {
			r.retryUpstream = true
		} else if !isPermanentError(err) {
			penalizedMirrors.add(candidate.mirrorHost)
		}
		log.WithError(err).Warnf("%s cannot be pulled as %s, trying next endpoint", r.reference, candidate.Reference)
		lastErr = err
	}
	return nil, lastErr
}

// resolveModelArtifact returns a ModelArtifact for the first endpoint that can
// serve reference: a mirror of its registry, or the registry itself when there
// is no mirror or none of them can. The returned artifact's Reference is what
// must be pulled.
func resolveModelArtifact(
	ctx context.Context, b backend.Backend, keyChain *auth.PassKeyChain, pullCfg *config.PullConfig, reference string,
) (*ModelArtifact, error) {
	resolver, err := newEndpointResolver(ctx, b, keyChain, pullCfg, reference)
	if err != nil {
		return nil, err
	}
	return resolver.next(ctx)
}
