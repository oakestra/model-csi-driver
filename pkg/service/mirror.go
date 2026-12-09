package service

import (
	"context"
	"time"

	"github.com/modelpack/modctl/pkg/backend"
	"github.com/modelpack/model-csi-driver/pkg/config"
	"github.com/modelpack/model-csi-driver/pkg/config/auth"
	"github.com/modelpack/model-csi-driver/pkg/config/mirror"
	"github.com/modelpack/model-csi-driver/pkg/logger"
	"github.com/pkg/errors"
)

// mirrorProbeTimeout bounds the manifest lookup on a single mirror. Without
// it an unreachable mirror would hang until the OS gives up on the TCP dial
// before the next endpoint is tried.
const mirrorProbeTimeout = 30 * time.Second

// resolveModelArtifact returns a ModelArtifact for the first mirror of
// reference's registry that can serve it, or for reference itself when there
// is no mirror or none of them can. The returned artifact's Reference is what
// must be pulled.
//
// A mirror is chosen once, up front, rather than per request: modctl pulls
// layers concurrently into the target directory, and switching endpoints
// halfway through would leave a mix of partially extracted files.
func resolveModelArtifact(
	ctx context.Context, b backend.Backend, keyChain *auth.PassKeyChain, pullCfg *config.PullConfig, reference string,
) (*ModelArtifact, error) {
	upstream := NewModelArtifact(b, reference, keyChain.ServerScheme == "http")
	if pullCfg == nil || (len(pullCfg.Mirrors) == 0 && pullCfg.RegistryConfigPath == "") {
		return upstream, nil
	}

	log := logger.WithContext(ctx)

	named, endpoints, err := mirror.Endpoints(reference, pullCfg.Mirrors, pullCfg.RegistryConfigPath)
	if err != nil {
		// A broken hosts.toml must not stop pulls that would work upstream.
		log.WithError(err).Warnf("failed to resolve mirrors for %s, using upstream registry", reference)
		return upstream, nil
	}

	for _, endpoint := range endpoints {
		ref := endpoint.Rewrite(named)
		candidate := NewModelArtifact(b, ref, endpoint.PlainHTTP)

		probeCtx, cancel := context.WithTimeout(ctx, mirrorProbeTimeout)
		err := candidate.probe(probeCtx)
		cancel()
		if err == nil {
			log.Infof("pulling %s from mirror %s as %s", reference, endpoint, ref)
			return candidate, nil
		}
		if ctx.Err() != nil {
			return nil, errors.Wrapf(ctx.Err(), "resolve mirror for %s", reference)
		}
		log.WithError(err).Warnf("mirror %s cannot serve %s, trying next endpoint", endpoint, reference)
	}

	if len(endpoints) > 0 {
		log.Warnf("no mirror can serve %s, falling back to upstream registry", reference)
	}

	return upstream, nil
}
