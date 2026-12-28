package mirror

import (
	"fmt"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/BurntSushi/toml"
	"github.com/distribution/reference"
	"github.com/modelpack/model-csi-driver/pkg/logger"
	"github.com/pkg/errors"
)

const (
	dockerHubDomain = "docker.io"
	// Directory containerd consults when a registry has no directory of its own.
	defaultHostsDir = "_default"
	hostsFileName   = "hosts.toml"
)

// Endpoint is a registry that can serve a reference in place of its own
// registry. Because the pull goes through modctl, which only accepts a plain
// reference, a mirror is expressed as host plus an optional repository prefix
// (e.g. a Harbor proxy cache project) instead of an arbitrary API root.
type Endpoint struct {
	Host      string
	Prefix    string
	PlainHTTP bool
}

// Rewrite returns the reference as it is addressed on this endpoint.
func (e Endpoint) Rewrite(named reference.Named) string {
	// named.String() is the fully qualified reference; drop its domain and
	// keep path, tag and digest untouched.
	rest := strings.TrimPrefix(named.String(), reference.Domain(named)+"/")
	if e.Prefix != "" {
		rest = e.Prefix + "/" + rest
	}
	return e.Host + "/" + rest
}

func (e Endpoint) String() string {
	scheme := "https"
	if e.PlainHTTP {
		scheme = "http"
	}
	if e.Prefix == "" {
		return fmt.Sprintf("%s://%s", scheme, e.Host)
	}
	return fmt.Sprintf("%s://%s/%s", scheme, e.Host, e.Prefix)
}

// ParseEndpoint parses a mirror from the driver config, e.g.
// "https://harbor.example.com/dockerhub-proxy". The scheme defaults to https,
// and the URL path is a repository prefix, not an API root.
func ParseEndpoint(raw string) (Endpoint, error) {
	if !strings.Contains(raw, "://") {
		raw = "https://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return Endpoint{}, errors.Wrapf(err, "parse mirror endpoint %q", raw)
	}
	return endpointFromURL(u, strings.Trim(u.Path, "/"))
}

func endpointFromURL(u *url.URL, prefix string) (Endpoint, error) {
	if u.Scheme != "http" && u.Scheme != "https" {
		return Endpoint{}, errors.Errorf("mirror endpoint %q: unsupported scheme %q", u.String(), u.Scheme)
	}
	if u.Host == "" {
		return Endpoint{}, errors.Errorf("mirror endpoint %q: missing host", u.String())
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return Endpoint{}, errors.Errorf("mirror endpoint %q: query and fragment are not supported", u.String())
	}
	return Endpoint{
		Host:      u.Host,
		Prefix:    prefix,
		PlainHTTP: u.Scheme == "http",
	}, nil
}

// NormalizeRegistry maps the aliases Docker Hub is known by onto the domain
// that reference parsing produces, so "registry-1.docker.io" in a config
// still matches "docker.io/library/foo".
func NormalizeRegistry(host string) string {
	switch host {
	case "registry-1.docker.io", "index.docker.io":
		return dockerHubDomain
	}
	return host
}

// Endpoints returns the mirrors to try, in order, for the registry of
// reference, along with the parsed reference. Mirrors from the driver config
// take precedence; the hosts directory is only read for registries without
// any. The upstream registry is not included, callers fall back to the
// original reference themselves.
func Endpoints(ref string, mirrors map[string][]string, hostsDir string) (reference.Named, []Endpoint, error) {
	// Not ParseDockerRef: it drops the tag of a "name:tag@digest" reference,
	// and modctl can only pull by tag.
	named, err := reference.ParseNormalizedNamed(ref)
	if err != nil {
		return nil, nil, errors.Wrapf(err, "parse reference %s", ref)
	}
	named = reference.TagNameOnly(named)
	registry := reference.Domain(named)

	for host, raws := range mirrors {
		if NormalizeRegistry(host) != registry {
			continue
		}
		endpoints := make([]Endpoint, 0, len(raws))
		for _, raw := range raws {
			ep, err := ParseEndpoint(raw)
			if err != nil {
				return named, nil, err
			}
			endpoints = append(endpoints, ep)
		}
		return named, endpoints, nil
	}

	if hostsDir == "" {
		return named, nil, nil
	}

	endpoints, err := loadHostsDir(hostsDir, registry)
	if err != nil {
		return named, nil, err
	}
	return named, endpoints, nil
}

// hostsFile mirrors the subset of containerd's hosts.toml we can honour.
// See https://github.com/containerd/containerd/blob/main/docs/hosts.md.
type hostsFile struct {
	HostConfigs map[string]hostConfig `toml:"host"`
}

type hostConfig struct {
	Capabilities []string `toml:"capabilities"`
	OverridePath bool     `toml:"override_path"`
}

// hostsDirNames lists the directories that may configure registry, in the
// order containerd looks them up. A port is written as "host_port_" there,
// because ":" is not allowed in directory names everywhere.
func hostsDirNames(registry string) []string {
	names := []string{registry, defaultHostsDir}
	if idx := strings.LastIndex(registry, ":"); idx > 0 {
		names = append([]string{registry[:idx] + "_" + registry[idx+1:] + "_"}, names...)
	}
	return names
}

func loadHostsDir(dir, registry string) ([]Endpoint, error) {
	for _, name := range hostsDirNames(registry) {
		hostDir := filepath.Join(dir, name)
		if _, err := os.Stat(hostDir); err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, errors.Wrapf(err, "stat %s", hostDir)
		}

		// The first directory wins even without a hosts.toml: one that only
		// holds certificates means the registry has no mirrors.
		hostsPath := filepath.Join(hostDir, hostsFileName)
		data, err := os.ReadFile(hostsPath)
		if os.IsNotExist(err) {
			return nil, nil
		}
		if err != nil {
			return nil, errors.Wrapf(err, "read %s", hostsPath)
		}
		endpoints, err := parseHostsFile(data)
		if err != nil {
			return nil, errors.Wrapf(err, "parse %s", hostsPath)
		}
		return endpoints, nil
	}
	return nil, nil
}

func parseHostsFile(data []byte) ([]Endpoint, error) {
	var file hostsFile
	md, err := toml.Decode(string(data), &file)
	if err != nil {
		return nil, err
	}

	// A TOML table decodes into an unordered map, but containerd tries hosts
	// in file order, so recover that order from the decode metadata.
	var order []string
	seen := map[string]bool{}
	for _, key := range md.Keys() {
		if len(key) < 2 || key[0] != "host" || seen[key[1]] {
			continue
		}
		seen[key[1]] = true
		order = append(order, key[1])
	}

	var endpoints []Endpoint
	for _, server := range order {
		cfg := file.HostConfigs[server]
		if !hasCapabilities(cfg.Capabilities) {
			continue
		}
		ep, err := hostsEndpoint(server, cfg.OverridePath)
		if err != nil {
			// containerd may well support this host, so the file is not
			// broken and the remaining mirrors are still worth trying.
			logger.Logger().WithError(err).Warnf("skipping unsupported mirror host %q", server)
			continue
		}
		endpoints = append(endpoints, ep)
	}
	return endpoints, nil
}

// hasCapabilities reports whether a host may serve a pull. modctl always
// resolves the tag, even if the reference also has a digest, and a host
// without "resolve" must not be asked for that.
func hasCapabilities(caps []string) bool {
	if len(caps) == 0 {
		// containerd's default for a [host] entry is pull, resolve and push.
		return true
	}
	var pull, resolve bool
	for _, c := range caps {
		switch strings.ToLower(c) {
		case "pull":
			pull = true
		case "resolve":
			resolve = true
		}
	}
	return pull && resolve
}

// hostsEndpoint converts a containerd host entry into an Endpoint. containerd
// treats the URL path as the API root: "/v2" is appended unless the path
// already ends in it or override_path is set. A reference can only address an API root of the form
// "/v2[/<prefix>]", so anything else is rejected instead of silently pulling
// from the wrong place.
func hostsEndpoint(server string, overridePath bool) (Endpoint, error) {
	if !strings.Contains(server, "://") {
		server = "https://" + server
	}
	u, err := url.Parse(server)
	if err != nil {
		return Endpoint{}, errors.Wrapf(err, "parse host %q", server)
	}

	apiRoot := u.Path
	if apiRoot != "" {
		apiRoot = strings.TrimSuffix(path.Clean(apiRoot), "/")
	}
	if !overridePath && !strings.HasSuffix(apiRoot, "/v2") {
		apiRoot += "/v2"
	}
	if apiRoot != "/v2" && !strings.HasPrefix(apiRoot, "/v2/") {
		return Endpoint{}, errors.Errorf(
			"host %q: API root %q is not supported, only /v2 or /v2/<prefix> (with override_path) can be used", server, apiRoot,
		)
	}
	return endpointFromURL(u, strings.Trim(strings.TrimPrefix(apiRoot, "/v2"), "/"))
}
