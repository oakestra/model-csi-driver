package metrics

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"

	"github.com/modelpack/model-csi-driver/pkg/logger"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const EnvPodIP = "POD_IP"

type Server struct {
	listener net.Listener
	addr     string
}

var defaultHost = "0.0.0.0"

func GetAddrByEnv(addr string, local bool) string {
	// The brackets are only valid around an IPv6 address, add them back below.
	addr = strings.Replace(addr, "[$POD_IP]", "$POD_IP", 1)
	if local {
		addr = strings.Replace(addr, "$POD_IP", "127.0.0.1", 1)
	} else if envPodIP := os.Getenv(EnvPodIP); envPodIP != "" {
		if strings.Contains(envPodIP, ":") {
			envPodIP = "[" + envPodIP + "]"
		}
		addr = strings.Replace(addr, "$POD_IP", envPodIP, 1)
	} else {
		addr = strings.Replace(addr, "$POD_IP", defaultHost, 1)
	}
	return addr
}

// ListenAddrs returns the addresses to serve metrics on: the configured one
// and, if that only covers the pod IP, the loopback address as well.
func ListenAddrs(addr string) []string {
	addrs := []string{GetAddrByEnv(addr, false)}
	if os.Getenv(EnvPodIP) == "" {
		return addrs
	}
	// Without $POD_IP in addr both are the same, and a second listener would
	// fail with "address already in use".
	if local := GetAddrByEnv(addr, true); local != addrs[0] {
		addrs = append(addrs, local)
	}
	return addrs
}

func NewServer(addr string) (*Server, error) {
	if addr == "" {
		return nil, fmt.Errorf("metrics addr is required")
	}

	url, err := url.Parse(addr)
	if err != nil {
		return nil, errors.Wrapf(err, "parse metrics addr: %s", addr)
	}
	host := url.Hostname()
	port := url.Port()
	ln, err := net.Listen("tcp", net.JoinHostPort(host, port))
	if err != nil {
		return nil, fmt.Errorf("error listening on %s: %v", addr, err)
	}

	return &Server{
		listener: ln,
		addr:     addr,
	}, nil
}

func (s *Server) Serve(stop <-chan struct{}) {
	mux := http.NewServeMux()

	handler := promhttp.HandlerFor(Registry, promhttp.HandlerOpts{
		ErrorHandling: promhttp.HTTPErrorOnError,
	})
	detailHandler := promhttp.HandlerFor(DetailRegistry, promhttp.HandlerOpts{
		// The labels partly come from files in pod volumes, one bad item
		// must not hide the others.
		ErrorHandling: promhttp.ContinueOnError,
	})
	mux.Handle("/metrics", handler)
	mux.Handle("/metrics/detail", detailHandler)

	server := http.Server{
		Handler: mux,
	}

	go func() {
		if err := server.Serve(s.listener); err != nil && err != http.ErrServerClosed {
			logger.Logger().WithError(err).Errorf("serve metrics server: %s", s.addr)
		}
	}()

	<-stop

	if err := server.Shutdown(context.Background()); err != nil {
		logger.Logger().WithError(err).Errorf("stop metrics server: %s", s.addr)
	}
}
