package server

import (
	"context"
	"testing"

	"github.com/modelpack/model-csi-driver/pkg/config"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
)

func TestTokenAuth_StaysOnWhenTokenIsReloadedAway(t *testing.T) {
	cfg := config.NewWithRaw(&config.RawConfig{ExternalCSIAuthorization: "secret"})
	server := &Server{cfg: cfg, authRequired: true}
	call := func(token string) error {
		ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(authTokenKey, token))
		_, err := server.tokenAuthInterceptor(ctx, nil, nil, func(context.Context, any) (any, error) { return nil, nil })
		return err
	}
	require.NoError(t, call("secret"))
	require.Error(t, call("wrong"))

	cfg.Store(&config.RawConfig{})
	require.Error(t, call("secret"))
	require.Error(t, call(""))
}
