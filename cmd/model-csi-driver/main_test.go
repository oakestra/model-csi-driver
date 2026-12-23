package main

import (
	"os"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	"github.com/modelpack/model-csi-driver/pkg/logger"
)

func TestSetLogLevel(t *testing.T) {
	defer func() { _ = logger.SetLevel("info") }()

	t.Setenv(envGoCSILogLevel, "")
	require.NoError(t, setLogLevel("debug"))
	require.Equal(t, logrus.DebugLevel, logger.Logger().GetLevel())
	require.Equal(t, "debug", os.Getenv(envGoCSILogLevel))

	// An explicitly set variable wins for gocsi and modctl.
	t.Setenv(envGoCSILogLevel, "warn")
	require.NoError(t, setLogLevel("debug"))
	require.Equal(t, "warn", os.Getenv(envGoCSILogLevel))

	require.Error(t, setLogLevel("verbose"))
}
