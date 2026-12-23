package main

import (
	"fmt"
	"os"
	"time"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
	"github.com/urfave/cli/v2"

	"github.com/modelpack/model-csi-driver/pkg/config"
	"github.com/modelpack/model-csi-driver/pkg/logger"
	"github.com/modelpack/model-csi-driver/pkg/server"
)

var revision string
var buildTime string

// gocsi resets the logrus standard logger to this level when it starts.
const envGoCSILogLevel = "X_CSI_LOG_LEVEL"

func setLogLevel(level string) error {
	if err := logger.SetLevel(level); err != nil {
		return err
	}
	if os.Getenv(envGoCSILogLevel) == "" {
		if err := os.Setenv(envGoCSILogLevel, level); err != nil {
			return errors.Wrapf(err, "set env %s", envGoCSILogLevel)
		}
	}
	return nil
}

func main() {
	logger.Logger().SetFormatter(&logrus.TextFormatter{
		FullTimestamp:   true,
		TimestampFormat: time.RFC3339Nano,
	})

	version := fmt.Sprintf("%s.%s", revision, buildTime)

	app := &cli.App{
		Name:    "model-csi-driver",
		Usage:   "A Kubernetes CSI driver for model image serving",
		Version: version,
		Before: func(c *cli.Context) error {
			return setLogLevel(c.String("log-level"))
		},
		Flags: []cli.Flag{
			&cli.StringFlag{Name: "log-level", Value: "info", Usage: "Set the logging level [trace, debug, info, warn, error, fatal, panic]"},
			&cli.StringFlag{
				Name:     "config",
				Usage:    "Path to configuration file",
				Required: true,
			},
		},
		Action: func(c *cli.Context) error {
			cfg, err := config.New(c.String("config"))
			if err != nil {
				return errors.Wrap(err, "load config")
			}
			server, err := server.NewServer(cfg)
			if err != nil {
				return errors.Wrap(err, "create server")
			}
			if err := server.Run(c.Context); err != nil {
				return errors.Wrap(err, "run csi server")
			}
			return nil
		},
	}

	err := app.Run(os.Args)
	if err != nil {
		logger.Logger().Fatal(err)
	}
}
