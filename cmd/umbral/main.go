package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/anthanhphan/gosdk/logger"

	"github.com/anthanhphan/umbral/internal/bootstrap"
	"github.com/anthanhphan/umbral/internal/bootstrap/config"
)

func main() {
	if err := run(); err != nil {
		logger.Errorw("server exited with error", "error", err)
		os.Exit(1)
	}
}

func run() error {
	configPath := flag.String("config", "config.yaml", "path to config file")
	flag.Parse()

	undo := logger.InitDevelopmentLogger()
	defer undo()

	cfg, err := config.LoadConfig(*configPath)
	if err != nil {
		return fmt.Errorf("failed to load config: %w", err)
	}

	s, err := bootstrap.NewServer(cfg)
	if err != nil {
		return fmt.Errorf("failed to initialize server: %w", err)
	}

	return s.Run()
}
