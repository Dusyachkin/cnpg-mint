package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/Dusyachkin/cnpg-mint/internal/worker"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	res := execute(ctx)

	if err := worker.WriteTerminationResult(worker.DefaultTerminationLogPath, res); err != nil {
		fmt.Fprintf(os.Stderr, "failed to write termination log: %v\n", err)
	}

	if res.Passed {
		os.Exit(0)
	}
	os.Exit(1)
}

func execute(ctx context.Context) worker.Result {
	rawCfg := os.Getenv(worker.EnvVerifyConfig)
	if rawCfg == "" {
		return worker.Result{
			Passed:           false,
			AmcheckPassed:    false,
			AssertionsPassed: false,
			Message:          fmt.Sprintf("missing %s environment variable", worker.EnvVerifyConfig),
		}
	}

	var cfg worker.Config
	if err := json.Unmarshal([]byte(rawCfg), &cfg); err != nil {
		return worker.Result{
			Passed:           false,
			AmcheckPassed:    false,
			AssertionsPassed: false,
			Message:          fmt.Sprintf("invalid %s JSON", worker.EnvVerifyConfig),
		}
	}

	runner := worker.NewRunner(cfg)
	return runner.Run(ctx)
}
