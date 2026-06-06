package main

import (
	"context"
	"log/slog"
	"os"

	"github.com/JoseTheodoro/fig/internal/broker"
)

func main() {
	os.Exit(run())
}

func run() int {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx := context.Background()
	broker := broker.New()

	if err := broker.ListenAndServe(ctx); err != nil {
		logger.Info("broker stopped with error", "error", err)
		return 1
	}
	logger.Info("broker stopped")
	return 0
}
