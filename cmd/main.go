package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/joho/godotenv"
	"github.com/qatalystlimited/queue-engine/internal/api"
	"github.com/qatalystlimited/queue-engine/internal/config"
	"github.com/qatalystlimited/queue-engine/internal/queue"
)

func main() {
	cfg := config.Config{}.WithDefaults()
	err := godotenv.Load(".env")
	if err != nil {
		cfg.Logger.Println("no .env file, using defaults")
	}
	dsn := os.Getenv("DATABASE_URL")
	if dsn != "" {
		cfg.DSN = dsn
	}
	q := queue.New(cfg)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err = q.Connect(ctx)
	if err != nil {
		cfg.Logger.Fatal(err)
	}

	defer q.Close()

	go q.Start(ctx)

	handler := api.NewHandler(q)
	go func() {
		cfg.Logger.Println("server running on :8080")
		err := handler.Listen(":8080")
		if err != nil {
			cfg.Logger.Fatal(err)
		}
	}()
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
}
