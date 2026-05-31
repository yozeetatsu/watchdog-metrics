package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/yozeetatsu/watchdog-metrics/internal/agent"
	"github.com/yozeetatsu/watchdog-metrics/internal/alerting"
	"github.com/yozeetatsu/watchdog-metrics/internal/api"
	"github.com/yozeetatsu/watchdog-metrics/internal/collector"
	"github.com/yozeetatsu/watchdog-metrics/internal/config"
	"github.com/yozeetatsu/watchdog-metrics/internal/storage"
)

var (
	configPath = flag.String("config", "config.yaml", "path to configuration file")
	version    = flag.Bool("version", false, "print version and exit")
	debug      = flag.Bool("debug", false, "enable debug logging")
)

const Version = "1.4.2"

func main() {
	flag.Parse()

	if *version {
		fmt.Printf("watchdog-metrics version %s\n", Version)
		os.Exit(0)
	}

	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	if *debug {
		cfg.LogLevel = "debug"
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store, err := storage.New(cfg.Storage)
	if err != nil {
		log.Fatalf("initialize storage: %v", err)
	}
	defer store.Close()

	collectorMgr := collector.NewManager(cfg.Collectors, store)
	if err := collectorMgr.Start(ctx); err != nil {
		log.Fatalf("start collectors: %v", err)
	}

	alertMgr := alerting.NewManager(cfg.Alerting, store)
	if err := alertMgr.Start(ctx); err != nil {
		log.Fatalf("start alerting: %v", err)
	}

	agentSrv := agent.NewServer(cfg.Agent, store, collectorMgr)
	go func() {
		if err := agentSrv.Start(); err != nil {
			log.Printf("agent server error: %v", err)
		}
	}()

	apiSrv := api.NewServer(cfg.API, store, collectorMgr, alertMgr)
	httpServer := &http.Server{
		Addr:         cfg.API.ListenAddr,
		Handler:      apiSrv.Handler(),
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	go func() {
		log.Printf("starting API server on %s", cfg.API.ListenAddr)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("API server error: %v", err)
		}
	}()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	<-sigChan

	log.Println("shutting down gracefully...")

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()

	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		log.Printf("HTTP server shutdown error: %v", err)
	}

	cancel()
	collectorMgr.Stop()
	alertMgr.Stop()
	agentSrv.Stop()

	log.Println("shutdown complete")
}
