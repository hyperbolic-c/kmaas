package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/sangfor/maas/internal/controller"
	"github.com/sangfor/maas/pkg/deviceplugin/adapter/httpbridge"
	"github.com/sangfor/maas/pkg/deviceplugin/adapter/memstore"
	dpcontroller "github.com/sangfor/maas/pkg/deviceplugin/controller"
)

func main() {
	var (
		listenAddr          = flag.String("listen-addr", envOrDefault("MAAS_CONTROLLER_LISTEN_ADDR", ":8080"), "HTTP listen address")
		authToken           = flag.String("auth-token", envOrDefault("MAAS_AUTH_TOKEN", ""), "Bearer token for authenticating admin API requests (prefer MAAS_AUTH_TOKEN env)")
		mode                = flag.String("mode", envOrDefault("MAAS_CONTROLLER_MODE", "http-push"), "Dispatch mode: http-push (legacy compatible) or pull (declarative desired-state pull-sync)")
		allowInsecureNoAuth = flag.Bool("allow-insecure-no-auth", false, "Explicitly allow running without an admin Bearer token (development only)")
	)
	flag.Parse()

	if *authToken == "" {
		if !*allowInsecureNoAuth {
			log.Fatal("[maas-controller] refusing to start without MAAS_AUTH_TOKEN (pass --allow-insecure-no-auth for local dev only)")
		}
		log.Println("[maas-controller] WARNING: running without authentication (--allow-insecure-no-auth)")
	}

	var handler http.Handler
	switch strings.ToLower(strings.TrimSpace(*mode)) {
	case "pull":
		store := memstore.New()
		mod, err := dpcontroller.NewModule(dpcontroller.Options{
			DesiredStore:  store,
			ObservedStore: store,
		})
		if err != nil {
			log.Fatalf("[maas-controller] failed to initialize controller module: %v", err)
		}
		handler = httpbridge.NewControllerHandler(mod, httpbridge.ControllerHandlerConfig{
			AuthToken: *authToken,
		}).Handler()
	case "http-push", "push", "":
		store := controller.NewMemoryStore()
		dispatcher := controller.NewHTTPDispatcher(nil)
		svc := controller.NewService(store, dispatcher)
		srv := controller.NewServer(svc, controller.ServerConfig{
			AuthToken: *authToken,
		})
		handler = srv.Handler()
	default:
		log.Fatalf("[maas-controller] invalid --mode %q: must be pull or http-push", *mode)
	}

	httpServer := &http.Server{
		Addr:              *listenAddr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(shutdownCtx)
	}()

	log.Printf("[maas-controller] listening on %s (mode=%s)", *listenAddr, *mode)
	if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("[maas-controller] server error: %v", err)
	}
}

func envOrDefault(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}
