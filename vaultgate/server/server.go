package server

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/blobvault/vaultgate/config"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

func NewHTTPServer(lifecycle fx.Lifecycle, logger *zap.Logger, cfg config.Config, handler *Handler) *http.Server {
	router := chi.NewRouter()

	// Register Middlewares here
	router.Use(LoggingInterceptor(logger))

	// Register routes here
	router.Put("/{bucket}/*", handler.HandlePut)
	router.Get("/{bucket}/*", handler.HandleGet)
	router.Delete("/{bucket}/*", handler.HandleDelete)
	router.Head("/{bucket}/*", handler.HandleHead)

	router.Get("/{bucket}", handler.HandleListBucket)
	router.Get("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	return &http.Server{
		Addr:         fmt.Sprintf(":%d", cfg.HTTPPort),
		Handler:      router,
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
	}
}

func RegisterLifecycle(lifecycle fx.Lifecycle, cfg config.Config, srv *http.Server) {
	lifecycle.Append(fx.Hook{
		OnStart: func(ctx context.Context) error {
			go srv.ListenAndServe()
			return nil
		},
		OnStop: func(ctx context.Context) error {
			log.Println("Stopping HTTP server")
			return srv.Shutdown(ctx)
		},
	})
}

func LoggingInterceptor(logger *zap.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// NewWrapResponseWriter wraps an http.ResponseWriter,
			// returning a proxy that allows you to hook into various parts of the response process.
			start := time.Now()
			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)

			next.ServeHTTP(w, r)
			logger.Info("Request Served",
				zap.String("method", r.Method),
				zap.String("path", r.URL.Path),
				zap.Int("status", ww.Status()),
				zap.Duration("duration", time.Since(start)),
			)
		})
	}
}
