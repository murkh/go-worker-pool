package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/murkh/go-worker-pool/pool"
)

type BatchRequest struct {
	Items         []string `json:"items"`
	MaxConcurrent int      `json:"max_concurrent"`
}

func main() {

	shutdownCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	mux := http.NewServeMux()
	mux.HandleFunc("POST /batch", handleBatch(shutdownCtx))

	srv := &http.Server{
		Addr:              ":8080",
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Println("server listening on :8080")
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("server error: %v", err)
		}
	}()

	// Block until SIGTERM/SIGINT
	<-shutdownCtx.Done()
	log.Println("SIGTERM received, shutting down HTTP Server and draining pools ....")

	drainCtx, cancelDrain := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancelDrain()

	if err := srv.Shutdown(drainCtx); err != nil {
		log.Printf("HTTP Server forced shutdown: %v", err)
	}
	log.Println("server exited cleanly")
}

func handleBatch(shutdownCtx context.Context) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req BatchRequest

		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid JSON payload", http.StatusBadRequest)
			return
		}
		if req.MaxConcurrent <= 0 {
			req.MaxConcurrent = 10
		}

		jobs := make([]pool.Job, len(req.Items))
		for i, item := range req.Items {
			jobs[i] = func(ctx context.Context) error {

				select {
				case <-time.After(50 * time.Millisecond):
					if item == "poison" {
						return fmt.Errorf("downstream rejected item %q", item)
					}
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}

		}

		drainCtx, cancelDrain := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancelDrain()

		if err := pool.RunWithDrain(shutdownCtx, drainCtx, jobs, req.MaxConcurrent); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":    "completed",
			"processed": len(req.Items),
		})
	}
}
