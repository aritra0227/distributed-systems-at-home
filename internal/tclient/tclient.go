// Package tclient dials Temporal with retries so services can start before the server is ready.
package tclient

import (
	"log/slog"
	"os"
	"time"

	"go.temporal.io/sdk/client"
)

func MustDial(log *slog.Logger) client.Client {
	addr := os.Getenv("TEMPORAL_ADDRESS")
	if addr == "" {
		addr = "localhost:7233"
	}
	var lastErr error
	for i := 0; i < 60; i++ {
		c, err := client.Dial(client.Options{HostPort: addr, Namespace: "default", Logger: log})
		if err == nil {
			return c
		}
		lastErr = err
		log.Warn("temporal not ready, retrying", "addr", addr, "err", err)
		time.Sleep(2 * time.Second)
	}
	log.Error("could not connect to temporal", "err", lastErr)
	os.Exit(1)
	return nil
}
