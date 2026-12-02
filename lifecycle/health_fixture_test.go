package lifecycle

import (
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"procanchorage/runtime"
)

// runHealthFileFixture serves /ready whose response mode is read from
// $CONTROLLED_HEALTH_DIR/$CONTROLLED_HEALTH_NAME.health on every request,
// allowing a test to flip a running process between healthy, refusing and
// timing out without restarting it.
func runHealthFileFixture(t *testing.T) {
	child, err := runtime.AcceptInherited()
	if err != nil {
		t.Fatal(err)
	}
	healthPath := filepath.Join(os.Getenv("CONTROLLED_HEALTH_DIR"),
		os.Getenv("CONTROLLED_HEALTH_NAME")+".health")
	mux := http.NewServeMux()
	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(runtime.PIDHeader, strconv.Itoa(os.Getpid()))
		w.Header().Set(runtime.GenerationHeader, strconv.FormatUint(child.Generation, 10))
		raw, _ := os.ReadFile(healthPath)
		switch strings.TrimSpace(string(raw)) {
		case "refuse":
			http.Error(w, "fixture readiness refused", http.StatusServiceUnavailable)
			return
		case "timeout":
			select {
			case <-r.Context().Done():
				return
			case <-time.After(2 * time.Second):
			}
		}
		w.WriteHeader(http.StatusNoContent)
	})
	server := &http.Server{Handler: mux}
	if err := server.Serve(child.Listener); err != nil && err != http.ErrServerClosed {
		t.Fatal(err)
	}
}
