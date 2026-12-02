package health

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"procanchorage/graph"
	"procanchorage/runtime"
	"procanchorage/state"
)

func TestLoopbackProbeDistinguishesResponseAndIdentity(t *testing.T) {
	fixture := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok":
			w.Header().Set(runtime.PIDHeader, "123")
			w.Header().Set(runtime.GenerationHeader, "4")
			w.WriteHeader(http.StatusNoContent)
		case "/wrong":
			w.WriteHeader(http.StatusNoContent)
		case "/redirect":
			http.Redirect(w, r, "/ok", http.StatusFound)
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer fixture.Close()
	probe := New()
	target := Target{
		Address:  strings.TrimPrefix(fixture.URL, "http://"),
		Identity: state.Identity{PID: 123}, Generation: 4, Spec: graph.Probe{TimeoutMS: 500},
	}
	for path, kind := range map[string]string{"/ok": Ready, "/wrong": Identity, "/redirect": Refused, "/refuse": Refused} {
		target.Spec.Path = path
		if result := probe.Measure(context.Background(), target); result.Code != kind {
			t.Errorf("%s: %+v, want %s", path, result, kind)
		}
	}
}

func TestTolerableOnlyCoversHTTPInterruption(t *testing.T) {
	for code, want := range map[string]bool{
		Refused: true, Timeout: true, Transport: true,
		Ready: false, Identity: false, ProcessGone: false,
		ProcessUnknown: false, Cancelled: false,
	} {
		if got := Tolerable(code); got != want {
			t.Errorf("Tolerable(%q) = %t, want %t", code, got, want)
		}
	}
}
