package local

import (
	"bytes"
	"context"
	"encoding/json"
	_ "errors"
	"net"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"procanchorage/graph"
	"procanchorage/lifecycle"
	"procanchorage/state"
)

func startServer(t *testing.T, manifest graph.Manifest) (string, *lifecycle.Supervisor) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "private")
	store, err := state.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	super, err := lifecycle.Start(ctx, store, &manifest, lifecycle.Options{Limits: lifecycle.Limits{Tick: 50 * time.Millisecond}})
	if err != nil {
		cancel()
		store.Close()
		t.Fatal(err)
	}
	server, err := NewServer(dir, super)
	if err != nil {
		cancel()
		super.Close()
		store.Close()
		t.Fatal(err)
	}
	go server.Serve()
	t.Cleanup(func() {
		shutdown, stop := context.WithTimeout(context.Background(), 2*time.Second)
		defer stop()
		server.Shutdown(shutdown)
		cancel()
		super.Close()
		store.Close()
	})
	return dir, super
}

func post(t *testing.T, dir, action, preview string, manifest graph.Manifest) (*http.Response, graph.Plan) {
	t.Helper()
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		var dialer net.Dialer
		return dialer.DialContext(ctx, "unix", filepath.Join(dir, SocketName))
	}}
	defer transport.CloseIdleConnections()
	request, err := http.NewRequest(http.MethodPost, "http://localhost/v1/"+action, bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if preview != "" {
		request.Header.Set(PreviewHeader, preview)
	}
	response, err := (&http.Client{Transport: transport}).Do(request)
	if err != nil {
		t.Fatal(err)
	}
	var result graph.Plan
	if response.StatusCode == http.StatusOK {
		if err := json.NewDecoder(response.Body).Decode(&result); err != nil {
			t.Fatal(err)
		}
	}
	response.Body.Close()
	return response, result
}

func previewManifest(revision uint64, command string) graph.Manifest {
	return graph.Manifest{Version: 1, Revision: revision, Services: map[string]graph.Service{
		"a": {Command: []string{command}, Disabled: true},
	}}
}

func TestHTTPPreviewHeaderRoundTripAndConflict(t *testing.T) {
	dir, _ := startServer(t, previewManifest(1, "/bin/true"))
	response, plan := post(t, dir, "plan", "", previewManifest(2, "/bin/true"))
	if response.StatusCode != http.StatusOK || !graph.ValidPreview(plan.Preview) {
		t.Fatalf("plan status=%d plan=%+v", response.StatusCode, plan)
	}
	response, applied := post(t, dir, "apply", plan.Preview, previewManifest(2, "/bin/true"))
	if response.StatusCode != http.StatusOK || applied.Preview != plan.Preview {
		t.Fatalf("apply status=%d plan=%+v", response.StatusCode, applied)
	}
	// The same credential replayed against a target that is still current must
	// return the original plan and add no second receipt.
	response, replayed := post(t, dir, "apply", plan.Preview, previewManifest(2, "/bin/true"))
	if response.StatusCode != http.StatusOK || replayed.Preview != plan.Preview {
		t.Fatalf("replay status=%d plan=%+v", response.StatusCode, replayed)
	}
	response, _ = post(t, dir, "apply", plan.Preview, previewManifest(3, "/bin/true"))
	if response.StatusCode != http.StatusConflict {
		t.Fatalf("stale credential status=%d", response.StatusCode)
	}
}

func TestHTTPPreviewRejectsMalformedCredential(t *testing.T) {
	dir, _ := startServer(t, previewManifest(1, "/bin/true"))
	for _, bad := range []string{"not-a-digest", "ABCDEF0123456789"} {
		response, _ := post(t, dir, "apply", bad, previewManifest(2, "/bin/true"))
		if response.StatusCode != http.StatusBadRequest {
			t.Errorf("credential %q status=%d", bad, response.StatusCode)
		}
	}
}
