package local

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"procanchorage/graph"
	"procanchorage/lifecycle"
	"procanchorage/state"
)

func localFreePort(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_ = listener.Close()
	return address
}

// TestReservationHTTPEndpointsAndOptions drives the real Unix control socket,
// covering the query option used by the CLI client, the reservations list,
// release, the JSON body option and the compatibility route aliases.
func TestReservationHTTPEndpointsAndOptions(t *testing.T) {
	dir := t.TempDir()
	stateDir := dir + "/state"
	store, err := state.OpenWriter(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	anchorPort := localFreePort(t)
	betaPort := localFreePort(t)
	manifest := graph.Manifest{Version: 1, Revision: 1, Services: map[string]graph.Service{
		// /bin/true exits immediately; reservation behavior does not need a
		// healthy child, only the pause/hold state machine.
		"anchor": {Command: []string{"/bin/true"}, Listen: "127.0.0.1:" + anchorPort[len("127.0.0.1:"):]},
		"beta":   {Command: []string{"/bin/true"}, Listen: "127.0.0.1:" + betaPort[len("127.0.0.1:"):]},
	}}
	super, err := lifecycle.Start(context.Background(), store, &manifest, lifecycle.Options{
		Limits: lifecycle.Limits{Tick: 10 * time.Millisecond},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = super.Close() })

	server, err := NewServer(stateDir, super)
	if err != nil {
		t.Fatal(err)
	}
	serveErr := make(chan error, 1)
	go func() { serveErr <- server.Serve() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = server.Shutdown(ctx)
	})

	client, err := NewClient(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Query-style option through the typed client (the CLI pause --keep-port).
	result, err := client.PauseWithOptions(ctx, "anchor", lifecycle.PauseOptions{KeepPort: true})
	if err != nil {
		t.Fatalf("pause anchor with keep-port: %v", err)
	}
	if !result.Changed || result.Reservation == nil {
		t.Fatalf("unexpected pause result: %+v", result)
	}
	waitReserved(t, client, "anchor")

	reservations, err := client.Reservations(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(reservations) != 1 || reservations[0].Service != "anchor" ||
		reservations[0].Status != state.ReservationHeld {
		t.Fatalf("reservations = %+v", reservations)
	}

	// JSON body option on the second service via a raw Unix HTTP request.
	rawClient := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		var dialer net.Dialer
		return dialer.DialContext(ctx, "unix", mustSocketPath(t, stateDir))
	}}}
	body := strings.NewReader(`{"keep_port":true}`)
	request, err := http.NewRequestWithContext(ctx, http.MethodPost,
		"http://localhost/v1/services/beta/pause", body)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := rawClient.Do(request)
	if err != nil {
		t.Fatalf("json-body pause: %v", err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("json-body pause status = %d", response.StatusCode)
	}
	var pauseResult lifecycle.OperatorResult
	if err := json.NewDecoder(response.Body).Decode(&pauseResult); err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if pauseResult.Reservation == nil || pauseResult.Reservation.Service != "beta" {
		t.Fatalf("json body pause result: %+v", pauseResult)
	}
	waitReserved(t, client, "beta")

	// Compatibility alias route releases beta.
	request, err = http.NewRequestWithContext(ctx, http.MethodPost,
		"http://localhost/v1/services/beta/unreserve", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err = rawClient.Do(request)
	if err != nil {
		t.Fatalf("unreserve alias: %v", err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("unreserve alias status = %d", response.StatusCode)
	}

	// Canonical release route for anchor through the typed client.
	if _, err := client.ReleaseReservation(ctx, "anchor"); err != nil {
		t.Fatalf("release anchor: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		all, err := client.Reservations(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(all) == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("reservations were not cleared after release")
}

func waitReserved(t *testing.T, client *Client, service string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		view, err := client.Status(ctx)
		if err == nil {
			for _, svc := range view.Services {
				if svc.Name == service && svc.Phase == "reserved" &&
					svc.Reservation != nil && svc.Reservation.Status == state.ReservationHeld {
					return
				}
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("service %s did not reach reserved state", service)
}

func mustSocketPath(t *testing.T, directory string) string {
	t.Helper()
	path, err := SocketPath(directory)
	if err != nil {
		t.Fatal(err)
	}
	return path
}
