package lifecycle

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"procanchorage/graph"
	"procanchorage/state"
)

// freeLoopbackAddr returns a numeric fixed loopback endpoint that is free at
// call time. The brief release before the supervisor binds is acceptable in
// the single-process test suite (tests are not parallel).
func freeLoopbackAddr(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve probe port: %v", err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("close probe listener: %v", err)
	}
	return address
}

func fixtureService(name, listen string) graph.Service {
	program, err := os.Executable()
	if err != nil {
		panic(err)
	}
	service := graph.Service{
		Command: []string{program, "-test.run=^TestManagedFixtureProcess$"},
		Env:     map[string]string{"CONTROLLED_TEST_CHILD": "true"},
		Probe:   graph.Probe{EveryMS: 30, TimeoutMS: 80, StartupMS: 3000},
	}
	if listen != "" {
		service.Listen = listen
	}
	return service
}

func reservationManifest(revision uint64, anchorAddr string, extra map[string]graph.Service) graph.Manifest {
	services := map[string]graph.Service{
		"anchor": fixtureService("anchor", anchorAddr),
	}
	for name, service := range extra {
		services[name] = service
	}
	return graph.Manifest{Version: 1, Revision: revision, Services: services}
}

func startReservationSupervisor(t *testing.T, dir string, manifest *graph.Manifest) (*Supervisor, *state.Store) {
	t.Helper()
	store, err := state.OpenWriter(dir)
	if err != nil {
		t.Fatalf("open state writer: %v", err)
	}
	super, err := Start(context.Background(), store, manifest, Options{Limits: Limits{Tick: 10 * time.Millisecond}})
	if err != nil {
		_ = store.Close()
		t.Fatalf("start supervisor: %v", err)
	}
	t.Cleanup(func() {
		_ = super.Close()
		_ = store.Close()
	})
	return super, store
}

func awaitServicePhase(t *testing.T, super *Supervisor, name, phase string) ServiceView {
	t.Helper()
	view := awaitView(t, super, func(view View) bool {
		for _, service := range view.Services {
			if service.Name == name && service.Phase == phase {
				return true
			}
		}
		return false
	})
	for _, service := range view.Services {
		if service.Name == name {
			return service
		}
	}
	t.Fatalf("service %s absent from view", name)
	return ServiceView{}
}

func asReservationProblem(t *testing.T, err error) *Problem {
	t.Helper()
	var problem *Problem
	if !errors.As(err, &problem) {
		t.Fatalf("expected lifecycle Problem, got %T: %v", err, err)
	}
	if problem.Kind != "reservation-conflict" {
		t.Fatalf("expected reservation-conflict problem, got kind=%q message=%q", problem.Kind, problem.Message)
	}
	return problem
}

// TestPauseWithReservationDistinguishesHoldFromService exercises the opt-in
// pause retention, the real socket hold, the manifest guard and resume
// adoption on the same fixed endpoint.
func TestPauseWithReservationDistinguishesHoldFromService(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	address := freeLoopbackAddr(t)
	manifest := reservationManifest(1, address, nil)
	super, _ := startReservationSupervisor(t, dir, &manifest)

	ready := awaitServicePhase(t, super, "anchor", string(state.Ready))
	if ready.Endpoint != address {
		t.Fatalf("anchor endpoint = %q, want %s", ready.Endpoint, address)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	paused, err := super.PauseWithReservation(ctx, "anchor")
	if err != nil {
		t.Fatalf("pause with reservation: %v", err)
	}
	if !paused.Changed || paused.Reservation == nil || paused.Reservation.Status != state.ReservationRequested ||
		paused.Reservation.Address != address || paused.Reservation.Service != "anchor" {
		t.Fatalf("unexpected pause result: %+v", paused)
	}

	held := awaitServicePhase(t, super, "anchor", "reserved")
	if held.Reservation == nil || held.Reservation.Status != state.ReservationHeld {
		t.Fatalf("reserved view lacks held reservation: %+v", held.Reservation)
	}
	if held.Endpoint != "" {
		t.Fatalf("a reserved-but-not-serving service must not expose an endpoint: %q", held.Endpoint)
	}

	// The supervisor-held reservation is a real listening socket: the port
	// accepts TCP even though no child is serving HTTP.
	conn, err := net.DialTimeout("tcp", address, time.Second)
	if err != nil {
		t.Fatalf("reserved endpoint should be held by the supervisor: %v", err)
	}
	_ = conn.Close()

	snapshot, err := super.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Reservations) != 1 || snapshot.Reservations[0].Status != state.ReservationHeld ||
		snapshot.LastReservation != snapshot.Reservations[0].ID {
		t.Fatalf("durable reservations = %+v last=%d", snapshot.Reservations, snapshot.LastReservation)
	}
	if snapshot.Paused["anchor"] != true {
		t.Fatal("anchor must remain marked paused")
	}
	if _, err := super.Owner(ctx, address); err == nil {
		t.Fatal("retired child lease must no longer report a current listener owner")
	}

	// Revision 2 removes anchor and hands the fixed address to taker: rejected
	// by both plan and apply.
	removeManifest := graph.Manifest{Version: 1, Revision: 2, Services: map[string]graph.Service{
		"taker": fixtureService("taker", address),
	}}
	if _, err := super.Plan(ctx, removeManifest); err == nil {
		t.Fatal("plan accepted removal of a reserved service")
	} else {
		asReservationProblem(t, err)
	}
	if _, err := super.Apply(ctx, removeManifest); err == nil {
		t.Fatal("apply accepted removal of a reserved service")
	} else {
		asReservationProblem(t, err)
	}

	// Revision 3 keeps the name but moves the address to another port while a
	// new service takes the reserved one: also rejected.
	moved := manifest.Services["anchor"]
	moved.Listen = freeLoopbackAddr(t)
	moveManifest := graph.Manifest{Version: 1, Revision: 3, Services: map[string]graph.Service{
		"anchor": moved,
		"taker":  fixtureService("taker", address),
	}}
	if _, err := super.Plan(ctx, moveManifest); err == nil {
		t.Fatal("plan accepted reassignment of a reserved address")
	} else {
		asReservationProblem(t, err)
	}

	// An unrelated revision that preserves the pinned (service, address) pair
	// is accepted.
	addManifest := graph.Manifest{Version: 1, Revision: 2, Services: map[string]graph.Service{
		"anchor": manifest.Services["anchor"],
		"other":  fixtureService("other", ""),
	}}
	plan, err := super.Apply(ctx, addManifest)
	if err != nil {
		t.Fatalf("unrelated revision must pass the reservation guard: %v", err)
	}
	if len(plan.Add) != 1 || plan.Add[0] != "other" {
		t.Fatalf("unexpected plan add set: %+v", plan.Add)
	}

	// Resume consumes the reservation and starts a new generation serving on
	// the very same fixed endpoint (socket adopted, no rebind race).
	if _, err := super.Resume(ctx, "anchor"); err != nil {
		t.Fatalf("resume: %v", err)
	}
	resumed := awaitServicePhase(t, super, "anchor", string(state.Ready))
	if resumed.Endpoint != address {
		t.Fatalf("resumed anchor endpoint = %q, want %s", resumed.Endpoint, address)
	}
	snapshot, err = super.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Reservations) != 0 {
		t.Fatalf("reservation was not consumed on resume: %+v", snapshot.Reservations)
	}
	owner, err := super.Owner(ctx, address)
	if err != nil || owner.Service != "anchor" {
		t.Fatalf("anchor should own %s after resume: owner=%+v err=%v", address, owner, err)
	}
	generation := snapshot.Instances["anchor"].Generation
	if generation <= paused.Reservation.ID {
		t.Fatalf("resumed generation %d did not advance", generation)
	}

	response, err := http.Get("http://" + address + "/ready")
	if err != nil {
		t.Fatalf("GET /ready on resumed endpoint: %v", err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		t.Fatalf("resumed service /ready status = %d", response.StatusCode)
	}
}

// TestManifestDeclaresReservationOnPause verifies the declarative
// reserve_on_pause manifest option works through the plain Pause API.
func TestManifestDeclaresReservationOnPause(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	address := freeLoopbackAddr(t)
	anchor := fixtureService("anchor", address)
	anchor.ReserveOnPause = true
	manifest := graph.Manifest{Version: 1, Revision: 1, Services: map[string]graph.Service{"anchor": anchor}}
	super, _ := startReservationSupervisor(t, dir, &manifest)
	awaitServicePhase(t, super, "anchor", string(state.Ready))

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if _, err := super.Pause(ctx, "anchor"); err != nil {
		t.Fatalf("plain pause honors manifest policy: %v", err)
	}
	view := awaitServicePhase(t, super, "anchor", "reserved")
	if view.Reservation == nil || view.Reservation.Status != state.ReservationHeld {
		t.Fatalf("manifest reserve_on_pause did not create a held reservation: %+v", view.Reservation)
	}
}

// TestReservationRebuildConflictAndReleaseReassignment covers restart
// reconstruction, the downtime occupation conflict, operator release and
// handover of the original port to another service.
func TestReservationRebuildConflictAndReleaseReassignment(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	address := freeLoopbackAddr(t)
	manifest := reservationManifest(1, address, nil)

	super, store := startReservationSupervisor(t, dir, &manifest)
	awaitServicePhase(t, super, "anchor", string(state.Ready))
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := super.PauseWithReservation(ctx, "anchor"); err != nil {
		t.Fatal(err)
	}
	awaitServicePhase(t, super, "anchor", "reserved")

	// Normal clean supervisor shutdown releases the control lock and closes the
	// held reservation socket; the durable document keeps the reservation.
	if err := super.Close(); err != nil {
		t.Fatalf("close first supervisor: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close first store: %v", err)
	}
	disk, err := state.Read(dir)
	if err != nil {
		t.Fatalf("read durable state: %v", err)
	}
	if disk.Supervisor != nil {
		t.Fatal("clean shutdown must clear the supervisor identity")
	}
	if len(disk.Reservations) != 1 || disk.Reservations[0].Address != address ||
		disk.Reservations[0].Status != state.ReservationHeld {
		t.Fatalf("reservation not persisted across shutdown: %+v", disk.Reservations)
	}

	// A normal reopen rebuilds the held reservation from the document.
	store2, err := state.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	super2, err := Start(context.Background(), store2, nil, Options{Limits: Limits{Tick: 10 * time.Millisecond}})
	if err != nil {
		_ = store2.Close()
		t.Fatalf("reopen supervisor: %v", err)
	}
	awaitServicePhase(t, super2, "anchor", "reserved")
	if snapshot, err := super2.Snapshot(ctx); err != nil || len(snapshot.Reservations) != 1 ||
		snapshot.Reservations[0].Status != state.ReservationHeld {
		t.Fatalf("rebuilt reservation: snap=%+v err=%v", snapshot.Reservations, err)
	}
	if err := super2.Close(); err != nil {
		t.Fatalf("close second supervisor: %v", err)
	}
	if err := store2.Close(); err != nil {
		t.Fatalf("close second store: %v", err)
	}

	// During the downtime gap an external process takes the port.
	occupier, err := net.Listen("tcp4", address)
	if err != nil {
		t.Fatalf("occupy reserved port during downtime: %v", err)
	}
	defer occupier.Close()

	// Reopen must survive the bind conflict and report it while keeping the
	// service paused.
	store3, err := state.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	super3, err := Start(context.Background(), store3, nil, Options{Limits: Limits{Tick: 10 * time.Millisecond}})
	if err != nil {
		_ = store3.Close()
		t.Fatalf("reopen with occupied port must not fail startup: %v", err)
	}
	conflict := awaitServicePhase(t, super3, "anchor", "reservation-conflict")
	if conflict.Reservation == nil || conflict.Reservation.Status != state.ReservationConflict ||
		conflict.Reservation.Conflict == "" {
		t.Fatalf("conflict view not reported: %+v", conflict.Reservation)
	}
	snapshot, err := super3.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	reservation, ok := snapshot.ReservationByService("anchor")
	if !ok || reservation.Status != state.ReservationConflict {
		t.Fatalf("durable conflict reservation missing: %+v", snapshot.Reservations)
	}
	if snapshot.Paused["anchor"] != true {
		t.Fatal("conflict must keep the service operator-paused")
	}
	if _, running := snapshot.Instances["anchor"]; running && snapshot.Instances["anchor"].Phase.Active() {
		t.Fatal("anchor must not have an active instance during conflict")
	}
	foundConflictReceipt := false
	for _, receipt := range snapshot.Receipts {
		if receipt.Kind == "reservation-conflict" && receipt.Service == "anchor" {
			foundConflictReceipt = true
		}
	}
	if !foundConflictReceipt {
		t.Fatal("a reservation-conflict receipt must be persisted")
	}

	// The operator releases the reservation; the service stays paused and the
	// reservation record (and our failed bind) is gone.
	released, err := super3.ReleaseReservation(ctx, "anchor")
	if err != nil {
		t.Fatalf("release reservation: %v", err)
	}
	if !released.Changed || !released.Paused {
		t.Fatalf("unexpected release result: %+v", released)
	}
	snapshot, err = super3.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Reservations) != 0 {
		t.Fatalf("reservation still present after release: %+v", snapshot.Reservations)
	}
	if snapshot.Paused["anchor"] != true {
		t.Fatal("release must not resume the service")
	}

	// Once the external occupant goes away, a new revision may hand the
	// original port to a different service.
	if err := occupier.Close(); err != nil {
		t.Fatal(err)
	}
	handover := graph.Manifest{Version: 1, Revision: 2, Services: map[string]graph.Service{
		"taker": fixtureService("taker", address),
	}}
	if _, err := super3.Apply(ctx, handover); err != nil {
		t.Fatalf("apply handover manifest after reservation release: %v", err)
	}
	taker := awaitServicePhase(t, super3, "taker", string(state.Ready))
	if taker.Endpoint != address {
		t.Fatalf("taker endpoint = %q, want released port %s", taker.Endpoint, address)
	}
	for _, service := range takerViewServices(t, super3) {
		if service.Name == "anchor" {
			t.Fatal("removed anchor must not appear in the new view")
		}
	}
	response, err := http.Get("http://" + address + "/ready")
	if err != nil {
		t.Fatalf("taker serving on released port: %v", err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		t.Fatalf("taker /ready status = %d", response.StatusCode)
	}

	if err := super3.Close(); err != nil {
		t.Fatalf("close third supervisor: %v", err)
	}
	if err := store3.Close(); err != nil {
		t.Fatalf("close third store: %v", err)
	}
}

func takerViewServices(t *testing.T, super *Supervisor) []ServiceView {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	view, err := super.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return view.Services
}

// TestReleaseReservationIsIdempotentAndUnknownServiceRejected checks the
// operator action edge cases.
func TestReleaseReservationIsIdempotentAndUnknownServiceRejected(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	address := freeLoopbackAddr(t)
	manifest := reservationManifest(1, address, nil)
	super, _ := startReservationSupervisor(t, dir, &manifest)
	awaitServicePhase(t, super, "anchor", string(state.Ready))
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	if _, err := super.ReleaseReservation(ctx, "anchor"); err != nil {
		t.Fatalf("release without reservation should be a no-op success: %v", err)
	}
	if _, err := super.ReleaseReservation(ctx, "ghost"); err == nil {
		t.Fatal("release for unknown service must fail")
	}
	if _, err := super.PauseWithOptions(ctx, "anchor", PauseOptions{KeepPort: true}); err != nil {
		t.Fatal(err)
	}
	awaitServicePhase(t, super, "anchor", "reserved")
	if _, err := super.ReleaseReservation(ctx, "anchor"); err != nil {
		t.Fatalf("release held reservation: %v", err)
	}
	result, err := super.ReleaseReservation(ctx, "anchor")
	if err != nil || result.Changed {
		t.Fatalf("second release must be idempotent unchanged: %+v err=%v", result, err)
	}
	if _, err := super.ReleaseReservationByID(ctx, 999999); err == nil {
		t.Fatal("release by unknown id must fail")
	}
}
