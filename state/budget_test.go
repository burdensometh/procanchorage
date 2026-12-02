package state

import (
	"testing"
	"time"

	"procanchorage/graph"
)

func graphNormalizeBudgetManifest(limit, windowMS int) (graph.Manifest, error) {
	return graph.Normalize(graph.Manifest{Version: 1, Revision: 1, Services: map[string]graph.Service{
		"svc": {
			Command: []string{"/bin/true"},
			Restart: graph.Restart{
				BaseMS: 50, MaximumMS: 200,
				Budget: &graph.RestartBudget{Limit: limit, WindowMS: windowMS},
			},
		},
	}})
}

func TestRestartLedgerRollingWindowAndIdempotentCharges(t *testing.T) {
	base := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	ledger := RestartLedger{Limit: 2, WindowMS: 1000, Charges: []RestartCharge{}}

	available, releaseAt := ledger.Available(base)
	if !available || !releaseAt.IsZero() {
		t.Fatalf("empty ledger should admit restarts: available=%t release=%v", available, releaseAt)
	}
	if !ledger.Charge(1, base) || !ledger.Charge(2, base.Add(100*time.Millisecond)) {
		t.Fatal("the first two charges must be recorded")
	}
	// Reprocessing the same generation must not deduct the budget twice.
	if ledger.Charge(1, base.Add(200*time.Millisecond)) || ledger.Charge(2, base.Add(300*time.Millisecond)) {
		t.Fatal("duplicate charges for an already-charged generation must be rejected")
	}
	if got := ledger.Used(base.Add(400 * time.Millisecond)); got != 2 {
		t.Fatalf("used = %d, want 2", got)
	}
	available, releaseAt = ledger.Available(base.Add(400 * time.Millisecond))
	if available {
		t.Fatal("budget must be exhausted with two charges inside the window")
	}
	wantRelease := base.Add(time.Second)
	if !releaseAt.Equal(wantRelease) {
		t.Fatalf("earliest release = %v, want %v", releaseAt, wantRelease)
	}
	// Exactly at the release time the oldest charge ages out and frees a slot.
	available, _ = ledger.Available(wantRelease)
	if !available {
		t.Fatal("a slot must open when the oldest charge reaches the window boundary")
	}
	if got := ledger.Used(wantRelease); got != 1 {
		t.Fatalf("used after window rollover = %d, want 1", got)
	}
	if !ledger.Charge(3, wantRelease) {
		t.Fatal("the freed slot must accept a new generation charge")
	}
	available, _ = ledger.Available(wantRelease)
	if available {
		t.Fatal("the ledger must be full again after the new charge")
	}
}

func TestRestartLedgerPrunesExpiredChargesBeforeJudging(t *testing.T) {
	base := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	ledger := RestartLedger{Limit: 1, WindowMS: 500, Charges: []RestartCharge{
		{Generation: 1, At: base},
		{Generation: 2, At: base.Add(600 * time.Millisecond)},
	}}
	if available, _ := ledger.Available(base.Add(1200 * time.Millisecond)); !available {
		t.Fatal("both charges should have aged out of the rolling window")
	}
	// Read-only availability never mutates the durable ledger; the next charge
	// admission prunes the aged entries before recording the new generation.
	if !ledger.Charge(3, base.Add(1200*time.Millisecond)) {
		t.Fatal("a new generation must be admitted once the window frees")
	}
	if len(ledger.Charges) != 1 || ledger.Charges[0].Generation != 3 {
		t.Fatalf("stale charges should be pruned on admission, got %+v", ledger.Charges)
	}
}

func TestRestartLedgerChargeIsIdempotentPerGeneration(t *testing.T) {
	base := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	ledger := RestartLedger{Limit: 3, WindowMS: 1000, Charges: []RestartCharge{}}
	// Simulate a supervisor that charges once, then reprocesses the same
	// generation exit repeatedly (for example after a crash and reopen).
	if !ledger.Charge(7, base.Add(10*time.Millisecond)) {
		t.Fatal("the first charge for a generation must be recorded")
	}
	for _, at := range []time.Time{base.Add(20 * time.Millisecond), base.Add(30 * time.Millisecond), base.Add(40 * time.Millisecond)} {
		if ledger.Charge(7, at) {
			t.Fatal("reprocessing the same generation exit must not deduct again")
		}
	}
	if len(ledger.Charges) != 1 || ledger.Charges[0].Generation != 7 {
		t.Fatalf("a reprocessed exit must leave exactly one charge: %+v", ledger.Charges)
	}
	// A later generation is a distinct event and gets its own charge.
	if !ledger.Charge(8, base.Add(50*time.Millisecond)) {
		t.Fatal("a new generation must be charged independently")
	}
	if len(ledger.Charges) != 2 {
		t.Fatalf("two distinct generations must leave two charges: %+v", ledger.Charges)
	}
}

func TestSnapshotValidatesLedgerAgainstManifest(t *testing.T) {
	at := time.Now().UTC()
	model := Empty()
	manifest, err := graphNormalizeBudgetManifest(2, 1000)
	if err != nil {
		t.Fatal(err)
	}
	model.SetManifest(manifest)
	model.LastGeneration = 2
	model.AddLease(Lease{ID: 1, Service: "svc", Generation: 1, Address: "127.0.0.1:1024", GrantedAt: at})
	model.Record("child-started", at, Instance{
		Service: "svc", Generation: 1, Revision: 1, StartedAt: at, Lease: 1, Phase: Starting,
		Identity: &Identity{PID: 123, StartTicks: 50, BootID: "controlled-unit-fixture"},
	})
	model.Ledgers["svc"] = RestartLedger{
		Limit: 2, WindowMS: 1000,
		Charges: []RestartCharge{{Generation: 1, At: at}},
	}
	if err := model.Validate(); err != nil {
		t.Fatalf("valid ledger rejected: %v", err)
	}
	bad := model.Clone()
	bad.Ledgers["svc"] = RestartLedger{Limit: 3, WindowMS: 1000, Charges: nil}
	if err := bad.Validate(); err == nil {
		t.Fatal("ledger whose limit disagrees with the manifest must be rejected")
	}
	bad = model.Clone()
	bad.Ledgers["svc"] = RestartLedger{
		Limit: 2, WindowMS: 1000,
		Charges: []RestartCharge{{Generation: 1, At: at}, {Generation: 2, At: at}, {Generation: 3, At: at}},
	}
	if err := bad.Validate(); err == nil {
		t.Fatal("ledger carrying more charges than its limit must be rejected")
	}
	bad = model.Clone()
	bad.Ledgers["ghost"] = model.Ledgers["svc"]
	if err := bad.Validate(); err == nil {
		t.Fatal("ledger for an undeclared service must be rejected")
	}
}
