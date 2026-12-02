package state

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"procanchorage/graph"
)

func seededSnapshot(t *testing.T) Snapshot {
	t.Helper()
	manifest, err := graph.Normalize(graph.Manifest{
		Version: 1, Revision: 1,
		Services: map[string]graph.Service{"a": {Command: []string{"/bin/true"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC().Truncate(time.Microsecond)
	model := Empty()
	model.SetManifest(manifest)
	model.LastGeneration, model.LastLease = 1, 1
	model.Instances["a"] = Instance{
		Service: "a", Generation: 1, Revision: 1, Lease: 1, StartedAt: at, Phase: Ready,
		Identity: &Identity{PID: 42, StartTicks: 100, BootID: "test-boot"},
		ReadyAt:  Time(at),
		Health:   &Health{At: at, Code: "ready"},
	}
	model.AddLease(Lease{ID: 1, Service: "a", Generation: 1, Address: "127.0.0.1:1024", GrantedAt: at})
	model.Append(Receipt{Kind: "child-ready", At: at, Service: "a", Generation: 1})
	return model
}

func TestReadinessEvidenceSurvivesReceiptEvictionAndRestart(t *testing.T) {
	model := seededSnapshot(t)
	instance := model.Instances["a"]
	success := Health{At: time.Now().UTC(), Code: "ready", HTTPCode: 204}
	failure := Health{At: time.Now().UTC().Add(time.Second), Code: "service-refused", HTTPCode: 503}
	if err := model.ObserveReady(instance, success); err != nil {
		t.Fatal(err)
	}
	if _, err := model.RevokeReady(instance, failure, failure.At, "health-lost: service-refused"); err != nil {
		t.Fatal(err)
	}
	// Push every receipt out of the bounded history.
	for range HistoryLimit + 20 {
		model.Append(Receipt{Kind: "health-sampled", At: failure.At, Service: "a", Generation: 1})
	}
	if model.Receipts[0].Seq <= 2 {
		t.Fatalf("receipts were not evicted: first=%d", model.Receipts[0].Seq)
	}
	instance.Phase = Exited
	instance.FinishedAt = Time(failure.At)
	model.Instances["a"] = instance
	model.RetireLease(1, 1, failure.At)

	report, present := Inspect(model, "a", 1, time.Now())
	if !present || report.Readiness == nil || !report.Readiness.Revoked() {
		t.Fatalf("revocation lost: present=%t readiness=%+v", present, report.Readiness)
	}
	if report.Readiness.LastSuccess.At != success.At || report.Readiness.FirstFailure.At != failure.At {
		t.Fatalf("wrong probe pair: %+v", report.Readiness)
	}
	if report.View.Readiness == nil || !report.View.Readiness.Revoked() {
		t.Fatal("generation view lost the durable evidence")
	}

	// A later success for a successor generation must not fill the old evidence.
	successor := Instance{
		Service: "a", Generation: 2, Revision: 1, Lease: 2, StartedAt: failure.At, Phase: Ready,
		ReadyAt: Time(failure.At), Health: &Health{At: failure.At, Code: "ready"},
		Identity: &Identity{PID: 43, StartTicks: 200, BootID: "test-boot"},
	}
	model.LastGeneration, model.LastLease = 2, 2
	model.Instances["a"] = successor
	model.AddLease(Lease{ID: 2, Service: "a", Generation: 2, Address: "127.0.0.1:2048", GrantedAt: failure.At})
	if err := model.ObserveReady(successor, Health{At: failure.At.Add(time.Second), Code: "ready"}); err != nil {
		t.Fatal(err)
	}
	older, present := Inspect(model, "a", 1, time.Now())
	if !present || older.Readiness == nil || !older.Readiness.Revoked() ||
		older.Readiness.LastSuccess == nil || older.Readiness.LastSuccess.At != success.At ||
		older.Readiness.FirstFailure.At != failure.At {
		t.Fatalf("successor filled the old generation: present=%t readiness=%+v", present, older.Readiness)
	}
	newer, present := Inspect(model, "a", 2, time.Now())
	if !present || newer.Readiness == nil || newer.Readiness.Revoked() ||
		newer.Readiness.LastSuccess == nil || newer.Readiness.FirstFailure != nil {
		t.Fatalf("successor evidence is wrong: present=%t readiness=%+v", present, newer.Readiness)
	}
	if err := model.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	// Round-trip through the durable document.
	directory := filepath.Join(t.TempDir(), "private")
	writer, err := OpenWriter(directory)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	if err := writer.Save(model); err != nil {
		t.Fatal(err)
	}
	reread, err := Read(directory)
	if err != nil {
		t.Fatal(err)
	}
	again, present := Inspect(reread, "a", 1, time.Now())
	if !present || again.Readiness == nil || !again.Readiness.Revoked() ||
		again.Readiness.FirstFailure.Code != "service-refused" {
		t.Fatalf("evidence did not survive the document: present=%t readiness=%+v", present, again.Readiness)
	}
}

func TestRevocationRejectsIncompleteEvidence(t *testing.T) {
	for name, evidence := range map[string]*ReadinessEvidence{
		"revoked without probes": {RevokedAt: Time(time.Now())},
		"missing success":        {FirstFailure: &Health{At: time.Now(), Code: "timeout"}, RevokedAt: Time(time.Now())},
		"positive failure": {
			LastSuccess:  &Health{At: time.Now(), Code: "ready"},
			FirstFailure: &Health{At: time.Now(), Code: "ready"},
			RevokedAt:    Time(time.Now()),
		},
	} {
		model := seededSnapshot(t)
		model.Leases[0].Evidence = evidence
		if err := model.Validate(); err == nil || !strings.Contains(err.Error(), "readiness") {
			t.Fatalf("%s: accepted %+v, error = %v", name, evidence, err)
		}
	}
}
