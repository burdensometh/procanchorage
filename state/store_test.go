package state

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"procanchorage/graph"
)

func TestRealWriterRoundTrip(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	writer, err := OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	if other, err := OpenWriter(dir); !errors.Is(err, ErrLocked) {
		if other != nil {
			other.Close()
		}
		t.Fatalf("second writer: %v", err)
	}
	at := time.Now().UTC()
	model := writer.Snapshot()
	manifest, err := graph.Normalize(graph.Manifest{Version: 1, Revision: 1, Services: map[string]graph.Service{
		"a": {Command: []string{"/bin/true"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	model.SetManifest(manifest)
	model.LastGeneration = 1
	model.AddLease(Lease{ID: 1, Service: "a", Generation: 1, Address: "127.0.0.1:1024", GrantedAt: at})
	model.Record("child-started", at, Instance{
		Service: "a", Generation: 1, Revision: 1, StartedAt: at, Lease: 1, Phase: Starting,
		Identity: &Identity{PID: 123, StartTicks: 50, BootID: "controlled-unit-fixture"},
	})
	if err := writer.Save(model); err != nil {
		t.Fatal(err)
	}
	snapshot, err := Read(dir)
	if err != nil || snapshot.Receipts[0].Kind != "child-started" || snapshot.ManifestDigest != model.ManifestDigest {
		t.Fatalf("read = %+v, error = %v", snapshot, err)
	}
	if lease, ok := snapshot.CurrentOwner("127.0.0.1:1024"); !ok || lease.ID != 1 {
		t.Fatalf("owner = %+v, present = %t", lease, ok)
	}
	snapshot.LastGeneration = 0
	if err := writer.Save(snapshot); err == nil {
		t.Fatal("writer accepted an invalid generation")
	}
	again, err := Read(dir)
	if err != nil || again.LastSequence != 1 || again.LastGeneration != 1 {
		t.Fatalf("previous atomic state changed: %+v, %v", again, err)
	}
	info, err := os.Stat(filepath.Join(dir, Filename))
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("state permissions: %v, %v", info, err)
	}
}

func TestHistoryCursorAndTruncation(t *testing.T) {
	model := Empty()
	for i := range HistoryLimit + 20 {
		name := "a"
		if i%2 == 0 {
			name = "b"
		}
		model.Append(Receipt{Kind: "health-sampled", Service: name, At: time.Now()})
	}
	page := model.History(HistoryQuery{Service: "a", Limit: 2})
	if !page.Truncated || !page.More || page.FirstAvailable != 21 || page.Next != 24 {
		t.Fatalf("unexpected first page: %+v", page)
	}
	next := model.History(HistoryQuery{Service: "a", After: page.Next, Limit: 2})
	if next.Truncated || next.Receipts[0].Seq != 26 || next.Next != 28 {
		t.Fatalf("unexpected next page: %+v", next)
	}
}

func TestDecodeRejectsExtraTruncatedOrInconsistentState(t *testing.T) {
	empty := `{"version":1,"paused":{},"instances":{},"listeners":[],"receipts":[],"last_sequence":0,"last_generation":0,"last_lease":0}`
	if _, err := Decode(strings.NewReader(empty)); err != nil {
		t.Fatal(err)
	}
	for _, text := range []string{empty + "{}", empty[:30], strings.Replace(empty, "\"version\":1", "\"version\":5", 1)} {
		if _, err := Decode(strings.NewReader(text)); err == nil {
			t.Fatalf("accepted invalid v1 data: %s", text)
		}
	}
}

func BenchmarkCurrentOwnerWithRetiredListeners(b *testing.B) {
	model := Empty()
	at := time.Now()
	model.AddLease(Lease{ID: 1, Service: "active", Generation: 1, Address: "127.0.0.1:8000", GrantedAt: at})
	for i := 2; i <= 1000; i++ {
		model.AddLease(Lease{
			ID: uint64(i), Generation: uint64(i), Service: "history",
			Address: fmt.Sprintf("127.0.0.1:%d", 8000+i), GrantedAt: at, RetiredAt: Time(at),
		})
	}
	for b.Loop() {
		lease, present := model.CurrentOwner("127.0.0.1:8000")
		if !present || lease.ID != 1 {
			b.Fatal("incorrect live owner")
		}
	}
}

func TestPreviewReceiptSurvivesDecodeAndAnswersReplay(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	writer, err := OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	at := time.Now().UTC()
	manifest, err := graph.Normalize(graph.Manifest{Version: 1, Revision: 2, Services: map[string]graph.Service{
		"a": {Command: []string{"/bin/true"}, Disabled: true},
	}})
	if err != nil {
		t.Fatal(err)
	}
	model := writer.Snapshot()
	model.SetManifest(manifest)
	topology, err := graph.Build(manifest)
	if err != nil {
		t.Fatal(err)
	}
	plan := graph.Plan{From: 1, To: 2, Preview: graph.PreviewCredential(nil, topology)}
	stored := graph.ClonePlan(plan)
	model.Append(Receipt{Kind: "manifest-applied", At: at, Revision: 2, Preview: stored.Preview, Plan: &stored})
	if err := writer.Save(model); err != nil {
		t.Fatal(err)
	}
	reloaded, err := Read(dir)
	if err != nil {
		t.Fatal(err)
	}
	receipt, present := reloaded.AppliedPreview(stored.Preview)
	if !present || receipt.Plan == nil || receipt.Plan.Preview != stored.Preview {
		t.Fatalf("persisted preview = %+v, present=%t", receipt, present)
	}
	// A receipt with a credential but without its plan is malformed.
	corrupted := reloaded.Clone()
	corrupted.Receipts[len(corrupted.Receipts)-1].Plan = nil
	if err := corrupted.Validate(); err == nil {
		t.Fatal("validated a preview receipt without its plan")
	}
}
