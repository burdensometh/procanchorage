package state2

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"procanchorage/graph"
	"procanchorage/graph2"
	"procanchorage/state"
)

func v1Fixture(t *testing.T) state.Snapshot {
	t.Helper()
	at := time.Now().UTC()
	manifest, err := graph.Normalize(graph.Manifest{Version: 1, Revision: 2, Services: map[string]graph.Service{
		"root": {Command: []string{"/bin/true"}},
		"leaf": {Command: []string{"/bin/true"}, After: []string{"root"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	snap := state.Empty()
	snap.SetManifest(manifest)
	snap.LastGeneration = 2
	snap.AddLease(state.Lease{ID: 1, Service: "root", Generation: 1, Address: "127.0.0.1:1024", GrantedAt: at})
	snap.Record("child-started", at, state.Instance{
		Service: "root", Generation: 1, Revision: 2, StartedAt: at, Lease: 1, Phase: state.Starting,
		Identity: &state.Identity{PID: 11, StartTicks: 50, BootID: "boot-fixture"},
	})
	snap.Append(state.Receipt{Kind: "supervisor-opened", At: at, Revision: 2, Identity: &state.Identity{PID: 1, StartTicks: 9, BootID: "boot-fixture"}})
	return snap
}

func writeV1(t *testing.T, dir string, snap state.Snapshot) {
	t.Helper()
	store, err := state.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Save(snap); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestMigrateV1BindsBareNamesToDefaultDomain(t *testing.T) {
	old := v1Fixture(t)
	next, err := MigrateV1(old)
	if err != nil {
		t.Fatal(err)
	}
	if !next.MigratedFromV1 || next.Version != Version {
		t.Fatalf("migration marker/version wrong: %+v", next)
	}
	root := graph2.MustRef(graph2.DefaultDomain, "root")
	if _, present := next.Instances[root]; !present {
		t.Fatal("instance not bound to default domain")
	}
	if next.Instances[root].Service.Ref() != root {
		t.Fatalf("instance ref = %+v", next.Instances[root].Service)
	}
	if lease := next.Leases[0]; lease.Service.Ref() != root || lease.ID != 1 || lease.Address != "127.0.0.1:1024" {
		t.Fatalf("lease = %+v", lease)
	}
	// Historical receipts remain present, ordered and still interpretable.
	if len(next.Receipts) != len(old.Receipts) || next.LastSequence != old.LastSequence ||
		next.LastGeneration != old.LastGeneration || next.LastLease != old.LastLease {
		t.Fatal("migration did not preserve counters or receipt history")
	}
	first := next.Receipts[0]
	if first.Service.Ref() != root || first.Identity == nil || first.Identity.PID != 11 {
		t.Fatalf("historical receipt not interpretable: %+v", first)
	}
	// A global supervisor receipt keeps its empty service field.
	if last := next.Receipts[len(next.Receipts)-1]; !last.Service.IsZero() {
		t.Fatalf("global receipt gained a service ref: %+v", last)
	}
	// The migrated manifest maps every v1 service into the default domain.
	if next.Manifest == nil || next.Manifest.Version != 2 {
		t.Fatal("manifest not migrated")
	}
	if leaf, present := next.Manifest.Services["leaf"]; !present || len(leaf.After) != 1 || leaf.After[0] != "root" {
		t.Fatalf("migrated manifest leaf = %+v", leaf)
	}
}

func TestReopenMigratesOnceAndIsIdempotent(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	writeV1(t, dir, v1Fixture(t))

	first, err := OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	opened := first.Snapshot()
	if !opened.MigratedFromV1 {
		t.Fatal("first reopen did not record migration")
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	// Both documents now exist on disk.
	if _, err := os.Stat(filepath.Join(dir, state.Filename)); err != nil {
		t.Fatalf("v1 document missing after migration: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, FilenameV2)); err != nil {
		t.Fatalf("v2 document missing after migration: %v", err)
	}

	// Reopen: the v2 document is authoritative; declarations and receipts are
	// not imported a second time.
	second, err := OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	again := second.Snapshot()
	if again.LastSequence != opened.LastSequence || len(again.Receipts) != len(opened.Receipts) ||
		len(again.Instances) != len(opened.Instances) || len(again.Leases) != len(opened.Leases) {
		t.Fatal("reopen duplicated migrated records")
	}
}

func TestInterruptedMigrationReopensDeterministically(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	writeV1(t, dir, v1Fixture(t))

	// Simulate a crash after the v2 document was installed but before any
	// further mutation: the directory holds both files.
	first, err := OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	opened := first.Snapshot()
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate a crash before the v2 document was installed by removing it;
	// reopening must perform the same translation again.
	if err := os.Remove(filepath.Join(dir, FilenameV2)); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	redone := reopened.Snapshot()
	if graph2.Digest(*redone.Manifest) != graph2.Digest(*opened.Manifest) ||
		redone.LastSequence != opened.LastSequence || len(redone.Receipts) != len(opened.Receipts) {
		t.Fatal("re-migration after interruption diverged from the first migration")
	}
}

func TestMigrationHistoryIsNotReimportedAfterNewReceipts(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	writeV1(t, dir, v1Fixture(t))

	first, err := OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	migrated := first.Snapshot()
	// A later supervisor run appends a new global receipt on top of the
	// migrated history, then closes cleanly.
	migrated.Append(Receipt{Kind: "supervisor-opened", At: time.Now().UTC(), Revision: 2})
	if err := first.Save(migrated); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen: the v2 document is authoritative. The v1 file is still present
	// but must never be imported a second time.
	second, err := OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	again := second.Snapshot()
	if !again.MigratedFromV1 {
		t.Fatal("reopen lost the migration marker")
	}
	if len(again.Receipts) != len(migrated.Receipts) || again.LastSequence != migrated.LastSequence {
		t.Fatalf("reopen changed migrated history: receipts %d->%d seq %d->%d",
			len(migrated.Receipts), len(again.Receipts), migrated.LastSequence, again.LastSequence)
	}
	// The original v1 document remains on disk untouched as an audit record.
	if _, err := os.Stat(filepath.Join(dir, state.Filename)); err != nil {
		t.Fatalf("v1 document not retained: %v", err)
	}
}

func TestV2RoundTripAndInvalidRejection(t *testing.T) {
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
	manifest, err := graph2.Normalize(graph2.Manifest{Version: 2, Revision: 1, Domains: []string{"billing"}, Services: map[string]graph2.Service{
		"api":         {Command: []string{"/bin/true"}},
		"billing/api": {Command: []string{"/bin/true"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	model.SetManifest(manifest)
	model.LastGeneration = 1
	billingAPI := graph2.MustRef("billing", "api")
	model.AddLease(Lease{ID: 1, Service: AsRef(billingAPI), Generation: 1, Address: "127.0.0.1:2048", GrantedAt: at})
	model.Record("child-started", at, Instance{
		Service: AsRef(billingAPI), Generation: 1, Revision: 1, StartedAt: at, Lease: 1, Phase: Starting,
		Identity: &Identity{PID: 22, StartTicks: 70, BootID: "boot-fixture"},
	})
	if err := writer.Save(model); err != nil {
		t.Fatal(err)
	}
	snapshot, err := Read(dir)
	if err != nil || snapshot.Receipts[0].Service.Ref() != billingAPI {
		t.Fatalf("read = %+v, error = %v", snapshot, err)
	}
	if owner, ok := snapshot.CurrentOwner("127.0.0.1:2048"); !ok || owner.Service.Ref() != billingAPI {
		t.Fatalf("owner = %+v", owner)
	}
	if info, err := os.Stat(filepath.Join(dir, FilenameV2)); err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("v2 file permissions: %v", err)
	}
}

func TestHistoryQueryUnderstandsLegacyReceipts(t *testing.T) {
	next, err := MigrateV1(v1Fixture(t))
	if err != nil {
		t.Fatal(err)
	}
	root := graph2.MustRef(graph2.DefaultDomain, "root")
	page := next.History(HistoryQuery{Service: root, Limit: 10})
	if len(page.Receipts) != 1 || page.Receipts[0].Service.Ref() != root {
		t.Fatalf("legacy receipts not queryable by domain ref: %+v", page)
	}
	other := graph2.MustRef(graph2.DefaultDomain, "absent")
	if page := next.History(HistoryQuery{Service: other, Limit: 10}); len(page.Receipts) != 0 {
		t.Fatalf("unexpected receipts for absent service: %+v", page)
	}
}
