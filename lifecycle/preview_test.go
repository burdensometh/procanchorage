package lifecycle

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"procanchorage/graph"
	"procanchorage/state"
)

// previewManifest builds a manifest whose services are disabled so plan and
// apply change state without spawning children during the test.
func previewManifest(t *testing.T, revision uint64, command string) graph.Manifest {
	t.Helper()
	program, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	_ = program
	return graph.Manifest{Version: 1, Revision: revision, Services: map[string]graph.Service{
		"a": {Command: []string{command}, Disabled: true},
		"b": {Command: []string{command}, Disabled: true, After: []string{"a"}},
	}}
}

func openPreviewSupervisor(t *testing.T, dir string, initial *graph.Manifest) (*Supervisor, *state.Store) {
	t.Helper()
	store, err := state.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	super, err := Start(context.Background(), store, initial, Options{Limits: Limits{Tick: 50 * time.Millisecond}})
	if err != nil {
		store.Close()
		t.Fatal(err)
	}
	return super, store
}

func appliedPreviews(snapshot state.Snapshot) int {
	count := 0
	for _, receipt := range snapshot.Receipts {
		if receipt.Kind == "manifest-applied" && receipt.Preview != "" {
			count++
		}
	}
	return count
}

func TestPreviewCredentialBindsCurrentAndTarget(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	base := previewManifest(t, 1, "/bin/true")
	next := previewManifest(t, 2, "/bin/true")
	super, store := openPreviewSupervisor(t, dir, &base)
	defer store.Close()
	defer super.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	preview, err := super.Plan(ctx, next, "")
	if err != nil {
		t.Fatal(err)
	}
	if !graph.ValidPreview(preview.Preview) || preview.From != 1 || preview.To != 2 {
		t.Fatalf("plan = %+v", preview)
	}
	// A credential must be usable only for the exact preview it was issued for.
	if _, err := super.Plan(ctx, next, preview.Preview); err != nil {
		t.Fatalf("matching preview rejected: %v", err)
	}
	other := previewManifest(t, 3, "/bin/true")
	if _, err := super.Plan(ctx, other, preview.Preview); !isPreviewConflict(err) {
		t.Fatalf("mismatched preview accepted: %v", err)
	}

	if _, err := super.Apply(ctx, next, preview.Preview); err != nil {
		t.Fatal(err)
	}
	snapshot, err := super.Snapshot(ctx)
	if err != nil || appliedPreviews(snapshot) != 1 || snapshot.Receipts[len(snapshot.Receipts)-1].Plan == nil {
		t.Fatalf("apply snapshot = %+v, %v", snapshot, err)
	}
}

func isPreviewConflict(err error) bool {
	var problem *Problem
	return errors.As(err, &problem) && problem.Kind == "preview-conflict"
}

func TestPreviewReplayAfterSuccessReturnsOriginalPlanOnce(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	base := previewManifest(t, 1, "/bin/true")
	next := previewManifest(t, 2, "/bin/true")
	super, store := openPreviewSupervisor(t, dir, &base)
	defer store.Close()
	defer super.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	preview, err := super.Plan(ctx, next, "")
	if err != nil {
		t.Fatal(err)
	}
	first, err := super.Apply(ctx, next, preview.Preview)
	if err != nil {
		t.Fatal(err)
	}
	second, err := super.Apply(ctx, next, preview.Preview)
	if err != nil {
		t.Fatalf("replay rejected: %v", err)
	}
	if first.From != second.From || first.To != second.To || first.Preview != second.Preview {
		t.Fatalf("replay returned a different plan: %+v vs %+v", first, second)
	}
	snapshot, err := super.Snapshot(ctx)
	if err != nil || appliedPreviews(snapshot) != 1 {
		t.Fatalf("replay left %d change receipts: %v", appliedPreviews(snapshot), err)
	}
	last := snapshot.Receipts[len(snapshot.Receipts)-1]
	if last.Kind != "manifest-applied" || last.Preview != preview.Preview {
		t.Fatalf("unexpected last receipt: %+v", last)
	}
}

func TestPreviewRejectsStaleCurrentWithoutTouchingState(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	base := previewManifest(t, 1, "/bin/true")
	next := previewManifest(t, 2, "/bin/true")
	super, store := openPreviewSupervisor(t, dir, &base)
	defer store.Close()
	defer super.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	preview, err := super.Plan(ctx, next, "")
	if err != nil {
		t.Fatal(err)
	}
	// A second revision is committed without the credential, moving the current manifest.
	if _, err := super.Apply(ctx, next, ""); err != nil {
		t.Fatal(err)
	}
	before, err := super.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := super.Apply(ctx, next, preview.Preview); !isPreviewConflict(err) {
		t.Fatalf("stale credential accepted: %v", err)
	}
	after, err := super.Snapshot(ctx)
	if err != nil || after.LastSequence != before.LastSequence || after.ManifestDigest != before.ManifestDigest {
		t.Fatalf("rejected apply mutated state: %+v, %v", after, err)
	}
}

func TestPreviewRejectsChangedTargetWithoutTouchingState(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	base := previewManifest(t, 1, "/bin/true")
	target := previewManifest(t, 2, "/bin/true")
	changed := previewManifest(t, 2, "/bin/false")
	super, store := openPreviewSupervisor(t, dir, &base)
	defer store.Close()
	defer super.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	preview, err := super.Plan(ctx, target, "")
	if err != nil {
		t.Fatal(err)
	}
	// The current revision is untouched, but the submitted target at the same
	// revision carries different contents, so the credential must not match.
	before, err := super.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := super.Apply(ctx, changed, preview.Preview); !isPreviewConflict(err) {
		t.Fatalf("credential for changed target accepted: %v", err)
	}
	after, err := super.Snapshot(ctx)
	if err != nil || after.LastSequence != before.LastSequence {
		t.Fatalf("rejected apply mutated state: %+v, %v", after, err)
	}
}

func TestPreviewReplayRejectsWhenTargetIsNoLongerCurrent(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	base := previewManifest(t, 1, "/bin/true")
	next := previewManifest(t, 2, "/bin/true")
	later := previewManifest(t, 3, "/bin/true")
	super, store := openPreviewSupervisor(t, dir, &base)
	defer store.Close()
	defer super.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	preview, err := super.Plan(ctx, next, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := super.Apply(ctx, next, preview.Preview); err != nil {
		t.Fatal(err)
	}
	if _, err := super.Apply(ctx, later, ""); err != nil {
		t.Fatal(err)
	}
	before, err := super.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := super.Apply(ctx, next, preview.Preview); !isPreviewConflict(err) {
		t.Fatalf("replay after a later revision accepted: %v", err)
	}
	after, err := super.Snapshot(ctx)
	if err != nil || after.LastSequence != before.LastSequence || appliedPreviews(after) != 1 {
		t.Fatalf("rejected replay mutated state: %+v, %v", after, err)
	}
}

func TestPreviewSurvivesCleanRestart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	base := previewManifest(t, 1, "/bin/true")
	next := previewManifest(t, 2, "/bin/true")
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	first, firstStore := openPreviewSupervisor(t, dir, &base)
	preview, err := first.Plan(ctx, next, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if err := firstStore.Close(); err != nil {
		t.Fatal(err)
	}

	second, secondStore := openPreviewSupervisor(t, dir, nil)
	defer secondStore.Close()
	defer second.Close()
	if _, err := second.Apply(ctx, next, preview.Preview); err != nil {
		t.Fatalf("credential issued before restart rejected: %v", err)
	}
	snapshot, err := second.Snapshot(ctx)
	if err != nil || appliedPreviews(snapshot) != 1 {
		t.Fatalf("restart apply: %+v, %v", snapshot, err)
	}
}

func TestApplyWithoutCredentialStillWorks(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	base := previewManifest(t, 1, "/bin/true")
	next := previewManifest(t, 2, "/bin/true")
	super, store := openPreviewSupervisor(t, dir, &base)
	defer store.Close()
	defer super.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	plan, err := super.Apply(ctx, next, "")
	if err != nil || plan.From != 1 || plan.To != 2 {
		t.Fatalf("credential-less apply = %+v, %v", plan, err)
	}
	snapshot, err := super.Snapshot(ctx)
	if err != nil || appliedPreviews(snapshot) != 0 {
		t.Fatalf("credential-less apply recorded a preview: %+v, %v", snapshot, err)
	}
}
