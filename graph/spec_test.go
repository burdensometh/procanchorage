package graph

import "testing"

func toleranceManifest(tolerance int) Manifest {
	return Manifest{Version: 1, Revision: 1, Services: map[string]Service{
		"a": {Command: []string{"/bin/true"}, Probe: Probe{ToleranceMS: tolerance}},
	}}
}

func TestToleranceDefaultsToDisabledAndNormalizes(t *testing.T) {
	manifest, err := Normalize(toleranceManifest(0))
	if err != nil {
		t.Fatal(err)
	}
	if got := manifest.Services["a"].Probe.ToleranceMS; got != 0 {
		t.Fatalf("tolerance = %d, want zero (disabled)", got)
	}
}

func TestToleranceAcceptsWindow(t *testing.T) {
	manifest, err := Normalize(toleranceManifest(250))
	if err != nil {
		t.Fatal(err)
	}
	if got := manifest.Services["a"].Probe.ToleranceMS; got != 250 {
		t.Fatalf("tolerance = %d, want 250", got)
	}
}

func TestToleranceRejectsOutOfRange(t *testing.T) {
	for _, value := range []int{-1, 1, 9, 60001} {
		if _, err := Normalize(toleranceManifest(value)); err == nil {
			t.Errorf("tolerance %d accepted, want a validation error", value)
		}
	}
	_, err := Normalize(toleranceManifest(5))
	if err == nil || err.Error() != "service a: probe.tolerance_ms must be zero or in [10, 60000] milliseconds" {
		t.Fatalf("unexpected validation error: %v", err)
	}
}
