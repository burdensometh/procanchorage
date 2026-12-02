package state

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"procanchorage/graph"
)

func reservationFixtureManifest(t *testing.T) graph.Manifest {
	t.Helper()
	manifest, err := graph.Normalize(graph.Manifest{
		Version:  1,
		Revision: 1,
		Services: map[string]graph.Service{
			"anchor": {
				Command:        []string{"/bin/true"},
				Listen:         "127.0.0.1:19090",
				ReserveOnPause: true,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return manifest
}

func TestReservationRoundTripAndValidation(t *testing.T) {
	model := Empty()
	manifest := reservationFixtureManifest(t)
	model.SetManifest(manifest)
	at := time.Now().UTC()
	model.Paused["anchor"] = true
	model.AddReservation(Reservation{
		ID: 1, Service: "anchor", Address: "127.0.0.1:19090",
		Status: ReservationHeld, CreatedAt: at, UpdatedAt: at,
	})
	model.Append(Receipt{Kind: "reservation-held", Service: "anchor", Reservation: 1, At: at})
	if err := model.Validate(); err != nil {
		t.Fatalf("valid reservation snapshot rejected: %v", err)
	}

	dir := filepath.Join(t.TempDir(), "private")
	writer, err := OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.Save(model); err != nil {
		t.Fatalf("save reservation snapshot: %v", err)
	}
	read, err := Read(dir)
	if err != nil {
		t.Fatalf("read reservation snapshot: %v", err)
	}
	if len(read.Reservations) != 1 || read.Reservations[0].Status != ReservationHeld ||
		read.LastReservation != 1 || read.Receipts[0].Reservation != 1 {
		t.Fatalf("reservation round trip mismatch: %+v receipts=%+v", read.Reservations, read.Receipts)
	}
	if _, ok := read.ReservationByService("anchor"); !ok {
		t.Fatal("ReservationByService lookup failed")
	}
	if !read.RemoveReservation(1) || read.RemoveReservation(1) {
		t.Fatal("RemoveReservation should report exactly one removal")
	}
}

func TestReservationValidationRejectsInconsistentRecords(t *testing.T) {
	manifest := reservationFixtureManifest(t)
	base := func() Snapshot {
		model := Empty()
		model.SetManifest(manifest)
		model.Paused["anchor"] = true
		at := time.Now().UTC()
		model.AddReservation(Reservation{
			ID: 1, Service: "anchor", Address: "127.0.0.1:19090",
			Status: ReservationHeld, CreatedAt: at, UpdatedAt: at,
		})
		return model
	}

	cases := map[string]func(*Snapshot){
		"unknown status": func(s *Snapshot) {
			s.Reservations[0].Status = ReservationStatus("bogus")
		},
		"ephemeral address": func(s *Snapshot) {
			s.Reservations[0].Address = "127.0.0.1:0"
		},
		"address mismatches manifest": func(s *Snapshot) {
			s.Reservations[0].Address = "127.0.0.1:19999"
		},
		"unknown service": func(s *Snapshot) {
			s.Reservations[0].Service = "ghost"
		},
		"duplicate service": func(s *Snapshot) {
			at := time.Now().UTC()
			s.LastReservation = 2
			s.Reservations = append(s.Reservations, Reservation{
				ID: 2, Service: "anchor", Address: "127.0.0.1:19091",
				Status: ReservationRequested, CreatedAt: at, UpdatedAt: at,
			})
		},
		"duplicate address": func(s *Snapshot) {
			at := time.Now().UTC()
			s.LastReservation = 2
			s.Reservations = append(s.Reservations, Reservation{
				ID: 2, Service: "other", Address: "127.0.0.1:19090",
				Status: ReservationRequested, CreatedAt: at, UpdatedAt: at,
			})
			// "other" is not in the manifest; drop the manifest cross-check by
			// using a manifest that also declares other on the same address is
			// impossible (Normalize forbids it), so instead detach manifest.
			s.Manifest = nil
			s.ManifestDigest = ""
			s.Paused = map[string]bool{}
		},
		"live lease shares reserved address": func(s *Snapshot) {
			at := time.Now().UTC()
			s.AddLease(Lease{ID: 1, Service: "anchor", Generation: 1, Address: "127.0.0.1:19090", GrantedAt: at})
			s.Instances["anchor"] = Instance{
				Service: "anchor", Generation: 1, Revision: 1, StartedAt: at,
				Lease: 1, Phase: Ready, ReadyAt: &at, Health: &Health{Code: "ready"},
				Identity: &Identity{PID: 1, StartTicks: 1, BootID: "b"},
			}
			s.LastGeneration = 1
		},
		"receipt references unknown reservation": func(s *Snapshot) {
			s.Append(Receipt{Kind: "reservation-held", Service: "anchor", Reservation: 42, At: time.Now().UTC()})
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			model := base()
			mutate(&model)
			if err := model.Validate(); err == nil {
				t.Fatalf("%s: validation accepted inconsistent snapshot", name)
			}
		})
	}
}

func TestOldStateDocumentWithoutReservationsStillDecodes(t *testing.T) {
	old := `{"version":1,"paused":{},"instances":{},"listeners":[],"receipts":[],"last_sequence":0,"last_generation":0,"last_lease":0}`
	snapshot, err := Decode(strings.NewReader(old))
	if err != nil {
		t.Fatalf("legacy document without reservations must decode: %v", err)
	}
	if len(snapshot.Reservations) != 0 || snapshot.LastReservation != 0 {
		t.Fatalf("unexpected reservation defaults: %+v", snapshot.Reservations)
	}
}
