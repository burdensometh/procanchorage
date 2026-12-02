package state

import (
	"path/filepath"
	"testing"
	"time"

	"procanchorage/graph"
)

func groupedSnapshot(t *testing.T) Snapshot {
	t.Helper()
	manifest, err := graph.Normalize(graph.Manifest{Version: 1, Revision: 1, Services: map[string]graph.Service{
		"web": {
			Command: []string{"/bin/true"},
			Listen:  "127.0.0.1:0",
			ListenGroup: &graph.ListenGroup{Name: "web", Endpoints: []graph.Endpoint{
				{Name: "primary", Listen: "127.0.0.1:0"},
				{Name: "admin", Listen: "127.0.0.1:0"},
			}},
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	at := time.Unix(100, 0).UTC()
	snap := Empty()
	snap.SetManifest(manifest)
	snap.LastGeneration = 1
	snap.AddLease(Lease{ID: 1, Service: "web", Generation: 1, Address: "127.0.0.1:7001", GrantedAt: at, Endpoint: "primary", Group: "web", Primary: true})
	snap.AddLease(Lease{ID: 2, Service: "web", Generation: 1, Address: "127.0.0.1:7002", GrantedAt: at, Endpoint: "admin", Group: "web"})
	snap.Record("child-started", at, Instance{
		Service: "web", Generation: 1, Revision: 1, StartedAt: at, Phase: Starting, Lease: 1, Leases: []uint64{1, 2},
		Identity: &Identity{PID: 1, StartTicks: 1, BootID: "b"},
		Endpoints: []ReceiptEndpoint{
			{Name: "primary", Lease: 1, Address: "127.0.0.1:7001", Primary: true},
			{Name: "admin", Lease: 2, Address: "127.0.0.1:7002"},
		},
	})
	return snap
}

func TestGroupedSnapshotValidates(t *testing.T) {
	snap := groupedSnapshot(t)
	if err := snap.Validate(); err != nil {
		t.Fatalf("grouped snapshot rejected: %v", err)
	}
	if got := snap.LiveLeasesFor("web", 1); len(got) != 2 {
		t.Fatalf("live leases = %+v", got)
	}
	instance := snap.Instances["web"]
	if ids := instance.LeaseIDs(); len(ids) != 2 || ids[0] != 1 || ids[1] != 2 {
		t.Fatalf("instance lease ids = %v", ids)
	}
}

func TestGroupedRetirementIsAllOrNothing(t *testing.T) {
	snap := groupedSnapshot(t)
	if err := snap.RetireLeases([]uint64{1, 99}, 1, time.Unix(200, 0).UTC()); err == nil {
		t.Fatal("retired a group with a missing lease")
	}
	for _, lease := range snap.Leases {
		if lease.RetiredAt != nil {
			t.Fatalf("partial retirement occurred: %+v", lease)
		}
	}
	if err := snap.RetireLeases([]uint64{1, 2}, 1, time.Unix(200, 0).UTC()); err != nil {
		t.Fatal(err)
	}
	for _, lease := range snap.Leases {
		if lease.RetiredAt == nil {
			t.Fatalf("lease %d not retired", lease.ID)
		}
	}
}

func TestGroupedValidationRejectsInconsistency(t *testing.T) {
	snap := groupedSnapshot(t)
	snap.Instances["web"] = func() Instance {
		instance := snap.Instances["web"]
		instance.Leases = []uint64{2, 1}
		return instance
	}()
	if err := snap.Validate(); err == nil {
		t.Fatal("accepted a grouped lease list out of manifest order")
	}
}

func TestGenerationEndpointsSurviveColdReopen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	writer, err := OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.Save(groupedSnapshot(t)); err != nil {
		t.Fatal(err)
	}
	writer.Close()

	// Read the persisted document fresh, as a cold reopen or offline inspect
	// would, and confirm the group's members remain distinguishable.
	reopened, err := Read(dir)
	if err != nil {
		t.Fatal(err)
	}
	view, present := Inspect(reopened, "web", 0, time.Now())
	if !present {
		t.Fatal("no retained generation")
	}
	endpoints := view.View.Endpoints
	if len(endpoints) != 2 {
		t.Fatalf("endpoints = %+v", endpoints)
	}
	if endpoints[0].Name != "primary" || !endpoints[0].Primary || endpoints[0].Address != "127.0.0.1:7001" {
		t.Fatalf("primary endpoint = %+v", endpoints[0])
	}
	if endpoints[1].Name != "admin" || endpoints[1].Primary || endpoints[1].Address != "127.0.0.1:7002" {
		t.Fatalf("admin endpoint = %+v", endpoints[1])
	}
	if endpoints[0].Group != "web" || !endpoints[0].Declared {
		t.Fatalf("endpoint metadata = %+v", endpoints[0])
	}
}

func TestLegacyGenerationExposesSinglePrimitiveEndpoint(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	snap := Empty()
	manifest, err := graph.Normalize(graph.Manifest{Version: 1, Revision: 1, Services: map[string]graph.Service{
		"a": {Command: []string{"/bin/true"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	snap.SetManifest(manifest)
	snap.LastGeneration = 1
	snap.AddLease(Lease{ID: 1, Service: "a", Generation: 1, Address: "127.0.0.1:1024", GrantedAt: at})
	snap.Record("child-started", at, Instance{
		Service: "a", Generation: 1, Revision: 1, StartedAt: at, Phase: Starting, Lease: 1,
		Identity: &Identity{PID: 1, StartTicks: 1, BootID: "b"},
	})
	view, _ := Inspect(snap, "a", 0, time.Now())
	if len(view.View.Endpoints) != 1 {
		t.Fatalf("endpoints = %+v", view.View.Endpoints)
	}
	endpoint := view.View.Endpoints[0]
	if endpoint.Name != "primary" || endpoint.Group != "" || !endpoint.Primary {
		t.Fatalf("legacy endpoint = %+v", endpoint)
	}
}

func TestListenerQueryDistinguishesEndpointsAndGroups(t *testing.T) {
	snap := groupedSnapshot(t)
	all := snap.Listeners(ListenerQuery{Service: "web"})
	if len(all.Leases) != 2 {
		t.Fatalf("all leases = %+v", all.Leases)
	}
	primary := snap.Listeners(ListenerQuery{Service: "web", Endpoint: "primary"})
	if len(primary.Leases) != 1 || primary.Leases[0].Address != "127.0.0.1:7001" {
		t.Fatalf("endpoint filter = %+v", primary.Leases)
	}
	group := snap.Listeners(ListenerQuery{Group: "web"})
	if len(group.Leases) != 2 {
		t.Fatalf("group filter = %+v", group.Leases)
	}
	none := snap.Listeners(ListenerQuery{Group: "other"})
	if len(none.Leases) != 0 {
		t.Fatalf("unexpected group match: %+v", none.Leases)
	}
}
