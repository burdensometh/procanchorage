package state

import (
	"slices"
	"time"

	"procanchorage/graph"
)

type GenerationView struct {
	Service      string    `json:"service"`
	Generation   uint64    `json:"generation"`
	Current      bool      `json:"current"`
	Declared     bool      `json:"declared"`
	Desired      bool      `json:"desired"`
	Revision     uint64    `json:"active_revision"`
	Dependencies []string  `json:"after,omitempty"`
	Instance     *Instance `json:"instance,omitempty"`
	Listener     *Lease    `json:"listener,omitempty"`
	// Endpoints lists every listener of this generation in manifest order.
	// For a legacy single-port generation it holds the one endpoint.
	Endpoints         []GenerationEndpoint `json:"endpoints"`
	Receipts          []Receipt            `json:"receipts"`
	FirstRetained     uint64               `json:"first_retained"`
	Latest            uint64               `json:"latest"`
	HistoryIncomplete bool                 `json:"history_incomplete"`
}

// GenerationEndpoint distinguishes one member of a named listener group,
// including whether it is the original FD 3 endpoint.
type GenerationEndpoint struct {
	Name     string `json:"name"`
	Address  string `json:"address"`
	Lease    uint64 `json:"lease"`
	Group    string `json:"group,omitempty"`
	Primary  bool   `json:"primary"`
	Retired  bool   `json:"retired"`
	Declared bool   `json:"declared"`
}

func (snap Snapshot) Generation(service string, generation uint64) (GenerationView, bool) {
	result := GenerationView{
		Service: service, Generation: generation, Endpoints: make([]GenerationEndpoint, 0),
		Receipts: make([]Receipt, 0), Latest: snap.LastSequence,
	}
	if len(snap.Receipts) > 0 {
		result.FirstRetained = snap.Receipts[0].Seq
	}
	if snap.Manifest != nil {
		result.Revision = snap.Manifest.Revision
		if declared, present := snap.Manifest.Services[service]; present {
			result.Declared = true
			result.Desired = !declared.Disabled && !snap.Paused[service]
			result.Dependencies = slices.Clone(declared.After)
		}
	}

	if current, exists := snap.Instances[service]; exists && (generation == 0 || current.Generation == generation) {
		result.Current = true
		result.Generation = current.Generation
		result.Instance = &current
	}
	if result.Generation == 0 {
		result.Generation = snap.latestKnownGeneration(service)
	}
	if result.Generation == 0 {
		return result, result.Declared && generation == 0
	}

	var startFound bool
	for _, receipt := range snap.Receipts {
		if receipt.Service != service || receipt.Generation != result.Generation {
			continue
		}
		result.Receipts = append(result.Receipts, receipt)
		if receipt.Kind == "child-started" || receipt.Kind == "child-start-failed" {
			startFound = true
		}
	}
	if result.Instance != nil && result.Instance.Lease != 0 {
		lease, exists := snap.Lease(result.Instance.Lease)
		if exists {
			result.Listener = &lease
		}
	} else {
		for i := len(snap.Leases) - 1; i >= 0; i-- {
			lease := snap.Leases[i]
			if lease.Service == service && lease.Generation == result.Generation {
				result.Listener = &lease
				break
			}
		}
	}
	result.HistoryIncomplete = !startFound && result.FirstRetained > 1
	result.Endpoints = snap.generationEndpoints(service, result.Generation, result.Listener)
	return result, result.Instance != nil || result.Listener != nil || len(result.Receipts) > 0
}

// generationEndpoints merges recorded leases with any endpoint facts retained
// in this generation's receipts, so the members of a group stay distinct even
// after lease pruning or a cold reopen. A legacy generation yields exactly its
// original single endpoint.
func (snap Snapshot) generationEndpoints(service string, generation uint64, listener *Lease) []GenerationEndpoint {
	endpoints := make([]GenerationEndpoint, 0)
	declared := snap.declaredEndpoints(service)
	seen := make(map[uint64]int)
	add := func(endpoint GenerationEndpoint) {
		if index, found := seen[endpoint.Lease]; found {
			existing := &endpoints[index]
			if endpoint.Address != "" {
				existing.Address = endpoint.Address
			}
			if endpoint.Name != "" {
				existing.Name = endpoint.Name
			}
			existing.Retired = existing.Retired && endpoint.Retired
			if endpoint.Group != "" {
				existing.Group = endpoint.Group
			}
			existing.Primary = existing.Primary || endpoint.Primary
			return
		}
		if endpoint.Name != "" {
			endpoint.Declared = declaredHas(declared, endpoint.Name)
		}
		seen[endpoint.Lease] = len(endpoints)
		endpoints = append(endpoints, endpoint)
	}
	// Retained receipt facts first preserve manifest order across pruning.
	for _, receipt := range snap.Receipts {
		if receipt.Service != service || receipt.Generation != generation {
			continue
		}
		for _, fact := range receipt.Endpoints {
			add(GenerationEndpoint{
				Name: fact.Name, Address: fact.Address, Lease: fact.Lease,
				Primary: fact.Primary, Retired: true,
			})
		}
	}
	for _, lease := range snap.LeasesFor(service, generation) {
		name, primary := lease.Endpoint, lease.Primary
		if name == "" {
			// A lease recorded before listener groups has no endpoint name. It
			// is the legacy single FD 3 endpoint, not a group member.
			name, primary = "primary", true
		}
		add(GenerationEndpoint{
			Name: name, Address: lease.Address, Lease: lease.ID, Group: lease.Group,
			Primary: primary, Retired: lease.RetiredAt != nil,
		})
	}
	if len(endpoints) == 0 && listener != nil {
		add(GenerationEndpoint{
			Name: "primary", Address: listener.Address, Lease: listener.ID, Group: listener.Group,
			Primary: listener.Primary || listener.Endpoint == "", Retired: listener.RetiredAt != nil,
		})
	}
	slices.SortStableFunc(endpoints, func(a, b GenerationEndpoint) int {
		switch {
		case a.Lease < b.Lease:
			return -1
		case a.Lease > b.Lease:
			return 1
		default:
			return 0
		}
	})
	return endpoints
}

func declaredHas(declared map[string]graph.Endpoint, name string) bool {
	_, found := declared[name]
	return found
}

func (snap Snapshot) declaredEndpoints(service string) map[string]graph.Endpoint {
	out := make(map[string]graph.Endpoint)
	if snap.Manifest == nil {
		return out
	}
	declared, present := snap.Manifest.Services[service]
	if !present {
		return out
	}
	for _, endpoint := range declared.ListenerEndpoints() {
		out[endpoint.Name] = endpoint
	}
	return out
}

func (snap Snapshot) latestKnownGeneration(service string) uint64 {
	var latest uint64
	for i := len(snap.Receipts) - 1; i >= 0; i-- {
		receipt := snap.Receipts[i]
		if receipt.Service == service && receipt.Generation > 0 {
			// The current instance may be absent after removal. Receipts are
			// ordered by time of commit, which is not the generation ordering.
			latest = max(latest, receipt.Generation)
		}
	}
	for i := len(snap.Leases) - 1; i >= 0; i-- {
		lease := snap.Leases[i]
		if lease.Service == service {
			latest = max(latest, lease.Generation)
			break
		}
	}
	return latest
}

// Inspect a single retained view without changing retention or probing history.
type Inspection struct {
	ReadAt time.Time      `json:"read_at"`
	View   GenerationView `json:"generation_view"`
}

func Inspect(snapshot Snapshot, service string, generation uint64, at time.Time) (Inspection, bool) {
	if !graph.ValidName(service) {
		return Inspection{}, false
	}
	view, exists := snapshot.Generation(service, generation)
	return Inspection{ReadAt: at.UTC(), View: view}, exists
}
