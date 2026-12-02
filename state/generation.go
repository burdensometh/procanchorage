package state

import (
	"slices"
	"time"

	"procanchorage/graph"
)

type GenerationView struct {
	Service           string             `json:"service"`
	Generation        uint64             `json:"generation"`
	Current           bool               `json:"current"`
	Declared          bool               `json:"declared"`
	Desired           bool               `json:"desired"`
	Revision          uint64             `json:"active_revision"`
	Dependencies      []string           `json:"after,omitempty"`
	Instance          *Instance          `json:"instance,omitempty"`
	Listener          *Lease             `json:"listener,omitempty"`
	Readiness         *ReadinessEvidence `json:"readiness,omitempty"`
	Receipts          []Receipt          `json:"receipts"`
	FirstRetained     uint64             `json:"first_retained"`
	Latest            uint64             `json:"latest"`
	HistoryIncomplete bool               `json:"history_incomplete"`
}

func (snap Snapshot) Generation(service string, generation uint64) (GenerationView, bool) {
	result := GenerationView{
		Service: service, Generation: generation,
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
			result.Readiness = lease.Evidence
		}
	} else {
		for i := len(snap.Leases) - 1; i >= 0; i-- {
			lease := snap.Leases[i]
			if lease.Service == service && lease.Generation == result.Generation {
				result.Listener = &lease
				result.Readiness = lease.Evidence
				break
			}
		}
	}
	result.HistoryIncomplete = !startFound && result.FirstRetained > 1
	return result, result.Instance != nil || result.Listener != nil || len(result.Receipts) > 0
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
	ReadAt    time.Time          `json:"read_at"`
	View      GenerationView     `json:"generation_view"`
	Readiness *ReadinessEvidence `json:"readiness,omitempty"`
}

func Inspect(snapshot Snapshot, service string, generation uint64, at time.Time) (Inspection, bool) {
	if !graph.ValidName(service) {
		return Inspection{}, false
	}
	view, exists := snapshot.Generation(service, generation)
	return Inspection{ReadAt: at.UTC(), View: view, Readiness: view.Readiness}, exists
}
