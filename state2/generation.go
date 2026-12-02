package state2

import (
	"time"

	"procanchorage/graph2"
)

type GenerationView struct {
	Service           graph2.Ref   `json:"service"`
	Generation        uint64       `json:"generation"`
	Current           bool         `json:"current"`
	Declared          bool         `json:"declared"`
	Desired           bool         `json:"desired"`
	Revision          uint64       `json:"active_revision"`
	Dependencies      []graph2.Ref `json:"after,omitempty"`
	Instance          *Instance    `json:"instance,omitempty"`
	Listener          *Lease       `json:"listener,omitempty"`
	Receipts          []Receipt    `json:"receipts"`
	FirstRetained     uint64       `json:"first_retained"`
	Latest            uint64       `json:"latest"`
	HistoryIncomplete bool         `json:"history_incomplete"`
}

func (snap Snapshot) Generation(ref graph2.Ref, generation uint64) (GenerationView, bool) {
	result := GenerationView{
		Service: ref, Generation: generation,
		Receipts: make([]Receipt, 0), Latest: snap.LastSequence,
	}
	if len(snap.Receipts) > 0 {
		result.FirstRetained = snap.Receipts[0].Seq
	}
	if snap.Manifest != nil {
		result.Revision = snap.Manifest.Revision
		if declared, present := snap.Manifest.Services[ref.String()]; present {
			result.Declared = true
			result.Desired = !declared.Disabled && !snap.Paused[ref]
			for _, raw := range declared.After {
				if dependency, err := graph2.In(raw, ref.Domain); err == nil {
					result.Dependencies = append(result.Dependencies, dependency)
				}
			}
		}
	}

	if current, exists := snap.Instances[ref]; exists && (generation == 0 || current.Generation == generation) {
		result.Current = true
		result.Generation = current.Generation
		result.Instance = &current
	}
	if result.Generation == 0 {
		result.Generation = snap.latestKnownGeneration(ref)
	}
	if result.Generation == 0 {
		return result, result.Declared && generation == 0
	}

	var startFound bool
	for _, receipt := range snap.Receipts {
		if receipt.Service.Ref() != ref || receipt.Generation != result.Generation {
			continue
		}
		result.Receipts = append(result.Receipts, receipt)
		if receipt.Kind == "child-started" || receipt.Kind == "child-start-failed" {
			startFound = true
		}
	}
	if result.Instance != nil && result.Instance.Lease != 0 {
		if lease, exists := snap.Lease(result.Instance.Lease); exists {
			result.Listener = &lease
		}
	} else {
		for i := len(snap.Leases) - 1; i >= 0; i-- {
			lease := snap.Leases[i]
			if lease.Service.Ref() == ref && lease.Generation == result.Generation {
				result.Listener = &lease
				break
			}
		}
	}
	result.HistoryIncomplete = !startFound && result.FirstRetained > 1
	return result, result.Instance != nil || result.Listener != nil || len(result.Receipts) > 0
}

func (snap Snapshot) latestKnownGeneration(ref graph2.Ref) uint64 {
	var latest uint64
	for i := len(snap.Receipts) - 1; i >= 0; i-- {
		receipt := snap.Receipts[i]
		if receipt.Service.Ref() == ref && receipt.Generation > 0 {
			latest = max(latest, receipt.Generation)
		}
	}
	for i := len(snap.Leases) - 1; i >= 0; i-- {
		lease := snap.Leases[i]
		if lease.Service.Ref() == ref {
			latest = max(latest, lease.Generation)
			break
		}
	}
	return latest
}

// Inspect traces one retained view without changing retention.
type Inspection struct {
	ReadAt time.Time      `json:"read_at"`
	View   GenerationView `json:"generation_view"`
}

func Inspect(snapshot Snapshot, ref graph2.Ref, generation uint64, at time.Time) (Inspection, bool) {
	if !ref.Valid() {
		return Inspection{}, false
	}
	view, exists := snapshot.Generation(ref, generation)
	return Inspection{ReadAt: at.UTC(), View: view}, exists
}
