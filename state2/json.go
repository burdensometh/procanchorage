package state2

import (
	"encoding/json"
	"fmt"

	"procanchorage/graph2"
)

// wireSnapshot mirrors Snapshot but uses string-keyed maps so the explicit
// domain survives a JSON round trip. Nested refs keep their own encoding.
type wireSnapshot struct {
	Version        int                 `json:"version"`
	Manifest       *graph2.Manifest    `json:"launch_manifest,omitempty"`
	ManifestDigest string              `json:"manifest_sha256,omitempty"`
	Supervisor     *Identity           `json:"supervisor,omitempty"`
	Paused         map[string]bool     `json:"paused"`
	Instances      map[string]Instance `json:"instances"`
	Leases         []Lease             `json:"listeners"`
	Receipts       []Receipt           `json:"receipts"`
	LastSequence   uint64              `json:"last_sequence"`
	LastGeneration uint64              `json:"last_generation"`
	LastLease      uint64              `json:"last_lease"`
	MigratedFromV1 bool                `json:"migrated_from_v1,omitempty"`
}

func (snap Snapshot) MarshalJSON() ([]byte, error) {
	wire := wireSnapshot{
		Version: snap.Version, Manifest: snap.Manifest, ManifestDigest: snap.ManifestDigest,
		Supervisor: snap.Supervisor, Leases: snap.Leases, Receipts: snap.Receipts,
		LastSequence: snap.LastSequence, LastGeneration: snap.LastGeneration, LastLease: snap.LastLease,
		MigratedFromV1: snap.MigratedFromV1,
		Paused:         make(map[string]bool, len(snap.Paused)),
		Instances:      make(map[string]Instance, len(snap.Instances)),
	}
	for ref, paused := range snap.Paused {
		wire.Paused[keyFor(ref)] = paused
	}
	for ref, instance := range snap.Instances {
		wire.Instances[keyFor(ref)] = instance
	}
	return json.Marshal(wire)
}

func (snap *Snapshot) UnmarshalJSON(raw []byte) error {
	var wire wireSnapshot
	if err := json.Unmarshal(raw, &wire); err != nil {
		return err
	}
	snap.Version = wire.Version
	snap.Manifest = wire.Manifest
	snap.ManifestDigest = wire.ManifestDigest
	snap.Supervisor = wire.Supervisor
	snap.Leases = wire.Leases
	snap.Receipts = wire.Receipts
	snap.LastSequence = wire.LastSequence
	snap.LastGeneration = wire.LastGeneration
	snap.LastLease = wire.LastLease
	snap.MigratedFromV1 = wire.MigratedFromV1
	snap.Paused = make(map[graph2.Ref]bool, len(wire.Paused))
	for text, paused := range wire.Paused {
		ref, err := parseKey(text)
		if err != nil {
			return fmt.Errorf("invalid paused service key %q: %w", text, err)
		}
		snap.Paused[ref] = paused
	}
	snap.Instances = make(map[graph2.Ref]Instance, len(wire.Instances))
	for text, instance := range wire.Instances {
		ref, err := parseKey(text)
		if err != nil {
			return fmt.Errorf("invalid instance key %q: %w", text, err)
		}
		snap.Instances[ref] = instance
	}
	return nil
}
