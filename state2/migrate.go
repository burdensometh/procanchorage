package state2

import (
	"fmt"

	"procanchorage/graph2"
	"procanchorage/state"
)

// MigrateV1 translates a validated native version 1 snapshot into the version
// 2 model. Every bare service identifier is bound to the default domain, so
// historical receipts, instances and listener leases keep resolving to the
// same services. The translation is purely structural and preserves all
// sequence numbers, generations and lease IDs.
//
// It is safe to run again after an interrupted migration: feeding either a
// v1 snapshot or an already migrated v2 snapshot through the same reopen path
// never duplicates a declaration or a receipt. MigrateV1 itself only converts
// a v1 document; idempotency across reopens is enforced by the store using the
// MigratedFromV1 marker.
func MigrateV1(old state.Snapshot) (Snapshot, error) {
	if old.Version != state.Version {
		return Snapshot{}, fmt.Errorf("can only migrate state version %d, got %d", state.Version, old.Version)
	}
	next := Empty()
	next.Version = Version
	next.LastSequence = old.LastSequence
	next.LastGeneration = old.LastGeneration
	next.LastLease = old.LastLease
	next.MigratedFromV1 = true

	if old.Supervisor != nil {
		next.Supervisor = &Identity{PID: old.Supervisor.PID, StartTicks: old.Supervisor.StartTicks, BootID: old.Supervisor.BootID}
	}
	if old.Manifest != nil {
		manifest := graph2.MigrateV1(*old.Manifest)
		next.SetManifest(manifest)
	}

	for ref := range old.Paused {
		next.Paused[defaultRef(ref)] = true
	}
	for _, instance := range old.Instances {
		migrated := migrateInstance(instance)
		next.Instances[migrated.Service.Ref()] = migrated
	}
	next.Leases = make([]Lease, 0, len(old.Leases))
	for _, lease := range old.Leases {
		next.Leases = append(next.Leases, migrateLease(lease))
	}
	next.Receipts = make([]Receipt, 0, len(old.Receipts))
	for _, receipt := range old.Receipts {
		next.Receipts = append(next.Receipts, migrateReceipt(receipt))
	}
	if err := next.Validate(); err != nil {
		return Snapshot{}, fmt.Errorf("migrated state failed validation: %w", err)
	}
	return next, nil
}

func defaultRef(name string) graph2.Ref {
	return graph2.Ref{Domain: graph2.DefaultDomain, Name: name}
}

func migrateInstance(old state.Instance) Instance {
	return Instance{
		Service:    AsRef(defaultRef(old.Service)),
		Generation: old.Generation,
		Revision:   old.Revision,
		Identity:   migrateIdentity(old.Identity),
		Lease:      old.Lease,
		Phase:      Phase(old.Phase),
		Cause:      old.Cause,
		StartedAt:  old.StartedAt,
		ReadyAt:    old.ReadyAt,
		FinishedAt: old.FinishedAt,
		RetryAt:    old.RetryAt,
		Failures:   old.Failures,
		Health:     migrateHealth(old.Health),
		ExitCode:   old.ExitCode,
		Signal:     old.Signal,
	}
}

func migrateLease(old state.Lease) Lease {
	return Lease{
		ID:         old.ID,
		Service:    AsRef(defaultRef(old.Service)),
		Generation: old.Generation,
		Address:    old.Address,
		GrantedAt:  old.GrantedAt,
		RetiredAt:  old.RetiredAt,
	}
}

func migrateReceipt(old state.Receipt) Receipt {
	return Receipt{
		Seq:        old.Seq,
		At:         old.At,
		Kind:       old.Kind,
		Service:    AsRef(receiptRef(old.Service)),
		Generation: old.Generation,
		Revision:   old.Revision,
		Identity:   migrateIdentity(old.Identity),
		Lease:      old.Lease,
		Phase:      Phase(old.Phase),
		Cause:      old.Cause,
		Health:     migrateHealth(old.Health),
		ExitCode:   old.ExitCode,
		Signal:     old.Signal,
		RetryAt:    old.RetryAt,
	}
}

// receiptRef maps a possibly empty historical service field to a ref. Global
// supervisor receipts have no service and stay empty; service receipts bind
// their bare name to the default domain.
func receiptRef(name string) graph2.Ref {
	if name == "" {
		return graph2.Ref{}
	}
	return defaultRef(name)
}

func migrateIdentity(old *state.Identity) *Identity {
	if old == nil {
		return nil
	}
	return &Identity{PID: old.PID, StartTicks: old.StartTicks, BootID: old.BootID}
}

func migrateHealth(old *state.Health) *Health {
	if old == nil {
		return nil
	}
	return &Health{
		At: old.At, Code: old.Code, HTTPCode: old.HTTPCode,
		LatencyNS: old.LatencyNS, Detail: old.Detail,
	}
}
