package state

import (
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strings"
	"time"

	"procanchorage/graph"
)

const (
	Version         = 1
	HistoryLimit    = 512
	LeaseLimit      = 1024
	MaxHistoryQuery = 200
)

type Phase string

const (
	Starting Phase = "starting"
	Ready    Phase = "ready"
	Stopping Phase = "stopping"
	Backoff  Phase = "backoff"
	Halted   Phase = "halted"
	Exited   Phase = "exited"
)

func (phase Phase) Active() bool {
	return phase == Starting || phase == Ready || phase == Stopping
}

// ReservationStatus distinguishes a durable port reservation from an actual
// serviceable listener lease. A reservation keeps a fixed loopback endpoint
// unavailable to other manifests while its service is operator-paused; it is
// not a serving endpoint until the service's generation holds a live lease.
type ReservationStatus string

const (
	// ReservationRequested records the operator's intent to retain the port.
	// The previous child may still be draining; the held socket is not bound yet.
	ReservationRequested ReservationStatus = "requested"
	// ReservationHeld means the supervisor itself holds a bound TCP listener on
	// the reserved endpoint. No child is serving through it.
	ReservationHeld ReservationStatus = "reserved"
	// ReservationConflict means rebuilding the reservation failed because the
	// endpoint is occupied (for example by an external process during downtime).
	// The service stays paused until the conflict is resolved and the
	// reservation is rebuilt or explicitly released.
	ReservationConflict ReservationStatus = "conflict"
)

type Reservation struct {
	ID        uint64            `json:"id"`
	Service   string            `json:"service"`
	Address   string            `json:"address"`
	Status    ReservationStatus `json:"status"`
	Reason    string            `json:"reason,omitempty"`
	Conflict  string            `json:"conflict,omitempty"`
	CreatedAt time.Time         `json:"created_at"`
	UpdatedAt time.Time         `json:"updated_at"`
}

type Identity struct {
	PID        int    `json:"pid"`
	StartTicks uint64 `json:"start_ticks"`
	BootID     string `json:"boot_id"`
}

func (id Identity) Valid() bool {
	return id.PID > 0 && id.StartTicks > 0 && id.BootID != ""
}

type Health struct {
	At        time.Time     `json:"at"`
	Code      string        `json:"code"`
	HTTPCode  int           `json:"http_status,omitempty"`
	LatencyNS time.Duration `json:"latency_ns"`
	Detail    string        `json:"detail,omitempty"`
}

type Instance struct {
	Service    string     `json:"service"`
	Generation uint64     `json:"generation"`
	Revision   uint64     `json:"revision"`
	Identity   *Identity  `json:"identity,omitempty"`
	Lease      uint64     `json:"lease,omitempty"`
	Phase      Phase      `json:"phase"`
	Cause      string     `json:"cause,omitempty"`
	StartedAt  time.Time  `json:"started_at"`
	ReadyAt    *time.Time `json:"ready_at,omitempty"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	RetryAt    *time.Time `json:"retry_at,omitempty"`
	Failures   uint       `json:"failures,omitempty"`
	Health     *Health    `json:"health,omitempty"`
	ExitCode   *int       `json:"exit_code,omitempty"`
	Signal     string     `json:"signal,omitempty"`
}

type Lease struct {
	ID         uint64     `json:"id"`
	Service    string     `json:"service"`
	Generation uint64     `json:"generation"`
	Address    string     `json:"address"`
	GrantedAt  time.Time  `json:"granted_at"`
	RetiredAt  *time.Time `json:"retired_at,omitempty"`
}

type Receipt struct {
	Seq         uint64     `json:"seq"`
	At          time.Time  `json:"at"`
	Kind        string     `json:"kind"`
	Service     string     `json:"service,omitempty"`
	Generation  uint64     `json:"generation,omitempty"`
	Revision    uint64     `json:"revision,omitempty"`
	Identity    *Identity  `json:"identity,omitempty"`
	Lease       uint64     `json:"lease,omitempty"`
	Reservation uint64     `json:"reservation,omitempty"`
	Phase       Phase      `json:"phase,omitempty"`
	Cause       string     `json:"cause,omitempty"`
	Health      *Health    `json:"health,omitempty"`
	ExitCode    *int       `json:"exit_code,omitempty"`
	Signal      string     `json:"signal,omitempty"`
	RetryAt     *time.Time `json:"retry_at,omitempty"`
}

type Snapshot struct {
	Version         int                 `json:"version"`
	Manifest        *graph.Manifest     `json:"launch_manifest,omitempty"`
	ManifestDigest  string              `json:"manifest_sha256,omitempty"`
	Supervisor      *Identity           `json:"supervisor,omitempty"`
	Paused          map[string]bool     `json:"paused"`
	Instances       map[string]Instance `json:"instances"`
	Leases          []Lease             `json:"listeners"`
	Reservations    []Reservation       `json:"reservations"`
	Receipts        []Receipt           `json:"receipts"`
	LastSequence    uint64              `json:"last_sequence"`
	LastGeneration  uint64              `json:"last_generation"`
	LastLease       uint64              `json:"last_lease"`
	LastReservation uint64              `json:"last_reservation"`
}

func Empty() Snapshot {
	return Snapshot{
		Version: Version,
		Paused:  make(map[string]bool), Instances: make(map[string]Instance),
		Leases: make([]Lease, 0), Reservations: make([]Reservation, 0), Receipts: make([]Receipt, 0),
	}
}

func (snap Snapshot) Clone() Snapshot {
	out := snap
	out.Paused = maps.Clone(snap.Paused)
	out.Instances = maps.Clone(snap.Instances)
	out.Leases = slices.Clone(snap.Leases)
	out.Reservations = slices.Clone(snap.Reservations)
	out.Receipts = slices.Clone(snap.Receipts)
	// Identity, time, event data and normalized manifests are immutable values
	// once placed in a snapshot. Mutations replace the corresponding pointer.
	return out
}

func (snap *Snapshot) SetManifest(manifest graph.Manifest) {
	snap.Manifest = &manifest
	snap.ManifestDigest = graph.Digest(manifest)
	for name := range snap.Paused {
		if _, present := manifest.Services[name]; !present {
			delete(snap.Paused, name)
		}
	}
}

func (snap *Snapshot) Append(event Receipt) {
	snap.LastSequence++
	event.Seq = snap.LastSequence
	event.At = event.At.UTC()
	event.Cause = cleanText(event.Cause)
	snap.Receipts = append(snap.Receipts, event)
	if len(snap.Receipts) > HistoryLimit {
		snap.Receipts = snap.Receipts[len(snap.Receipts)-HistoryLimit:]
	}
}

func ForInstance(kind string, at time.Time, instance Instance) Receipt {
	return Receipt{
		Kind: kind, At: at, Service: instance.Service, Generation: instance.Generation,
		Revision: instance.Revision, Identity: instance.Identity, Lease: instance.Lease,
		Phase: instance.Phase, Cause: instance.Cause, Health: instance.Health,
		ExitCode: instance.ExitCode, Signal: instance.Signal, RetryAt: instance.RetryAt,
	}
}

func (snap *Snapshot) Record(kind string, at time.Time, instance Instance) {
	instance.Cause = cleanText(instance.Cause)
	snap.Instances[instance.Service] = instance
	snap.Append(ForInstance(kind, at, instance))
}

func cleanText(raw string) string {
	runes := []rune(strings.ToValidUTF8(raw, "\uFFFD"))
	if len(runes) > 384 {
		return string(runes[:384]) + "…"
	}
	return string(runes)
}

func (snap *Snapshot) AddLease(lease Lease) {
	snap.Leases = append(snap.Leases, lease)
	snap.LastLease = lease.ID
}

func (snap *Snapshot) AddReservation(reservation Reservation) {
	snap.Reservations = append(snap.Reservations, reservation)
	snap.LastReservation = reservation.ID
}

func (snap Snapshot) Reservation(id uint64) (Reservation, bool) {
	for _, reservation := range snap.Reservations {
		if reservation.ID == id {
			return reservation, true
		}
	}
	return Reservation{}, false
}

// ReservationByService returns the active reservation for a service. At most
// one reservation exists per service; a reservation is removed when the
// operator releases it or when resume adopts it into a child listener lease.
func (snap Snapshot) ReservationByService(service string) (Reservation, bool) {
	for _, reservation := range snap.Reservations {
		if reservation.Service == service {
			return reservation, true
		}
	}
	return Reservation{}, false
}

func (snap *Snapshot) RemoveReservation(id uint64) bool {
	for i, reservation := range snap.Reservations {
		if reservation.ID != id {
			continue
		}
		snap.Reservations = slices.Delete(snap.Reservations, i, i+1)
		return true
	}
	return false
}

func (snap *Snapshot) RetireLease(id, generation uint64, at time.Time) error {
	for i := len(snap.Leases) - 1; i >= 0; i-- {
		lease := snap.Leases[i]
		if lease.ID != id {
			continue
		}
		if lease.Generation != generation {
			return errors.New("listener generation differs from instance")
		}
		if lease.RetiredAt == nil {
			lease.RetiredAt = Time(at)
			snap.Leases[i] = lease
		}
		return nil
	}
	return fmt.Errorf("listener %d is absent", id)
}

func (snap *Snapshot) PruneLeases() {
	excess := len(snap.Leases) - LeaseLimit
	if excess <= 0 {
		return
	}
	referenced := make(map[uint64]bool, len(snap.Instances))
	for _, record := range snap.Instances {
		referenced[record.Lease] = true
	}
	snap.Leases = slices.DeleteFunc(snap.Leases, func(lease Lease) bool {
		if excess > 0 && lease.RetiredAt != nil && !referenced[lease.ID] {
			excess--
			return true
		}
		return false
	})
}

func (snap Snapshot) CurrentOwner(address string) (Lease, bool) {
	for i := len(snap.Leases) - 1; i >= 0; i-- {
		lease := snap.Leases[i]
		if lease.Address == address && lease.RetiredAt == nil {
			return lease, true
		}
	}
	return Lease{}, false
}

func (snap Snapshot) Lease(id uint64) (Lease, bool) {
	index, exists := slices.BinarySearchFunc(snap.Leases, id, func(lease Lease, sought uint64) int {
		switch {
		case lease.ID < sought:
			return -1
		case lease.ID > sought:
			return 1
		default:
			return 0
		}
	})
	if !exists {
		return Lease{}, false
	}
	return snap.Leases[index], true
}

type HistoryQuery struct {
	Service string
	After   uint64
	Limit   int
}

type HistoryPage struct {
	FirstAvailable uint64    `json:"first_available"`
	Latest         uint64    `json:"latest"`
	Next           uint64    `json:"next"`
	Truncated      bool      `json:"truncated"`
	More           bool      `json:"more"`
	Receipts       []Receipt `json:"receipts"`
}

func (snap Snapshot) History(query HistoryQuery) HistoryPage {
	page := HistoryPage{Latest: snap.LastSequence, Next: query.After, Receipts: make([]Receipt, 0)}
	if len(snap.Receipts) == 0 {
		return page
	}
	page.FirstAvailable = snap.Receipts[0].Seq
	page.Truncated = query.After < page.FirstAvailable-1
	if query.Limit <= 0 || query.Limit > MaxHistoryQuery {
		query.Limit = MaxHistoryQuery
	}
	for _, receipt := range snap.Receipts {
		if receipt.Seq <= query.After || (query.Service != "" && receipt.Service != query.Service) {
			continue
		}
		if len(page.Receipts) == query.Limit {
			page.More = true
			return page
		}
		page.Receipts = append(page.Receipts, receipt)
		page.Next = receipt.Seq
	}
	page.Next = max(page.Next, page.Latest)
	return page
}

func Time(value time.Time) *time.Time {
	utc := value.UTC()
	return &utc
}

func (snap Snapshot) Validate() error {
	if snap.Version != Version {
		return fmt.Errorf("unsupported state version %d", snap.Version)
	}
	if snap.Paused == nil || snap.Instances == nil || snap.Leases == nil || snap.Receipts == nil {
		return errors.New("v1 state lacks required collections")
	}
	if snap.Supervisor != nil && !snap.Supervisor.Valid() {
		return errors.New("invalid supervisor identity")
	}
	if snap.Manifest != nil {
		manifest, err := graph.Normalize(*snap.Manifest)
		if err != nil {
			return fmt.Errorf("invalid v1 launch manifest: %w", err)
		}
		if graph.Digest(manifest) != snap.ManifestDigest {
			return errors.New("v1 launch manifest checksum differs")
		}
		for name, paused := range snap.Paused {
			if _, exists := manifest.Services[name]; !paused || !exists {
				return fmt.Errorf("invalid pause record for %s", name)
			}
		}
		if err := snap.validateReservations(&manifest); err != nil {
			return err
		}
	} else if snap.ManifestDigest != "" || len(snap.Paused) != 0 || len(snap.Instances) != 0 ||
		len(snap.Leases) != 0 || len(snap.Reservations) != 0 || snap.LastReservation != 0 {
		return errors.New("state data exists without a v1 launch manifest")
	} else if err := snap.validateReservations(nil); err != nil {
		return err
	}
	if err := snap.validateLeases(); err != nil {
		return err
	}
	if err := snap.validateInstances(); err != nil {
		return err
	}
	return snap.validateReceipts()
}

func (snap Snapshot) validateReservations(manifest *graph.Manifest) error {
	seenService := make(map[string]uint64, len(snap.Reservations))
	seenAddress := make(map[string]uint64, len(snap.Reservations))
	byID := make(map[uint64]Reservation, len(snap.Reservations))
	var last uint64
	for _, reservation := range snap.Reservations {
		address, err := netip.ParseAddrPort(reservation.Address)
		if reservation.ID <= last || reservation.ID > snap.LastReservation ||
			!graph.ValidName(reservation.Service) || reservation.CreatedAt.IsZero() ||
			err != nil || address.Port() == 0 || address.Addr().Zone() != "" || !address.Addr().IsLoopback() {
			return fmt.Errorf("invalid reservation record %d", reservation.ID)
		}
		switch reservation.Status {
		case ReservationRequested, ReservationHeld, ReservationConflict:
		default:
			return fmt.Errorf("invalid reservation status %q for %d", reservation.Status, reservation.ID)
		}
		last = reservation.ID
		if previous, exists := seenService[reservation.Service]; exists {
			return fmt.Errorf("service %s has multiple reservations (%d and %d)", reservation.Service, previous, reservation.ID)
		}
		if previous, exists := seenAddress[reservation.Address]; exists {
			return fmt.Errorf("endpoint %s has multiple reservations (%d and %d)", reservation.Address, previous, reservation.ID)
		}
		seenService[reservation.Service] = reservation.ID
		seenAddress[reservation.Address] = reservation.ID
		byID[reservation.ID] = reservation
		if manifest != nil {
			service, exists := manifest.Services[reservation.Service]
			if !exists || service.Listen != reservation.Address {
				return fmt.Errorf("reservation %d for %s on %s does not match the launch manifest",
					reservation.ID, reservation.Service, reservation.Address)
			}
		}
	}
	for _, lease := range snap.Leases {
		if lease.RetiredAt != nil {
			continue
		}
		reservationID, reserved := seenAddress[lease.Address]
		if !reserved {
			continue
		}
		reservation := byID[reservationID]
		// During the pause drain the requested reservation is committed while
		// the previous generation's child still holds its live lease. That
		// overlap is valid only for the same service's active predecessor.
		if reservation.Status == ReservationRequested && lease.Service == reservation.Service {
			instance := snap.Instances[lease.Service]
			if instance.Phase.Active() && instance.Lease == lease.ID && instance.Generation == lease.Generation {
				continue
			}
		}
		return fmt.Errorf("reserved endpoint %s (reservation %d) also has live listener lease %d",
			lease.Address, reservationID, lease.ID)
	}
	return nil
}

func (snap Snapshot) validateLeases() error {
	active := make(map[string]uint64)
	var last uint64
	for _, lease := range snap.Leases {
		address, err := netip.ParseAddrPort(lease.Address)
		if lease.ID <= last || lease.ID > snap.LastLease || lease.Generation == 0 ||
			lease.Generation > snap.LastGeneration || !graph.ValidName(lease.Service) || lease.GrantedAt.IsZero() ||
			err != nil || address.Port() == 0 || address.Addr().Zone() != "" || !address.Addr().IsLoopback() {
			return fmt.Errorf("invalid listener record %d", lease.ID)
		}
		last = lease.ID
		if lease.RetiredAt != nil {
			continue
		}
		if _, exists := active[lease.Address]; exists {
			return fmt.Errorf("multiple live owners for %s", lease.Address)
		}
		active[lease.Address] = lease.ID
		instance := snap.Instances[lease.Service]
		if instance.Lease != lease.ID || instance.Generation != lease.Generation || !instance.Phase.Active() {
			return fmt.Errorf("live listener %d lacks its active instance", lease.ID)
		}
	}
	return nil
}

func (snap Snapshot) validateInstances() error {
	generations := make(map[uint64]bool)
	for name, instance := range snap.Instances {
		if name != instance.Service || !graph.ValidName(name) || instance.Generation == 0 ||
			instance.Generation > snap.LastGeneration || generations[instance.Generation] ||
			instance.Revision == 0 || instance.Revision > snap.Manifest.Revision || instance.StartedAt.IsZero() {
			return fmt.Errorf("invalid instance record for %s", name)
		}
		generations[instance.Generation] = true
		lease, hasLease := snap.Lease(instance.Lease)
		if instance.Lease != 0 && (!hasLease || lease.Service != name || lease.Generation != instance.Generation) {
			return fmt.Errorf("instance %s references an unknown listener", name)
		}
		if instance.Identity != nil && !instance.Identity.Valid() {
			return fmt.Errorf("invalid process identity for %s", name)
		}
		switch instance.Phase {
		case Starting, Ready, Stopping:
			if instance.Identity == nil || !hasLease || lease.RetiredAt != nil || instance.FinishedAt != nil {
				return fmt.Errorf("active instance %s lacks ownership or has already finished", name)
			}
			if instance.Phase == Ready && (instance.ReadyAt == nil || instance.Health == nil || instance.Health.Code != "ready") {
				return fmt.Errorf("ready instance %s lacks current positive evidence", name)
			}
		case Backoff, Halted, Exited:
			if instance.FinishedAt == nil || (hasLease && lease.RetiredAt == nil) {
				return fmt.Errorf("terminal instance %s has no terminal record or retains its listener", name)
			}
			if (instance.Phase == Backoff) != (instance.RetryAt != nil) {
				return fmt.Errorf("instance %s has inconsistent retry evidence", name)
			}
		default:
			return fmt.Errorf("unknown instance phase %q for %s", instance.Phase, name)
		}
	}
	return nil
}

func (snap Snapshot) validateReceipts() error {
	if (len(snap.Receipts) == 0) != (snap.LastSequence == 0) || len(snap.Receipts) > HistoryLimit || uint64(len(snap.Receipts)) > snap.LastSequence {
		return errors.New("invalid v1 receipt count")
	}
	expected := snap.LastSequence - uint64(len(snap.Receipts)) + 1
	for _, receipt := range snap.Receipts {
		if receipt.Seq != expected || receipt.Kind == "" || receipt.At.IsZero() ||
			(receipt.Service != "" && !graph.ValidName(receipt.Service)) ||
			receipt.Generation > snap.LastGeneration || receipt.Lease > snap.LastLease ||
			receipt.Reservation > snap.LastReservation {
			return fmt.Errorf("invalid receipt at sequence %d", expected)
		}
		expected++
	}
	return nil
}
