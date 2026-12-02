package state

import (
	"errors"
	"fmt"
	"net/netip"
	"strconv"
)

type ListenerQuery struct {
	Service  string
	Address  string
	Endpoint string
	Group    string
	Retired  bool
	After    uint64
	Limit    int
}

type ListenerPage struct {
	Latest uint64  `json:"latest"`
	Next   uint64  `json:"next"`
	More   bool    `json:"more"`
	Leases []Lease `json:"listeners"`
}

func (snap Snapshot) Listeners(query ListenerQuery) ListenerPage {
	page := ListenerPage{Latest: snap.LastLease, Next: query.After, Leases: make([]Lease, 0)}
	if query.Limit <= 0 || query.Limit > MaxHistoryQuery {
		query.Limit = MaxHistoryQuery
	}
	for _, lease := range snap.Leases {
		if lease.ID <= query.After || (!query.Retired && lease.RetiredAt != nil) {
			continue
		}
		if (query.Service != "" && lease.Service != query.Service) ||
			(query.Address != "" && lease.Address != query.Address) ||
			(query.Endpoint != "" && lease.Endpoint != query.Endpoint) ||
			(query.Group != "" && lease.Group != query.Group) {
			continue
		}
		if len(page.Leases) == query.Limit {
			page.More = true
			return page
		}
		page.Leases = append(page.Leases, lease)
		page.Next = lease.ID
	}
	page.Next = max(page.Next, page.Latest)
	return page
}

func ParseOwnerAddress(raw string) (string, error) {
	address, err := netip.ParseAddrPort(raw)
	if err != nil || address.Port() == 0 || address.Addr().Zone() != "" || !address.Addr().IsLoopback() {
		return "", errors.New("expected a numeric loopback endpoint with a nonzero port")
	}
	return netip.AddrPortFrom(address.Addr().Unmap(), address.Port()).String(), nil
}

func ParseLimit(raw string) (int, error) {
	if raw == "" {
		return MaxHistoryQuery, nil
	}
	limit, err := strconv.Atoi(raw)
	if err != nil || limit < 1 || limit > MaxHistoryQuery {
		return 0, fmt.Errorf("limit must be in [1, %d]", MaxHistoryQuery)
	}
	return limit, nil
}

func ParseAfter(raw string) (uint64, error) {
	if raw == "" {
		return 0, nil
	}
	after, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0, errors.New("after must be a nonnegative sequence or lease ID")
	}
	return after, nil
}
