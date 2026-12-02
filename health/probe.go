package health

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"time"

	"procanchorage/graph"
	"procanchorage/runtime"
	"procanchorage/state"
)

const (
	Ready          = "ready"
	Refused        = "service-refused"
	Transport      = "transport"
	Timeout        = "timeout"
	Identity       = "identity-mismatch"
	ProcessGone    = "process-gone"
	ProcessUnknown = "process-unverified"
	Cancelled      = "cancelled"
)

type Target struct {
	Address    string
	Generation uint64
	Identity   state.Identity
	Spec       graph.Probe
}

type Probe struct{ client *http.Client }

func New() *Probe {
	dialer := &net.Dialer{}
	transport := &http.Transport{
		DialContext:            dialer.DialContext,
		DisableKeepAlives:      true,
		DisableCompression:     true,
		MaxResponseHeaderBytes: 8 << 10,
	}
	return &Probe{client: &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

func (probe *Probe) Measure(ctx context.Context, target Target) state.Health {
	start := time.Now()
	result := probe.measure(ctx, target)
	result.At = time.Now().UTC()
	result.LatencyNS = time.Since(start)
	return result
}

func (probe *Probe) measure(ctx context.Context, target Target) state.Health {
	address, err := netip.ParseAddrPort(target.Address)
	if err != nil || !address.Addr().IsLoopback() || address.Addr().Zone() != "" || address.Port() == 0 {
		return state.Health{Code: Transport, Detail: "invalid loopback probe endpoint"}
	}
	path, err := url.ParseRequestURI(target.Spec.Path)
	if err != nil || path.IsAbs() || path.Host != "" || path.RawQuery != "" {
		return state.Health{Code: Transport, Detail: "invalid HTTP probe path"}
	}
	path.Scheme = "http"
	path.Host = address.String()
	ctx, cancel := context.WithTimeout(ctx, graph.Milliseconds(target.Spec.TimeoutMS))
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, path.String(), nil)
	if err != nil {
		return state.Health{Code: Transport, Detail: "invalid HTTP probe request"}
	}
	request.Header.Set("Accept", "application/json")
	response, err := probe.client.Do(request)
	if err != nil {
		return classifyTransport(err)
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode > 299 {
		return state.Health{
			Code: Refused, HTTPCode: response.StatusCode,
			Detail: fmt.Sprintf("service returned HTTP %d", response.StatusCode),
		}
	}
	if len(response.Header.Values(runtime.GenerationHeader)) != 1 ||
		response.Header.Get(runtime.GenerationHeader) != strconv.FormatUint(target.Generation, 10) ||
		len(response.Header.Values(runtime.PIDHeader)) != 1 ||
		response.Header.Get(runtime.PIDHeader) != strconv.Itoa(target.Identity.PID) {
		return state.Health{Code: Identity, HTTPCode: response.StatusCode, Detail: "readiness headers do not identify the current child"}
	}
	return state.Health{Code: Ready, HTTPCode: response.StatusCode}
}

func classifyTransport(err error) state.Health {
	switch {
	case errors.Is(err, context.Canceled):
		return state.Health{Code: Cancelled, Detail: "probe cancelled"}
	case errors.Is(err, context.DeadlineExceeded):
		return state.Health{Code: Timeout, Detail: "probe deadline exceeded"}
	}
	var networkErr net.Error
	if errors.As(err, &networkErr) && networkErr.Timeout() {
		return state.Health{Code: Timeout, Detail: "probe transport timeout"}
	}
	return state.Health{Code: Transport, Detail: "could not contact the managed loopback service"}
}

// Tolerable reports whether a non-ready probe result describes an HTTP-level
// interruption that a configured readiness tolerance window may absorb.
// Kernel-confirmed process loss, identity mismatches and cancelled probes are
// never tolerable: they revoke readiness immediately.
func Tolerable(code string) bool {
	switch code {
	case Refused, Timeout, Transport:
		return true
	default:
		return false
	}
}

func VerifyProcess(inspector runtime.Inspector, id state.Identity, at time.Time) *state.Health {
	matches, err := inspector.Matches(id)
	if err != nil {
		return &state.Health{At: at, Code: ProcessUnknown, Detail: "kernel process identity could not be verified"}
	}
	if !matches {
		return &state.Health{At: at, Code: ProcessGone, Detail: "kernel process birth identity no longer matches"}
	}
	return nil
}

type Schedule struct {
	Deadline time.Time
	Next     time.Time
	Every    time.Duration
}

func NewSchedule(at time.Time, spec graph.Probe) Schedule {
	return Schedule{
		Deadline: at.Add(graph.Milliseconds(spec.StartupMS)),
		Next:     at,
		Every:    graph.Milliseconds(spec.EveryMS),
	}
}

func (schedule Schedule) Due(now time.Time, starting bool) bool {
	return !now.Before(schedule.Next) || (starting && !now.Before(schedule.Deadline))
}

func (schedule *Schedule) Observed(at time.Time) {
	schedule.Next = at.Add(schedule.Every)
}
