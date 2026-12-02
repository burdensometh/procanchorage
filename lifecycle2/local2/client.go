package local2

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"

	"procanchorage/graph2"
	"procanchorage/lifecycle2"
	"procanchorage/runtime"
	"procanchorage/runtime2"
	"procanchorage/state2"
)

// runtimeObservation is the domain-independent procfs observation type.
type runtimeObservation = runtime.Observation

type Client struct {
	http *http.Client
}

func NewClient(directory string) (*Client, error) {
	path, err := SocketPath(directory)
	if err != nil {
		return nil, err
	}
	var dialer net.Dialer
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, "unix", path)
		},
		MaxIdleConns: 1,
	}
	return &Client{http: &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func (client *Client) Close() { client.http.CloseIdleConnections() }

func perform[T any](ctx context.Context, client *Client, method, path string, args url.Values, input any) (T, error) {
	var result T
	var body io.Reader
	if input != nil {
		raw, err := json.Marshal(input)
		if err != nil {
			return result, err
		}
		body = bytes.NewReader(raw)
	}
	target := url.URL{Scheme: "http", Host: "localhost", Path: apiVersion + path, RawQuery: args.Encode()}
	request, err := http.NewRequestWithContext(ctx, method, target.String(), body)
	if err != nil {
		return result, err
	}
	request.Header.Set("Accept", "application/json")
	if input != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := client.http.Do(request)
	if err != nil {
		return result, fmt.Errorf("contact supervisor: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		var problem lifecycle2.Problem
		if err := decodeOne(response.Body, 8<<10, &problem); err != nil || problem.Kind == "" || problem.Message == "" {
			return result, fmt.Errorf("control server returned HTTP %d", response.StatusCode)
		}
		return result, &problem
	}
	if err := decodeOne(response.Body, state2.MaxStateSize, &result); err != nil {
		return result, fmt.Errorf("read control response: %w", err)
	}
	return result, nil
}

func decodeOne(reader io.Reader, size int64, output any) error {
	limited := &io.LimitedReader{R: reader, N: size + 1}
	decoder := json.NewDecoder(limited)
	if err := decoder.Decode(output); err != nil {
		return err
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); err != io.EOF || limited.N == 0 {
		return errors.New("response contains extra data or exceeds the size limit")
	}
	return nil
}

func (client *Client) Status(ctx context.Context) (lifecycle2.View, error) {
	return perform[lifecycle2.View](ctx, client, http.MethodGet, "/status", nil, nil)
}

func (client *Client) Snapshot(ctx context.Context) (state2.Snapshot, error) {
	return perform[state2.Snapshot](ctx, client, http.MethodGet, "/snapshot", nil, nil)
}

func (client *Client) Topology(ctx context.Context) (lifecycle2.TopologyView, error) {
	return perform[lifecycle2.TopologyView](ctx, client, http.MethodGet, "/topology", nil, nil)
}

func refArgs(ref graph2.Ref) url.Values {
	args := make(url.Values)
	if !ref.IsZero() {
		args.Set("service", ref.Qualified())
	}
	return args
}

func pageArgs(ref graph2.Ref, after uint64, limit int) url.Values {
	args := refArgs(ref)
	if after > 0 {
		args.Set("after", strconv.FormatUint(after, 10))
	}
	if limit > 0 {
		args.Set("limit", strconv.Itoa(limit))
	}
	return args
}

func (client *Client) Events(ctx context.Context, query state2.HistoryQuery) (state2.HistoryPage, error) {
	return perform[state2.HistoryPage](ctx, client, http.MethodGet, "/events", pageArgs(query.Service, query.After, query.Limit), nil)
}

func (client *Client) Listeners(ctx context.Context, query state2.ListenerQuery) (state2.ListenerPage, error) {
	args := pageArgs(query.Service, query.After, query.Limit)
	if query.Address != "" {
		args.Set("address", query.Address)
	}
	if query.Retired {
		args.Set("retired", "true")
	}
	return perform[state2.ListenerPage](ctx, client, http.MethodGet, "/listeners", args, nil)
}

func (client *Client) Owner(ctx context.Context, address string) (state2.Lease, error) {
	return perform[state2.Lease](ctx, client, http.MethodGet, "/owner", url.Values{"address": {address}}, nil)
}

func (client *Client) Process(ctx context.Context, ref graph2.Ref) (runtimeObservation, error) {
	return perform[runtimeObservation](ctx, client, http.MethodGet, "/services/"+pathRef(ref)+"/process", nil, nil)
}

func (client *Client) Logs(ctx context.Context, ref graph2.Ref, generation, after uint64) (runtime2.LogPage, error) {
	args := make(url.Values)
	if generation > 0 {
		args.Set("generation", strconv.FormatUint(generation, 10))
	}
	if after > 0 {
		args.Set("after", strconv.FormatUint(after, 10))
	}
	return perform[runtime2.LogPage](ctx, client, http.MethodGet, "/services/"+pathRef(ref)+"/logs", args, nil)
}

func (client *Client) Pause(ctx context.Context, ref graph2.Ref) (lifecycle2.OperatorResult, error) {
	return perform[lifecycle2.OperatorResult](ctx, client, http.MethodPost, "/services/"+pathRef(ref)+"/pause", nil, nil)
}

func (client *Client) Resume(ctx context.Context, ref graph2.Ref) (lifecycle2.OperatorResult, error) {
	return perform[lifecycle2.OperatorResult](ctx, client, http.MethodPost, "/services/"+pathRef(ref)+"/resume", nil, nil)
}

func (client *Client) Plan(ctx context.Context, manifest graph2.Manifest) (graph2.Plan, error) {
	return perform[graph2.Plan](ctx, client, http.MethodPost, "/plan", nil, manifest)
}

func (client *Client) Apply(ctx context.Context, manifest graph2.Manifest) (graph2.Plan, error) {
	return perform[graph2.Plan](ctx, client, http.MethodPost, "/apply", nil, manifest)
}

func (client *Client) Inspect(ctx context.Context, ref graph2.Ref, generation uint64) (state2.Inspection, error) {
	args := make(url.Values)
	if generation > 0 {
		args.Set("generation", strconv.FormatUint(generation, 10))
	}
	return perform[state2.Inspection](ctx, client, http.MethodGet, "/services/"+pathRef(ref)+"/inspect", args, nil)
}
