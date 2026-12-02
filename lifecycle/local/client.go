package local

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

	"procanchorage/graph"
	"procanchorage/lifecycle"
	"procanchorage/runtime"
	"procanchorage/state"
)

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
		var problem lifecycle.Problem
		if err := decodeOne(response.Body, 8<<10, &problem); err != nil || problem.Kind == "" || problem.Message == "" {
			return result, fmt.Errorf("control server returned HTTP %d", response.StatusCode)
		}
		return result, &problem
	}
	if err := decodeOne(response.Body, state.MaxStateSize, &result); err != nil {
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

func (client *Client) Status(ctx context.Context) (lifecycle.View, error) {
	return perform[lifecycle.View](ctx, client, http.MethodGet, "/status", nil, nil)
}

func (client *Client) Snapshot(ctx context.Context) (state.Snapshot, error) {
	return perform[state.Snapshot](ctx, client, http.MethodGet, "/snapshot", nil, nil)
}

func (client *Client) Topology(ctx context.Context) (lifecycle.TopologyView, error) {
	return perform[lifecycle.TopologyView](ctx, client, http.MethodGet, "/topology", nil, nil)
}

func pageArgs(service string, after uint64, limit int) url.Values {
	args := make(url.Values)
	if service != "" {
		args.Set("service", service)
	}
	if after > 0 {
		args.Set("after", strconv.FormatUint(after, 10))
	}
	if limit > 0 {
		args.Set("limit", strconv.Itoa(limit))
	}
	return args
}

func (client *Client) Events(ctx context.Context, query state.HistoryQuery) (state.HistoryPage, error) {
	return perform[state.HistoryPage](ctx, client, http.MethodGet, "/events", pageArgs(query.Service, query.After, query.Limit), nil)
}

func (client *Client) Listeners(ctx context.Context, query state.ListenerQuery) (state.ListenerPage, error) {
	args := pageArgs(query.Service, query.After, query.Limit)
	if query.Address != "" {
		args.Set("address", query.Address)
	}
	if query.Retired {
		args.Set("retired", "true")
	}
	return perform[state.ListenerPage](ctx, client, http.MethodGet, "/listeners", args, nil)
}

func (client *Client) Owner(ctx context.Context, address string) (state.Lease, error) {
	return perform[state.Lease](ctx, client, http.MethodGet, "/owner", url.Values{"address": {address}}, nil)
}

func (client *Client) Process(ctx context.Context, service string) (runtime.Observation, error) {
	return perform[runtime.Observation](ctx, client, http.MethodGet, "/services/"+service+"/process", nil, nil)
}

func (client *Client) Logs(ctx context.Context, service string, generation, after uint64) (runtime.LogPage, error) {
	args := make(url.Values)
	if generation > 0 {
		args.Set("generation", strconv.FormatUint(generation, 10))
	}
	if after > 0 {
		args.Set("after", strconv.FormatUint(after, 10))
	}
	return perform[runtime.LogPage](ctx, client, http.MethodGet, "/services/"+service+"/logs", args, nil)
}

func (client *Client) Pause(ctx context.Context, service string) (lifecycle.OperatorResult, error) {
	return client.PauseWithOptions(ctx, service, lifecycle.PauseOptions{})
}

func (client *Client) PauseWithOptions(ctx context.Context, service string, options lifecycle.PauseOptions) (lifecycle.OperatorResult, error) {
	args := url.Values{}
	if options.KeepPort {
		args.Set("keep_port", "true")
	}
	return perform[lifecycle.OperatorResult](ctx, client, http.MethodPost, "/services/"+service+"/pause", args, nil)
}

func (client *Client) Resume(ctx context.Context, service string) (lifecycle.OperatorResult, error) {
	return perform[lifecycle.OperatorResult](ctx, client, http.MethodPost, "/services/"+service+"/resume", nil, nil)
}

func (client *Client) ReleaseReservation(ctx context.Context, service string) (lifecycle.OperatorResult, error) {
	return perform[lifecycle.OperatorResult](ctx, client, http.MethodPost, "/services/"+service+"/release-reservation", nil, nil)
}

func (client *Client) ReleaseReservationByID(ctx context.Context, id uint64) (lifecycle.OperatorResult, error) {
	return perform[lifecycle.OperatorResult](ctx, client, http.MethodPost, "/reservations/"+strconv.FormatUint(id, 10)+"/release", nil, nil)
}

func (client *Client) Reservations(ctx context.Context) ([]state.Reservation, error) {
	return perform[[]state.Reservation](ctx, client, http.MethodGet, "/reservations", nil, nil)
}

func (client *Client) Plan(ctx context.Context, manifest graph.Manifest) (graph.Plan, error) {
	return perform[graph.Plan](ctx, client, http.MethodPost, "/plan", nil, manifest)
}

func (client *Client) Apply(ctx context.Context, manifest graph.Manifest) (graph.Plan, error) {
	return perform[graph.Plan](ctx, client, http.MethodPost, "/apply", nil, manifest)
}

func (client *Client) Inspect(ctx context.Context, service string, generation uint64) (lifecycle.Inspection, error) {
	args := make(url.Values)
	if generation > 0 {
		args.Set("generation", strconv.FormatUint(generation, 10))
	}
	return perform[lifecycle.Inspection](ctx, client, http.MethodGet, "/services/"+service+"/inspect", args, nil)
}
