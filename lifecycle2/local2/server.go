// Package local2 exposes the version 2 supervisor over a private Unix socket
// using a /v2 HTTP API. Service path and query parameters are domain-qualified
// refs; a bare name is rejected for operator calls that lack a domain context.
package local2

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"procanchorage/graph2"
	"procanchorage/lifecycle2"
	"procanchorage/state2"
)

const apiVersion = "/v2"

type Server struct {
	http     *http.Server
	listener *net.UnixListener
}

func NewServer(directory string, supervisor *lifecycle2.Supervisor) (*Server, error) {
	listener, err := listen(directory)
	if err != nil {
		return nil, err
	}
	server := &http.Server{
		Handler:           routes(supervisor),
		ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 12 * time.Second,
		WriteTimeout: 15 * time.Second, IdleTimeout: 10 * time.Second,
		MaxHeaderBytes: 8 << 10,
	}
	return &Server{http: server, listener: listener}, nil
}

func (server *Server) Serve() error {
	err := server.http.Serve(server.listener)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func (server *Server) Shutdown(ctx context.Context) error {
	err := server.http.Shutdown(ctx)
	if err != nil {
		err = errors.Join(err, server.http.Close())
	}
	if listenErr := server.listener.Close(); !errors.Is(listenErr, net.ErrClosed) {
		err = errors.Join(err, listenErr)
	}
	return err
}

type handler struct{ supervisor *lifecycle2.Supervisor }

func routes(supervisor *lifecycle2.Supervisor) http.Handler {
	h := handler{supervisor}
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+apiVersion+"/status", h.status)
	mux.HandleFunc("GET "+apiVersion+"/snapshot", h.snapshot)
	mux.HandleFunc("GET "+apiVersion+"/topology", h.topology)
	mux.HandleFunc("GET "+apiVersion+"/events", h.events)
	mux.HandleFunc("GET "+apiVersion+"/listeners", h.listeners)
	mux.HandleFunc("GET "+apiVersion+"/owner", h.owner)
	mux.HandleFunc("GET "+apiVersion+"/services/{service}/process", h.process)
	mux.HandleFunc("GET "+apiVersion+"/services/{service}/inspect", h.inspect)
	mux.HandleFunc("GET "+apiVersion+"/services/{service}/logs", h.logs)
	mux.HandleFunc("POST "+apiVersion+"/services/{service}/pause", h.pause)
	mux.HandleFunc("POST "+apiVersion+"/services/{service}/resume", h.resume)
	mux.HandleFunc("POST "+apiVersion+"/plan", h.plan)
	mux.HandleFunc("POST "+apiVersion+"/apply", h.apply)
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Cache-Control", "no-store")
		ctx, cancel := context.WithTimeout(request.Context(), 10*time.Second)
		defer cancel()
		mux.ServeHTTP(writer, request.WithContext(ctx))
	})
}

func (h handler) status(w http.ResponseWriter, r *http.Request) {
	value, err := h.supervisor.Status(r.Context())
	respond(w, value, err)
}
func (h handler) snapshot(w http.ResponseWriter, r *http.Request) {
	value, err := h.supervisor.Snapshot(r.Context())
	respond(w, value, err)
}
func (h handler) topology(w http.ResponseWriter, r *http.Request) {
	value, err := h.supervisor.Topology(r.Context())
	respond(w, value, err)
}

func (h handler) events(writer http.ResponseWriter, request *http.Request) {
	values, err := strictQuery(request, "service", "after", "limit")
	if err != nil {
		respond(writer, nil, err)
		return
	}
	ref, after, limit, err := pageQuery(values)
	if err != nil {
		respond(writer, nil, err)
		return
	}
	value, err := h.supervisor.History(request.Context(), state2.HistoryQuery{Service: ref, After: after, Limit: limit})
	respond(writer, value, err)
}

func (h handler) listeners(writer http.ResponseWriter, request *http.Request) {
	values, err := strictQuery(request, "service", "after", "limit", "address", "retired")
	if err != nil {
		respond(writer, nil, err)
		return
	}
	ref, after, limit, err := pageQuery(values)
	if err != nil {
		respond(writer, nil, err)
		return
	}
	query := state2.ListenerQuery{Service: ref, After: after, Limit: limit}
	if raw := values.Get("address"); raw != "" {
		query.Address, err = state2.ParseOwnerAddress(raw)
		if err != nil {
			respond(writer, nil, invalid(err.Error()))
			return
		}
	}
	switch raw := values.Get("retired"); raw {
	case "", "false":
	case "true":
		query.Retired = true
	default:
		respond(writer, nil, invalid("retired requires true or false"))
		return
	}
	value, err := h.supervisor.Listeners(request.Context(), query)
	respond(writer, value, err)
}

func (h handler) owner(writer http.ResponseWriter, request *http.Request) {
	values, err := strictQuery(request, "address")
	if err != nil {
		respond(writer, nil, err)
		return
	}
	address, err := state2.ParseOwnerAddress(values.Get("address"))
	if err != nil {
		respond(writer, nil, invalid(err.Error()))
		return
	}
	value, err := h.supervisor.Owner(request.Context(), address)
	respond(writer, value, err)
}

func (h handler) process(writer http.ResponseWriter, request *http.Request) {
	ref, err := refPath(request)
	if err != nil {
		respond(writer, nil, err)
		return
	}
	value, err := h.supervisor.Process(request.Context(), ref)
	respond(writer, value, err)
}

func (h handler) logs(writer http.ResponseWriter, request *http.Request) {
	ref, err := refPath(request)
	if err != nil {
		respond(writer, nil, err)
		return
	}
	values, err := strictQuery(request, "generation", "after")
	if err != nil {
		respond(writer, nil, err)
		return
	}
	var generation uint64
	if raw := values.Get("generation"); raw != "" {
		generation, err = strconv.ParseUint(raw, 10, 64)
		if err != nil || generation == 0 {
			respond(writer, nil, invalid("generation must be a positive integer"))
			return
		}
	}
	after, err := state2.ParseAfter(values.Get("after"))
	if err != nil {
		respond(writer, nil, invalid(err.Error()))
		return
	}
	value, err := h.supervisor.Logs(request.Context(), ref, generation, after)
	respond(writer, value, err)
}

func (h handler) pause(writer http.ResponseWriter, request *http.Request) {
	h.operator(writer, request, true)
}

func (h handler) resume(writer http.ResponseWriter, request *http.Request) {
	h.operator(writer, request, false)
}

func (h handler) operator(writer http.ResponseWriter, request *http.Request, paused bool) {
	ref, err := refPath(request)
	if err != nil {
		respond(writer, nil, err)
		return
	}
	var body [1]byte
	count, readErr := request.Body.Read(body[:])
	if count != 0 || readErr != io.EOF {
		respond(writer, nil, invalid("operator action does not accept a request body"))
		return
	}
	if paused {
		result, opErr := h.supervisor.Pause(request.Context(), ref)
		respond(writer, result, opErr)
		return
	}
	result, opErr := h.supervisor.Resume(request.Context(), ref)
	respond(writer, result, opErr)
}

func (h handler) plan(w http.ResponseWriter, r *http.Request)  { h.manifest(w, r, false) }
func (h handler) apply(w http.ResponseWriter, r *http.Request) { h.manifest(w, r, true) }

func (h handler) manifest(writer http.ResponseWriter, request *http.Request, apply bool) {
	body := http.MaxBytesReader(writer, request.Body, graph2.MaxManifest+1)
	defer body.Close()
	manifest, err := graph2.Decode(body)
	if err != nil {
		respond(writer, nil, &lifecycle2.Problem{Kind: "invalid-manifest", Message: err.Error()})
		return
	}
	if apply {
		result, applyErr := h.supervisor.Apply(request.Context(), manifest)
		respond(writer, result, applyErr)
		return
	}
	result, planErr := h.supervisor.Plan(request.Context(), manifest)
	respond(writer, result, planErr)
}

func (h handler) inspect(writer http.ResponseWriter, request *http.Request) {
	ref, err := refPath(request)
	if err != nil {
		respond(writer, nil, err)
		return
	}
	values, err := strictQuery(request, "generation")
	if err != nil {
		respond(writer, nil, err)
		return
	}
	generation, err := generationQuery(values)
	if err != nil {
		respond(writer, nil, err)
		return
	}
	report, inspectErr := h.supervisor.Inspect(request.Context(), ref, generation)
	respond(writer, report, inspectErr)
}

func strictQuery(request *http.Request, keys ...string) (url.Values, error) {
	values, err := url.ParseQuery(request.URL.RawQuery)
	if err != nil {
		return nil, invalid("malformed query parameters")
	}
	allowed := make(map[string]bool, len(keys))
	for _, key := range keys {
		allowed[key] = true
	}
	for _, key := range mapKeys(values) {
		if !allowed[key] || len(values[key]) != 1 {
			return nil, invalid("unknown or repeated query parameter " + strconv.Quote(key))
		}
	}
	return values, nil
}

func mapKeys(values url.Values) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	return keys
}

// pageQuery parses an optional service filter. A bare name is accepted here
// and bound to the default domain, matching the manifest's own bare-name rule;
// an explicit domain/name selects any domain.
func pageQuery(values url.Values) (graph2.Ref, uint64, int, error) {
	var ref graph2.Ref
	if raw := values.Get("service"); raw != "" {
		parsed, err := graph2.In(raw, graph2.DefaultDomain)
		if err != nil {
			return graph2.Ref{}, 0, 0, invalid("invalid service reference: " + err.Error())
		}
		ref = parsed
	}
	after, err := state2.ParseAfter(values.Get("after"))
	if err != nil {
		return graph2.Ref{}, 0, 0, invalid(err.Error())
	}
	limit, err := state2.ParseLimit(values.Get("limit"))
	if err != nil {
		return graph2.Ref{}, 0, 0, invalid(err.Error())
	}
	return ref, after, limit, nil
}

// pathRef renders a ref as a single URL path segment. Domain and name tokens
// never contain a dot, so "domain.name" is an unambiguous reversible encoding
// that keeps the service inside one segment for the ServeMux patterns.
func pathRef(ref graph2.Ref) string {
	return ref.Domain + "." + ref.Name
}

// parsePathRef restores a ref from a single path segment.
func parsePathRef(segment string) (graph2.Ref, error) {
	domain, name, found := strings.Cut(segment, ".")
	if !found || strings.Contains(name, ".") || !graph2.ValidDomain(domain) || !graph2.ValidName(name) {
		return graph2.Ref{}, fmt.Errorf("invalid service path reference %q", segment)
	}
	return graph2.Ref{Domain: domain, Name: name}, nil
}

func refPath(request *http.Request) (graph2.Ref, error) {
	ref, err := parsePathRef(request.PathValue("service"))
	if err != nil {
		return graph2.Ref{}, invalid("invalid service reference: " + err.Error())
	}
	return ref, nil
}

func generationQuery(values url.Values) (uint64, error) {
	raw := values.Get("generation")
	if raw == "" {
		return 0, nil
	}
	generation, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || generation == 0 {
		return 0, invalid("generation must be a positive integer")
	}
	return generation, nil
}

func invalid(message string) error {
	return &lifecycle2.Problem{Kind: "bad-request", Message: message}
}

func respond(writer http.ResponseWriter, value any, err error) {
	status := http.StatusOK
	if err != nil {
		var problem *lifecycle2.Problem
		switch {
		case errors.As(err, &problem):
			status = statusFor(problem.Kind)
		case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
			status = http.StatusGatewayTimeout
			problem = &lifecycle2.Problem{Kind: "deadline", Message: "supervisor request exceeded its deadline"}
		default:
			status = http.StatusInternalServerError
			problem = &lifecycle2.Problem{Kind: "internal", Message: err.Error()}
		}
		value = problem
	}
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(value)
}

func statusFor(kind string) int {
	switch kind {
	case "bad-request", "invalid-manifest", "invalid-topology":
		return http.StatusBadRequest
	case "revision-conflict":
		return http.StatusConflict
	case "not-running", "not-found":
		return http.StatusNotFound
	case "unavailable":
		return http.StatusServiceUnavailable
	default:
		return http.StatusInternalServerError
	}
}
