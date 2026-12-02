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
	"time"

	"procanchorage/graph"
	"procanchorage/lifecycle"
	"procanchorage/state"
)

const apiVersion = "/v1"

type Server struct {
	http     *http.Server
	listener *net.UnixListener
}

func NewServer(directory string, supervisor *lifecycle.Supervisor) (*Server, error) {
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
	// The listener may not have entered http.Serve when shutdown begins.
	if listenErr := server.listener.Close(); !errors.Is(listenErr, net.ErrClosed) {
		err = errors.Join(err, listenErr)
	}
	return err
}

type handler struct{ supervisor *lifecycle.Supervisor }

func routes(supervisor *lifecycle.Supervisor) http.Handler {
	h := handler{supervisor}
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+apiVersion+"/status", h.status)
	mux.HandleFunc("GET "+apiVersion+"/snapshot", h.snapshot)
	mux.HandleFunc("GET "+apiVersion+"/topology", h.topology)
	mux.HandleFunc("GET "+apiVersion+"/events", h.events)
	mux.HandleFunc("GET "+apiVersion+"/listeners", h.listeners)
	mux.HandleFunc("GET "+apiVersion+"/reservations", h.reservations)
	mux.HandleFunc("GET "+apiVersion+"/owner", h.owner)
	mux.HandleFunc("GET "+apiVersion+"/services/{service}/process", h.process)
	mux.HandleFunc("GET "+apiVersion+"/services/{service}/inspect", h.inspect)
	mux.HandleFunc("GET "+apiVersion+"/services/{service}/logs", h.logs)
	mux.HandleFunc("POST "+apiVersion+"/services/{service}/pause", h.pause)
	mux.HandleFunc("POST "+apiVersion+"/services/{service}/resume", h.resume)
	mux.HandleFunc("POST "+apiVersion+"/services/{service}/release-reservation", h.releaseReservation)
	mux.HandleFunc("POST "+apiVersion+"/services/{service}/reservations/release", h.releaseReservation)
	mux.HandleFunc("POST "+apiVersion+"/services/{service}/unreserve", h.releaseReservation)
	mux.HandleFunc("POST "+apiVersion+"/reservations/{id}/release", h.releaseReservationByID)
	mux.HandleFunc("POST "+apiVersion+"/plan", h.plan)
	mux.HandleFunc("POST "+apiVersion+"/apply", h.apply)
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Cache-Control", "no-store")
		ctx, cancel := context.WithTimeout(request.Context(), 10*time.Second)
		defer cancel()
		mux.ServeHTTP(writer, request.WithContext(ctx))
	})
}

func (h handler) status(writer http.ResponseWriter, request *http.Request) {
	result, err := h.supervisor.Status(request.Context())
	respond(writer, result, err)
}

func (h handler) snapshot(writer http.ResponseWriter, request *http.Request) {
	result, err := h.supervisor.Snapshot(request.Context())
	respond(writer, result, err)
}

func (h handler) topology(writer http.ResponseWriter, request *http.Request) {
	result, err := h.supervisor.Topology(request.Context())
	respond(writer, result, err)
}

func (h handler) events(writer http.ResponseWriter, request *http.Request) {
	values, err := strictQuery(request, "service", "after", "limit")
	if err != nil {
		respond(writer, nil, err)
		return
	}
	service, after, limit, err := pageQuery(values)
	if err != nil {
		respond(writer, nil, err)
		return
	}
	result, err := h.supervisor.History(request.Context(), state.HistoryQuery{Service: service, After: after, Limit: limit})
	respond(writer, result, err)
}

func (h handler) listeners(writer http.ResponseWriter, request *http.Request) {
	values, err := strictQuery(request, "service", "after", "limit", "address", "retired")
	if err != nil {
		respond(writer, nil, err)
		return
	}
	service, after, limit, err := pageQuery(values)
	if err != nil {
		respond(writer, nil, err)
		return
	}
	query := state.ListenerQuery{Service: service, After: after, Limit: limit}
	if raw := values.Get("address"); raw != "" {
		query.Address, err = state.ParseOwnerAddress(raw)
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
	result, err := h.supervisor.Listeners(request.Context(), query)
	respond(writer, result, err)
}

func (h handler) owner(writer http.ResponseWriter, request *http.Request) {
	values, err := strictQuery(request, "address")
	if err != nil {
		respond(writer, nil, err)
		return
	}
	address, err := state.ParseOwnerAddress(values.Get("address"))
	if err != nil {
		respond(writer, nil, invalid(err.Error()))
		return
	}
	result, err := h.supervisor.Owner(request.Context(), address)
	respond(writer, result, err)
}

func (h handler) process(writer http.ResponseWriter, request *http.Request) {
	name, err := servicePath(request)
	if err != nil {
		respond(writer, nil, err)
		return
	}
	result, err := h.supervisor.Process(request.Context(), name)
	respond(writer, result, err)
}

func (h handler) logs(writer http.ResponseWriter, request *http.Request) {
	name, err := servicePath(request)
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
	after, err := state.ParseAfter(values.Get("after"))
	if err != nil {
		respond(writer, nil, invalid(err.Error()))
		return
	}
	result, err := h.supervisor.Logs(request.Context(), name, generation, after)
	respond(writer, result, err)
}

func (h handler) pause(writer http.ResponseWriter, request *http.Request) {
	h.operator(writer, request, true)
}

func (h handler) resume(writer http.ResponseWriter, request *http.Request) {
	h.operator(writer, request, false)
}

// pauseOptionsFromRequest accepts the retention choice from either the
// canonical query parameter (keep_port=true), common aliases, or a small JSON
// body such as {"keep_port":true} / {"reserve":true}. The legacy empty-body
// pause remains valid and defaults to no reservation.
func pauseOptionsFromRequest(request *http.Request) (lifecycle.PauseOptions, error) {
	options := lifecycle.PauseOptions{}
	query := request.URL.Query()
	for _, key := range []string{"keep_port", "keep-port", "keep_listener", "keep-listener", "keep_listen", "keep-listen",
		"reserve_port", "reserve-port", "reserve_listener", "reserve-listener", "reserve", "keep"} {
		raw := query.Get(key)
		if raw == "" {
			continue
		}
		value, err := strconv.ParseBool(raw)
		if err != nil {
			return options, invalid(fmt.Sprintf("query parameter %q must be true or false", key))
		}
		options.KeepPort = options.KeepPort || value
	}
	if request.Body != nil {
		raw, readErr := io.ReadAll(io.LimitReader(request.Body, 4<<10+1))
		if readErr != nil {
			return options, invalid("cannot read operator options body")
		}
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) == 0 {
			return options, nil
		}
		switch string(trimmed) {
		case "true":
			options.KeepPort = true
			return options, nil
		case "false":
			return options, nil
		}
		var fields map[string]any
		if err := json.Unmarshal(trimmed, &fields); err != nil {
			return options, invalid("operator options body must be a JSON object")
		}
		for _, key := range []string{"keep_port", "keepPort", "keep-port", "keep_listener", "keepListener",
			"keep_listen", "keepListen", "reserve_port", "reservePort", "reserve_listener", "reserveListener",
			"reserve", "keep_port_on_pause", "reserve_on_pause"} {
			value, present := fields[key]
			if !present {
				continue
			}
			boolean, ok := value.(bool)
			if !ok {
				return options, invalid(fmt.Sprintf("operator option %q must be a boolean", key))
			}
			options.KeepPort = options.KeepPort || boolean
		}
	}
	return options, nil
}

func (h handler) operator(writer http.ResponseWriter, request *http.Request, paused bool) {
	name, err := servicePath(request)
	if err != nil {
		respond(writer, nil, err)
		return
	}
	if paused {
		options, optionsErr := pauseOptionsFromRequest(request)
		if optionsErr != nil {
			respond(writer, nil, optionsErr)
			return
		}
		var result lifecycle.OperatorResult
		result, err = h.supervisor.PauseWithOptions(request.Context(), name, options)
		respond(writer, result, err)
		return
	}
	// Resume historically rejected request bodies; keep that contract.
	var body [1]byte
	count, readErr := request.Body.Read(body[:])
	if count != 0 || readErr != io.EOF {
		respond(writer, nil, invalid("operator action does not accept a request body"))
		return
	}
	result, err := h.supervisor.Resume(request.Context(), name)
	respond(writer, result, err)
}

func (h handler) reservations(writer http.ResponseWriter, request *http.Request) {
	result, err := h.supervisor.Reservations(request.Context())
	respond(writer, result, err)
}

func (h handler) releaseReservation(writer http.ResponseWriter, request *http.Request) {
	name, err := servicePath(request)
	if err != nil {
		respond(writer, nil, err)
		return
	}
	result, err := h.supervisor.ReleaseReservation(request.Context(), name)
	respond(writer, result, err)
}

func (h handler) releaseReservationByID(writer http.ResponseWriter, request *http.Request) {
	raw := request.PathValue("id")
	id, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || id == 0 {
		respond(writer, nil, invalid("reservation id must be a positive integer"))
		return
	}
	result, err := h.supervisor.ReleaseReservationByID(request.Context(), id)
	respond(writer, result, err)
}

func (h handler) plan(writer http.ResponseWriter, request *http.Request) {
	h.manifest(writer, request, false)
}

func (h handler) apply(writer http.ResponseWriter, request *http.Request) {
	h.manifest(writer, request, true)
}

func (h handler) manifest(writer http.ResponseWriter, request *http.Request, apply bool) {
	body := http.MaxBytesReader(writer, request.Body, graph.MaxManifest+1)
	defer body.Close()
	manifest, err := graph.Decode(body)
	if err != nil {
		respond(writer, nil, &lifecycle.Problem{Kind: "invalid-manifest", Message: err.Error()})
		return
	}
	var result graph.Plan
	if apply {
		result, err = h.supervisor.Apply(request.Context(), manifest)
	} else {
		result, err = h.supervisor.Plan(request.Context(), manifest)
	}
	respond(writer, result, err)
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
	for _, key := range graph.Names(values) {
		if !allowed[key] || len(values[key]) != 1 {
			return nil, invalid(fmt.Sprintf("unknown or repeated query parameter %q", key))
		}
	}
	return values, nil
}

func pageQuery(values url.Values) (string, uint64, int, error) {
	service := values.Get("service")
	if service != "" && !graph.ValidName(service) {
		return "", 0, 0, invalid("invalid service name")
	}
	after, err := state.ParseAfter(values.Get("after"))
	if err != nil {
		return "", 0, 0, invalid(err.Error())
	}
	limit, err := state.ParseLimit(values.Get("limit"))
	if err != nil {
		return "", 0, 0, invalid(err.Error())
	}
	return service, after, limit, nil
}

func servicePath(request *http.Request) (string, error) {
	name := request.PathValue("service")
	if !graph.ValidName(name) {
		return "", invalid("invalid service name")
	}
	return name, nil
}

func invalid(message string) error {
	return &lifecycle.Problem{Kind: "bad-request", Message: message}
}

func respond(writer http.ResponseWriter, value any, err error) {
	status := http.StatusOK
	if err != nil {
		var problem *lifecycle.Problem
		switch {
		case errors.As(err, &problem):
			status = statusFor(problem.Kind)
		case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
			status = http.StatusGatewayTimeout
			problem = &lifecycle.Problem{Kind: "deadline", Message: "supervisor request exceeded its deadline"}
		default:
			status = http.StatusInternalServerError
			problem = &lifecycle.Problem{Kind: "internal", Message: err.Error()}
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
	case "revision-conflict", "reservation-conflict":
		return http.StatusConflict
	case "not-running", "not-found":
		return http.StatusNotFound
	case "unavailable":
		return http.StatusServiceUnavailable
	default:
		return http.StatusInternalServerError
	}
}

func (h handler) inspect(writer http.ResponseWriter, request *http.Request) {
	name, err := servicePath(request)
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
	result, err := h.supervisor.Inspect(request.Context(), name, generation)
	respond(writer, result, err)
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
