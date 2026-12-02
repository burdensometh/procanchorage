package main

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"procanchorage/graph"
	"procanchorage/lifecycle"
	"procanchorage/lifecycle/local"
	"procanchorage/state"
)

func (app application) show(ctx context.Context, name string, args []string) error {
	flags := app.flags(name, "Print the requested online v1 resource as JSON.")
	opts := bindConnection(flags)
	if err := parseFlags(flags, args); err != nil {
		return ignoreHelp(err)
	}
	data, err := withClient(ctx, opts, func(ctx context.Context, client *local.Client) (any, error) {
		switch name {
		case "topology":
			return client.Topology(ctx)
		case "snapshot":
			return client.Snapshot(ctx)
		default:
			return client.Status(ctx)
		}
	})
	return output(app, data, err)
}

func (app application) pages(ctx context.Context, name string, args []string) error {
	flags := app.flags(name, "Print a page of ordered v1 evidence. Pass the returned cursor as --after.")
	opts := bindConnection(flags)
	service := flags.String("service", "", "filter by service name")
	after := flags.Uint64("after", 0, "start after this receipt or listener ID")
	limit := flags.Int("limit", state.MaxHistoryQuery, "maximum page length")
	var address *string
	var retired *bool
	if name == "listeners" {
		address = flags.String("address", "", "filter by loopback endpoint")
		retired = flags.Bool("retired", false, "include retired listener leases")
	}
	if err := parseFlags(flags, args); err != nil {
		return ignoreHelp(err)
	}
	if *service != "" && !graph.ValidName(*service) {
		return fmt.Errorf("%w: invalid service name", errUsage)
	}
	if *limit < 1 || *limit > state.MaxHistoryQuery {
		return fmt.Errorf("%w: limit must be in [1, %d]", errUsage, state.MaxHistoryQuery)
	}
	data, err := withClient(ctx, opts, func(ctx context.Context, client *local.Client) (any, error) {
		if name == "events" {
			return client.Events(ctx, state.HistoryQuery{Service: *service, After: *after, Limit: *limit})
		}
		return client.Listeners(ctx, state.ListenerQuery{
			Service: *service, Address: *address, Retired: *retired, After: *after, Limit: *limit,
		})
	})
	return output(app, data, err)
}

func (app application) lookup(ctx context.Context, name string, args []string) error {
	flags := app.flags(name, "Print a currently observed resource and its generation.")
	opts := bindConnection(flags)
	var subject *string
	if name == "owner" {
		subject = flags.String("address", "", "numeric loopback endpoint to look up")
	} else {
		subject = flags.String("service", "", "managed service name")
	}
	if err := parseFlags(flags, args); err != nil {
		return ignoreHelp(err)
	}
	data, err := withClient(ctx, opts, func(ctx context.Context, client *local.Client) (any, error) {
		if name == "owner" {
			address, err := state.ParseOwnerAddress(*subject)
			if err != nil {
				return nil, err
			}
			return client.Owner(ctx, address)
		}
		if !graph.ValidName(*subject) {
			return nil, fmt.Errorf("%w: valid --service is required", errUsage)
		}
		return client.Process(ctx, *subject)
	})
	return output(app, data, err)
}

func (app application) logs(ctx context.Context, args []string) error {
	flags := app.flags("logs", "Read a bounded buffer of output from a supervised generation.")
	opts := bindConnection(flags)
	service := flags.String("service", "", "managed service name")
	generation := flags.Uint64("generation", 0, "specific generation, or omit to select the latest")
	after := flags.Uint64("after", 0, "start reading at a byte offset")
	raw := flags.Bool("raw", false, "write child bytes directly instead of base64 in JSON")
	if err := parseFlags(flags, args); err != nil {
		return ignoreHelp(err)
	}
	if !graph.ValidName(*service) {
		return fmt.Errorf("%w: valid --service is required", errUsage)
	}
	data, err := withClient(ctx, opts, func(ctx context.Context, client *local.Client) (any, error) {
		page, err := client.Logs(ctx, *service, *generation, *after)
		if err != nil || !*raw {
			return page, err
		}
		if page.Lost {
			fmt.Fprintf(app.err, "Older child output is no longer buffered. First available offset is %d.\n", page.First)
		}
		_, err = app.out.Write(page.Data)
		return nil, err
	})
	if *raw {
		return err
	}
	return output(app, data, err)
}

func (app application) modifyManifest(ctx context.Context, name string, args []string) error {
	flags := app.flags(name, "Submit a normalized v1 manifest to the local supervisor.")
	opts := bindConnection(flags)
	path := flags.String("manifest", "", "v1 manifest JSON path, or - for standard input")
	if err := parseFlags(flags, args); err != nil {
		return ignoreHelp(err)
	}
	manifest, err := app.manifest(*path)
	if err != nil {
		return err
	}
	data, err := withClient(ctx, opts, func(ctx context.Context, client *local.Client) (graph.Plan, error) {
		if name == "plan" {
			return client.Plan(ctx, manifest)
		}
		return client.Apply(ctx, manifest)
	})
	return output(app, data, err)
}

func (app application) changeService(ctx context.Context, name string, args []string) error {
	flags := app.flags(name, "Change one service's operator intent. The supervisor converges after acceptance.")
	opts := bindConnection(flags)
	service := flags.String("service", "", "managed service name")
	keepPort := flags.Bool("keep-port", false, "pause while retaining the service's fixed loopback port as a reservation")
	reservePort := flags.Bool("reserve-port", false, "alias for --keep-port")
	reserve := flags.Bool("reserve", false, "alias for --keep-port")
	keepListener := flags.Bool("keep-listener", false, "alias for --keep-port")
	keepListen := flags.Bool("keep-listen", false, "alias for --keep-port")
	if err := parseFlags(flags, args); err != nil {
		return ignoreHelp(err)
	}
	if !graph.ValidName(*service) {
		return fmt.Errorf("%w: valid --service is required", errUsage)
	}
	data, err := withClient(ctx, opts, func(ctx context.Context, client *local.Client) (lifecycle.OperatorResult, error) {
		if name == "pause" {
			return client.PauseWithOptions(ctx, *service, lifecycle.PauseOptions{
				KeepPort: *keepPort || *reservePort || *reserve || *keepListener || *keepListen,
			})
		}
		return client.Resume(ctx, *service)
	})
	return output(app, data, err)
}

func (app application) releaseReservationCommand(ctx context.Context, name string, args []string) error {
	flags := app.flags(name, "Release a paused service's retained loopback port reservation; the service stays paused.")
	opts := bindConnection(flags)
	service := flags.String("service", "", "managed service whose reservation to release")
	id := flags.Uint64("reservation", 0, "reservation id to release instead of the service's current reservation")
	if err := parseFlags(flags, args); err != nil {
		return ignoreHelp(err)
	}
	data, err := withClient(ctx, opts, func(ctx context.Context, client *local.Client) (lifecycle.OperatorResult, error) {
		if *id != 0 {
			return client.ReleaseReservationByID(ctx, *id)
		}
		if !graph.ValidName(*service) {
			return lifecycle.OperatorResult{}, fmt.Errorf("%w: valid --service or --reservation is required", errUsage)
		}
		return client.ReleaseReservation(ctx, *service)
	})
	return output(app, data, err)
}

func (app application) listReservations(ctx context.Context, args []string) error {
	flags := app.flags("reservations", "Print the durable loopback port reservations held for paused services.")
	opts := bindConnection(flags)
	if err := parseFlags(flags, args); err != nil {
		return ignoreHelp(err)
	}
	data, err := withClient(ctx, opts, func(ctx context.Context, client *local.Client) ([]state.Reservation, error) {
		return client.Reservations(ctx)
	})
	return output(app, data, err)
}

type serviceSet []string

func (items *serviceSet) String() string { return strings.Join(*items, ",") }

func (items *serviceSet) Set(raw string) error {
	for _, item := range strings.Split(raw, ",") {
		if !graph.ValidName(item) {
			return fmt.Errorf("invalid service name %q", item)
		}
		if !slices.Contains(*items, item) {
			*items = append(*items, item)
		}
	}
	return nil
}

func (app application) await(ctx context.Context, args []string) error {
	flags := app.flags("wait", "Poll the local supervisor and print the first view satisfying the conditions.")
	opts := bindConnection(flags)
	var services serviceSet
	flags.Var(&services, "service", "service name, repeat or comma-separate for more")
	phase := flags.String("phase", "ready", "ready, stopped, paused, reserved, reservation-conflict, disabled, blocked, halted or backoff")
	minimum := flags.Uint64("revision", 0, "minimum accepted manifest revision")
	every := flags.Duration("interval", 40*time.Millisecond, "poll interval")
	if err := parseFlags(flags, args); err != nil {
		return ignoreHelp(err)
	}
	switch *phase {
	case "ready", "stopped", "paused", "reserved", "reservation-conflict", "disabled", "blocked", "halted", "backoff":
	default:
		return fmt.Errorf("%w: invalid wait phase %q", errUsage, *phase)
	}
	if *every < 10*time.Millisecond || *every > 5*time.Second {
		return fmt.Errorf("%w: poll interval must be between 10ms and 5s", errUsage)
	}
	options := waitOptions{minimum: *minimum, phase: *phase, services: services, interval: *every}
	data, err := withClient(ctx, opts, func(ctx context.Context, client *local.Client) (lifecycle.View, error) {
		return waitFor(ctx, client, options)
	})
	return output(app, data, err)
}

type waitOptions struct {
	minimum  uint64
	phase    string
	services serviceSet
	interval time.Duration
}

func waitFor(ctx context.Context, client *local.Client, options waitOptions) (lifecycle.View, error) {
	ticker := time.NewTicker(options.interval)
	defer ticker.Stop()
	var last string
	for {
		view, err := client.Status(ctx)
		if err == nil {
			satisfied, pending := options.matches(view)
			if satisfied {
				return view, nil
			}
			last = strings.Join(pending, ", ")
		} else {
			last = err.Error()
		}
		select {
		case <-ctx.Done():
			return lifecycle.View{}, fmt.Errorf("wait for %s: %w (last observation %s)", options.phase, ctx.Err(), last)
		case <-ticker.C:
		}
	}
}

func (options waitOptions) matches(view lifecycle.View) (bool, []string) {
	if view.Revision < options.minimum {
		return false, []string{fmt.Sprintf("revision %d", view.Revision)}
	}
	seen := make(map[string]bool, len(view.Services))
	var pending []string
	for _, service := range view.Services {
		if len(options.services) == 0 && options.phase == "ready" && !service.Desired {
			continue
		}
		if len(options.services) != 0 && !slices.Contains(options.services, service.Name) {
			continue
		}
		seen[service.Name] = true
		if !phaseMatches(service, options.phase) {
			pending = append(pending, service.Name+"="+service.Phase)
		}
	}
	for _, name := range options.services {
		if !seen[name] {
			pending = append(pending, name+"=absent")
		}
	}
	return len(pending) == 0, pending
}

func phaseMatches(service lifecycle.ServiceView, phase string) bool {
	if phase == "ready" {
		return service.Phase == phase && service.Endpoint != ""
	}
	if phase == "stopped" {
		return service.Instance == nil || !service.Instance.Phase.Active()
	}
	return service.Phase == phase
}
