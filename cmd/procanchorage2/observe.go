package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"procanchorage/graph2"
	"procanchorage/lifecycle2"
	"procanchorage/lifecycle2/local2"
	"procanchorage/state2"
)

func (app application) show(ctx context.Context, args []string, name string) error {
	flags := app.flags(name, "Print the requested online v2 resource as JSON.")
	opts := bindConnection(flags)
	if err := parseFlags(flags, args); err != nil {
		return ignoreHelp(err)
	}
	data, err := withClient(ctx, opts, func(ctx context.Context, client *local2.Client) (any, error) {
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

func (app application) pages(ctx context.Context, args []string, name string) error {
	flags := app.flags(name, "Print a page of ordered v2 evidence. Pass the returned cursor as --after.")
	opts := bindConnection(flags)
	service := flags.String("service", "", "filter by service ref (bare name or domain/name)")
	after := flags.Uint64("after", 0, "start after this receipt or listener ID")
	limit := flags.Int("limit", state2.MaxHistoryQuery, "maximum page length")
	var address *string
	var retired *bool
	if name == "listeners" {
		address = flags.String("address", "", "filter by loopback endpoint")
		retired = flags.Bool("retired", false, "include retired listener leases")
	}
	if err := parseFlags(flags, args); err != nil {
		return ignoreHelp(err)
	}
	var ref graph2.Ref
	if *service != "" {
		parsed, err := graph2.In(*service, graph2.DefaultDomain)
		if err != nil {
			return fmt.Errorf("%w: invalid service ref: %v", errUsage, err)
		}
		ref = parsed
	}
	if *limit < 1 || *limit > state2.MaxHistoryQuery {
		return fmt.Errorf("%w: limit must be in [1, %d]", errUsage, state2.MaxHistoryQuery)
	}
	data, err := withClient(ctx, opts, func(ctx context.Context, client *local2.Client) (any, error) {
		if name == "events" {
			return client.Events(ctx, state2.HistoryQuery{Service: ref, After: *after, Limit: *limit})
		}
		return client.Listeners(ctx, state2.ListenerQuery{
			Service: ref, Address: *address, Retired: *retired, After: *after, Limit: *limit,
		})
	})
	return output(app, data, err)
}

func (app application) lookup(ctx context.Context, args []string, name string) error {
	flags := app.flags(name, "Print a currently observed resource and its generation.")
	opts := bindConnection(flags)
	var subject *string
	if name == "owner" {
		subject = flags.String("address", "", "numeric loopback endpoint to look up")
	} else {
		subject = flags.String("service", "", "managed service ref")
	}
	if err := parseFlags(flags, args); err != nil {
		return ignoreHelp(err)
	}
	data, err := withClient(ctx, opts, func(ctx context.Context, client *local2.Client) (any, error) {
		if name == "owner" {
			address, err := state2.ParseOwnerAddress(*subject)
			if err != nil {
				return nil, err
			}
			return client.Owner(ctx, address)
		}
		ref, err := parseRef(*subject)
		if err != nil {
			return nil, err
		}
		return client.Process(ctx, ref)
	})
	return output(app, data, err)
}

func (app application) logs(ctx context.Context, args []string) error {
	flags := app.flags("logs", "Read a bounded buffer of output from a supervised generation.")
	opts := bindConnection(flags)
	service := flags.String("service", "", "managed service ref")
	generation := flags.Uint64("generation", 0, "specific generation, or omit to select the latest")
	after := flags.Uint64("after", 0, "start reading at a byte offset")
	raw := flags.Bool("raw", false, "write child bytes directly instead of base64 in JSON")
	if err := parseFlags(flags, args); err != nil {
		return ignoreHelp(err)
	}
	ref, err := parseRef(*service)
	if err != nil {
		return err
	}
	data, err := withClient(ctx, opts, func(ctx context.Context, client *local2.Client) (any, error) {
		page, err := client.Logs(ctx, ref, *generation, *after)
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

func (app application) inspect(ctx context.Context, args []string) error {
	flags := app.flags("inspect", "Trace one service generation through retained v2 receipts, listener and process evidence.")
	opts := bindConnection(flags)
	service := flags.String("service", "", "managed service ref")
	generation := flags.Uint64("generation", 0, "specific generation or omit to select the latest")
	offline := flags.Bool("offline", false, "read the persisted v2 document directly")
	if err := parseFlags(flags, args); err != nil {
		return ignoreHelp(err)
	}
	ref, err := parseRef(*service)
	if err != nil {
		return err
	}
	if *offline {
		snapshot, err := state2.Read(opts.directory)
		if err != nil {
			return err
		}
		report, present := state2.Inspect(snapshot, ref, *generation, time.Now())
		if !present {
			return errors.New("no declaration or retained receipts for that service generation")
		}
		return app.write(report)
	}
	data, err := withClient(ctx, opts, func(ctx context.Context, client *local2.Client) (any, error) {
		return client.Inspect(ctx, ref, *generation)
	})
	return output(app, data, err)
}

func (app application) modifyManifest(ctx context.Context, args []string, name string) error {
	flags := app.flags(name, "Submit a normalized v2 manifest to the local supervisor.")
	opts := bindConnection(flags)
	path := flags.String("manifest", "", "v2 manifest JSON path, or - for standard input")
	if err := parseFlags(flags, args); err != nil {
		return ignoreHelp(err)
	}
	manifest, err := app.manifest(*path)
	if err != nil {
		return err
	}
	data, err := withClient(ctx, opts, func(ctx context.Context, client *local2.Client) (graph2.Plan, error) {
		if name == "plan" {
			return client.Plan(ctx, manifest)
		}
		return client.Apply(ctx, manifest)
	})
	return output(app, data, err)
}

func (app application) changeService(ctx context.Context, args []string, name string) error {
	flags := app.flags(name, "Change one service's operator intent. The supervisor converges after acceptance.")
	opts := bindConnection(flags)
	service := flags.String("service", "", "managed service ref")
	if err := parseFlags(flags, args); err != nil {
		return ignoreHelp(err)
	}
	ref, err := parseRef(*service)
	if err != nil {
		return err
	}
	data, err := withClient(ctx, opts, func(ctx context.Context, client *local2.Client) (lifecycle2.OperatorResult, error) {
		if name == "pause" {
			return client.Pause(ctx, ref)
		}
		return client.Resume(ctx, ref)
	})
	return output(app, data, err)
}

type refSet []graph2.Ref

func (items *refSet) String() string {
	parts := make([]string, len(*items))
	for i, ref := range *items {
		parts[i] = ref.Qualified()
	}
	return strings.Join(parts, ",")
}

func (items *refSet) Set(raw string) error {
	for _, item := range strings.Split(raw, ",") {
		ref, err := graph2.In(item, graph2.DefaultDomain)
		if err != nil {
			return fmt.Errorf("invalid service ref %q", item)
		}
		if !slices.Contains(*items, ref) {
			*items = append(*items, ref)
		}
	}
	return nil
}

func (app application) await(ctx context.Context, args []string) error {
	flags := app.flags("wait", "Poll the local supervisor and print the first view satisfying the conditions.")
	opts := bindConnection(flags)
	var services refSet
	flags.Var(&services, "service", "service ref, repeat or comma-separate for more")
	phase := flags.String("phase", "ready", "ready, stopped, paused, disabled, blocked, halted or backoff")
	minimum := flags.Uint64("revision", 0, "minimum accepted manifest revision")
	every := flags.Duration("interval", 40*time.Millisecond, "poll interval")
	if err := parseFlags(flags, args); err != nil {
		return ignoreHelp(err)
	}
	switch *phase {
	case "ready", "stopped", "paused", "disabled", "blocked", "halted", "backoff":
	default:
		return fmt.Errorf("%w: invalid wait phase %q", errUsage, *phase)
	}
	if *every < 10*time.Millisecond || *every > 5*time.Second {
		return fmt.Errorf("%w: poll interval must be between 10ms and 5s", errUsage)
	}
	options := waitOptions{minimum: *minimum, phase: *phase, services: services, interval: *every}
	data, err := withClient(ctx, opts, func(ctx context.Context, client *local2.Client) (lifecycle2.View, error) {
		return waitFor(ctx, client, options)
	})
	return output(app, data, err)
}

type waitOptions struct {
	minimum  uint64
	phase    string
	services refSet
	interval time.Duration
}

func waitFor(ctx context.Context, client *local2.Client, options waitOptions) (lifecycle2.View, error) {
	ticker := time.NewTicker(options.interval)
	defer ticker.Stop()
	var last string
	for {
		view, err := client.Status(ctx)
		if err == nil {
			if satisfied, pending := options.matches(view); satisfied {
				return view, nil
			} else {
				last = strings.Join(pending, ", ")
			}
		} else {
			last = err.Error()
		}
		select {
		case <-ctx.Done():
			return lifecycle2.View{}, fmt.Errorf("wait for %s: %w (last observation %s)", options.phase, ctx.Err(), last)
		case <-ticker.C:
		}
	}
}

func (options waitOptions) matches(view lifecycle2.View) (bool, []string) {
	if view.Revision < options.minimum {
		return false, []string{fmt.Sprintf("revision %d", view.Revision)}
	}
	seen := make(map[graph2.Ref]bool, len(view.Services))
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
			pending = append(pending, service.Name.Qualified()+"="+service.Phase)
		}
	}
	for _, ref := range options.services {
		if !seen[ref] {
			pending = append(pending, ref.Qualified()+"=absent")
		}
	}
	return len(pending) == 0, pending
}

func phaseMatches(service lifecycle2.ServiceView, phase string) bool {
	if phase == "ready" {
		return service.Phase == phase && service.Endpoint != ""
	}
	if phase == "stopped" {
		return service.Instance == nil || !service.Instance.Phase.Active()
	}
	return service.Phase == phase
}
