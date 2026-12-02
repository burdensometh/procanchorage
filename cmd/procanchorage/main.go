package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"procanchorage/graph"
	"procanchorage/lifecycle"
	"procanchorage/lifecycle/local"
	"procanchorage/state"
)

const defaultDirectory = "./var/procanchorage"

const usage = `Usage: procanchorage COMMAND [options]

Run the supervisor:
  serve             start or reopen the Linux supervisor with a private state directory
  validate          validate a manifest without starting a service

Inspect a running supervisor:
  status            show desired state, current services and counters
  topology          show active dependency edges and startup order
  snapshot          read the supervisor's current v1 state
  events            page through recent persisted receipts
  listeners         page through listener leases
  reservations      list loopback ports retained for paused services
  owner             query the current owner of a loopback endpoint
  process           observe a service PID in Linux procfs
  logs              read the child output buffer
  inspect           trace a generation through v1 state and Linux process evidence
  watch             follow persisted receipts as JSON lines
  wait              wait until selected services reach a phase

Change a running supervisor:
  plan              preview a revision without writing it
  apply             accept a new manifest revision
  pause             stop one service and its consumers (--keep-port retains a fixed port)
  resume            allow a service to start when dependencies become ready
  release-reservation
                    release a paused service's retained port reservation

Read a stopped or running state directory:
  read-state        decode and verify the on-disk v1 document
  export-manifest   print a copy of the persisted v1 launch manifest
  audit             compare durable active identities with current Linux processes

Use COMMAND --help for options.
`

var errUsage = errors.New("invalid command arguments")

type application struct {
	out io.Writer
	err io.Writer
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	app := application{out: os.Stdout, err: os.Stderr}
	if err := app.run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(app.err, err)
		if errors.Is(err, errUsage) {
			os.Exit(2)
		}
		os.Exit(1)
	}
}

func (app application) run(ctx context.Context, args []string) error {
	if len(args) == 0 || args[0] == "--help" || args[0] == "-h" || args[0] == "help" {
		_, err := fmt.Fprint(app.out, usage)
		return err
	}
	name, args := args[0], args[1:]
	switch name {
	case "serve":
		return app.serve(ctx, args)
	case "validate":
		return app.validate(args)
	case "read-state", "export-manifest", "audit":
		return app.disk(name, args)
	case "status", "topology", "snapshot":
		return app.show(ctx, name, args)
	case "events", "listeners":
		return app.pages(ctx, name, args)
	case "reservations":
		return app.listReservations(ctx, args)
	case "owner", "process":
		return app.lookup(ctx, name, args)
	case "inspect":
		return app.inspect(ctx, args)
	case "watch":
		return app.watch(ctx, args)
	case "logs":
		return app.logs(ctx, args)
	case "wait":
		return app.await(ctx, args)
	case "plan", "apply":
		return app.modifyManifest(ctx, name, args)
	case "pause", "resume":
		return app.changeService(ctx, name, args)
	case "release-reservation", "release-reserve", "unreserve", "release":
		return app.releaseReservationCommand(ctx, name, args)
	default:
		return fmt.Errorf("%w: unknown command %q. See --help", errUsage, name)
	}
}

func (app application) flags(name, description string) *flag.FlagSet {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(app.err)
	flags.Usage = func() {
		fmt.Fprintf(app.err, "Usage: procanchorage %s [options]\n%s\n", name, description)
		flags.PrintDefaults()
	}
	return flags
}

func parseFlags(flags *flag.FlagSet, args []string) error {
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("%w: unexpected positional arguments: %q", errUsage, flags.Args())
	}
	return nil
}

func (app application) write(value any) error {
	encoder := json.NewEncoder(app.out)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}

func output[T any](app application, result T, err error) error {
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return err
	}
	return app.write(result)
}

func (app application) manifest(path string) (graph.Manifest, error) {
	if path == "" {
		return graph.Manifest{}, fmt.Errorf("%w: --manifest is required", errUsage)
	}
	if path == "-" {
		return graph.Decode(os.Stdin)
	}
	file, err := os.Open(path)
	if err != nil {
		return graph.Manifest{}, err
	}
	defer file.Close()
	return graph.Decode(file)
}

type connectionOpts struct {
	directory string
	timeout   time.Duration
}

func bindConnection(flags *flag.FlagSet) *connectionOpts {
	opts := &connectionOpts{}
	flags.StringVar(&opts.directory, "state", defaultDirectory, "private supervisor state directory")
	flags.DurationVar(&opts.timeout, "timeout", 4*time.Second, "maximum command duration")
	return opts
}

func withClient[T any](ctx context.Context, opts *connectionOpts, run func(context.Context, *local.Client) (T, error)) (T, error) {
	var zero T
	if opts.timeout <= 0 || opts.timeout > 24*time.Hour {
		return zero, errors.New("timeout must be positive and at most 24h")
	}
	client, err := local.NewClient(opts.directory)
	if err != nil {
		return zero, err
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(ctx, opts.timeout)
	defer cancel()
	return run(ctx, client)
}

func (app application) serve(ctx context.Context, args []string) (result error) {
	flags := app.flags("serve", "Start with a v1 manifest or reopen the one saved in the state directory.")
	directory := flags.String("state", defaultDirectory, "private supervisor state directory")
	path := flags.String("manifest", "", "v1 manifest JSON path, or - for standard input")
	tick := flags.Duration("tick", 25*time.Millisecond, "reconciliation interval")
	if err := parseFlags(flags, args); err != nil {
		return ignoreHelp(err)
	}
	var manifest *graph.Manifest
	if *path != "" {
		decoded, err := app.manifest(*path)
		if err != nil {
			return err
		}
		manifest = &decoded
	}
	control, err := local.SocketPath(*directory)
	if err != nil {
		return err
	}
	store, err := state.OpenWriter(*directory)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, store.Close()) }()
	supervisor, err := lifecycle.Start(ctx, store, manifest, lifecycle.Options{Limits: lifecycle.Limits{Tick: *tick}})
	if err != nil {
		return err
	}
	server, err := local.NewServer(*directory, supervisor)
	if err != nil {
		return errors.Join(err, supervisor.Close())
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve() }()
	fmt.Fprintf(app.err, "ProcAnchorage control socket %s\n", control)
	var serverErr error
	select {
	case <-ctx.Done():
	case <-supervisor.Done():
	case serverErr = <-serveDone:
	}
	closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return errors.Join(serverErr, server.Shutdown(closeCtx), supervisor.Close())
}

type validation struct {
	Version  int          `json:"version"`
	Revision uint64       `json:"revision"`
	Digest   string       `json:"manifest_sha256"`
	Services int          `json:"service_count"`
	Order    []string     `json:"order"`
	Waves    [][]string   `json:"waves"`
	Edges    []graph.Edge `json:"edges"`
}

func (app application) validate(args []string) error {
	flags := app.flags("validate", "Print the verified dependency plan for a v1 manifest.")
	path := flags.String("manifest", "", "v1 manifest JSON path, or - for standard input")
	if err := parseFlags(flags, args); err != nil {
		return ignoreHelp(err)
	}
	manifest, err := app.manifest(*path)
	if err != nil {
		return err
	}
	topology, err := graph.Build(manifest)
	if err != nil {
		return err
	}
	return app.write(validation{
		Version: manifest.Version, Revision: manifest.Revision, Digest: graph.Digest(manifest),
		Services: len(manifest.Services), Order: topology.Order(), Waves: topology.Waves(), Edges: topology.Edges(),
	})
}

func (app application) disk(name string, args []string) error {
	flags := app.flags(name, "Use the atomically saved v1 state document. No running server is required.")
	directory := flags.String("state", defaultDirectory, "private supervisor state directory")
	if err := parseFlags(flags, args); err != nil {
		return ignoreHelp(err)
	}
	snapshot, err := state.Read(*directory)
	if err != nil {
		return err
	}
	switch name {
	case "export-manifest":
		if snapshot.Manifest == nil {
			return errors.New("v1 state lacks a launch manifest")
		}
		return app.write(snapshot.Manifest)
	case "audit":
		result, err := audit(snapshot)
		return output(app, result, err)
	default:
		return app.write(snapshot)
	}
}

func ignoreHelp(err error) error {
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	return err
}
