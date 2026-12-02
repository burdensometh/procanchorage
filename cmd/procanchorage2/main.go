// Command procanchorage2 runs the domain-aware (version 2) supervisor. It
// reuses the same private state directory layout as the native command but
// writes state.v2.json and listens on control.v2.sock, and reopens a native
// state.v1.json by migrating it into the default domain.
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

	"procanchorage/graph2"
	"procanchorage/lifecycle2"
	"procanchorage/lifecycle2/local2"
	"procanchorage/state2"
)

const defaultDirectory = "./var/procanchorage2"

const usage = `Usage: procanchorage2 COMMAND [options]

Run the domain-aware supervisor:
  serve             start or reopen the version 2 supervisor (migrates v1 state)
  validate          validate a version 2 manifest without starting a service

Inspect a running supervisor:
  status            show desired state, current services and counters
  topology          show active dependency edges and startup order
  snapshot          read the supervisor's current v2 state
  events            page through recent persisted receipts
  listeners         page through listener leases
  owner             query the current owner of a loopback endpoint
  process           observe a service PID in Linux procfs
  logs              read the child output buffer
  inspect           trace a generation through v2 state and process evidence
  wait              wait until selected services reach a phase

Change a running supervisor:
  plan              preview a revision without writing it
  apply             accept a new manifest revision
  pause             stop one service and its consumers
  resume            allow a service to start when dependencies become ready

Read a stopped or running state directory:
  read-state        decode and verify the on-disk v2 document
  export-manifest   print a copy of the persisted v2 launch manifest

Service arguments are refs: a bare name (default domain) or domain/name.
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
	name, rest := args[0], args[1:]
	switch name {
	case "serve":
		return app.serve(ctx, rest)
	case "validate":
		return app.validate(rest)
	case "read-state", "export-manifest":
		return app.disk(rest, name)
	case "status", "topology", "snapshot":
		return app.show(ctx, rest, name)
	case "events", "listeners":
		return app.pages(ctx, rest, name)
	case "owner", "process":
		return app.lookup(ctx, rest, name)
	case "inspect":
		return app.inspect(ctx, rest)
	case "logs":
		return app.logs(ctx, rest)
	case "wait":
		return app.await(ctx, rest)
	case "plan", "apply":
		return app.modifyManifest(ctx, rest, name)
	case "pause", "resume":
		return app.changeService(ctx, rest, name)
	default:
		return fmt.Errorf("%w: unknown command %q. See --help", errUsage, name)
	}
}

func (app application) flags(name, description string) *flag.FlagSet {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(app.err)
	flags.Usage = func() {
		fmt.Fprintf(app.err, "Usage: procanchorage2 %s [options]\n%s\n", name, description)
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

func ignoreHelp(err error) error {
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	return err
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

func (app application) manifest(path string) (graph2.Manifest, error) {
	if path == "" {
		return graph2.Manifest{}, fmt.Errorf("%w: --manifest is required", errUsage)
	}
	if path == "-" {
		return graph2.Decode(os.Stdin)
	}
	file, err := os.Open(path)
	if err != nil {
		return graph2.Manifest{}, err
	}
	defer file.Close()
	return graph2.Decode(file)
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

func withClient[T any](ctx context.Context, opts *connectionOpts, run func(context.Context, *local2.Client) (T, error)) (T, error) {
	var zero T
	if opts.timeout <= 0 || opts.timeout > 24*time.Hour {
		return zero, errors.New("timeout must be positive and at most 24h")
	}
	client, err := local2.NewClient(opts.directory)
	if err != nil {
		return zero, err
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(ctx, opts.timeout)
	defer cancel()
	return run(ctx, client)
}

// parseRef parses a CLI service argument. Bare names bind to the default
// domain, matching the manifest rule.
func parseRef(raw string) (graph2.Ref, error) {
	if raw == "" {
		return graph2.Ref{}, fmt.Errorf("%w: --service is required", errUsage)
	}
	ref, err := graph2.In(raw, graph2.DefaultDomain)
	if err != nil {
		return graph2.Ref{}, fmt.Errorf("%w: %v", errUsage, err)
	}
	return ref, nil
}

func (app application) serve(ctx context.Context, args []string) (result error) {
	flags := app.flags("serve", "Start with a v2 manifest or reopen the saved state, migrating v1 if needed.")
	directory := flags.String("state", defaultDirectory, "private supervisor state directory")
	path := flags.String("manifest", "", "v2 manifest JSON path, or - for standard input")
	tick := flags.Duration("tick", 25*time.Millisecond, "reconciliation interval")
	if err := parseFlags(flags, args); err != nil {
		return ignoreHelp(err)
	}
	var manifest *graph2.Manifest
	if *path != "" {
		decoded, err := app.manifest(*path)
		if err != nil {
			return err
		}
		manifest = &decoded
	}
	control, err := local2.SocketPath(*directory)
	if err != nil {
		return err
	}
	store, err := state2.OpenWriter(*directory)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, store.Close()) }()
	supervisor, err := lifecycle2.Start(ctx, store, manifest, lifecycle2.Options{Limits: lifecycle2.Limits{Tick: *tick}})
	if err != nil {
		return err
	}
	server, err := local2.NewServer(*directory, supervisor)
	if err != nil {
		return errors.Join(err, supervisor.Close())
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve() }()
	fmt.Fprintf(app.err, "ProcAnchorage v2 control socket %s\n", control)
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
	Version  int            `json:"version"`
	Revision uint64         `json:"revision"`
	Digest   string         `json:"manifest_sha256"`
	Services int            `json:"service_count"`
	Order    []graph2.Ref   `json:"order"`
	Waves    [][]graph2.Ref `json:"waves"`
	Edges    []graph2.Edge  `json:"edges"`
}

func (app application) validate(args []string) error {
	flags := app.flags("validate", "Print the verified dependency plan for a version 2 manifest.")
	path := flags.String("manifest", "", "v2 manifest JSON path, or - for standard input")
	if err := parseFlags(flags, args); err != nil {
		return ignoreHelp(err)
	}
	manifest, err := app.manifest(*path)
	if err != nil {
		return err
	}
	topology, err := graph2.Build(manifest)
	if err != nil {
		return err
	}
	return app.write(validation{
		Version: manifest.Version, Revision: manifest.Revision, Digest: graph2.Digest(manifest),
		Services: len(manifest.Services), Order: topology.Order(), Waves: topology.Waves(), Edges: topology.Edges(),
	})
}

func (app application) disk(args []string, name string) error {
	flags := app.flags(name, "Use the atomically saved v2 state document. No running server is required.")
	directory := flags.String("state", defaultDirectory, "private supervisor state directory")
	if err := parseFlags(flags, args); err != nil {
		return ignoreHelp(err)
	}
	snapshot, err := state2.Read(*directory)
	if err != nil {
		return err
	}
	if name == "export-manifest" {
		if snapshot.Manifest == nil {
			return errors.New("v2 state lacks a launch manifest")
		}
		return app.write(snapshot.Manifest)
	}
	return app.write(snapshot)
}
