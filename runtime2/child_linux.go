package runtime2

import (
	"errors"
	"io"
	"os"

	"procanchorage/graph"
	"procanchorage/graph2"
	"procanchorage/runtime"
	"procanchorage/state"
)

// Reuse the native runtime's environment variable names and inspector so a
// version 2 child follows the same FD 3 / FD 4 handoff and procfs identity
// rules as a version 1 child.
const (
	ListenerEnv   = runtime.ListenerEnv
	StartGateEnv  = runtime.StartGateEnv
	GenerationEnv = runtime.GenerationEnv
	ServiceEnv    = runtime.ServiceEnv
	AddressEnv    = runtime.AddressEnv
)

type Launch struct {
	Service    graph2.Ref
	Generation uint64
	Address    string
	Spec       graph2.Service
	Listener   *os.File
	Log        io.Writer
}

type Exit = runtime.Exit

type Child = runtime.Child

// Inspector wraps the domain-independent Linux process inspector.
type Inspector struct {
	inner runtime.Inspector
}

func LinuxInspector() (Inspector, error) {
	inner, err := runtime.LinuxInspector()
	if err != nil {
		return Inspector{}, err
	}
	return Inspector{inner: inner}, nil
}

// Read and Matches delegate procfs identity checks to the native inspector.
func (inspector Inspector) Read(pid int) (runtime.Observation, error) {
	return inspector.inner.Read(pid)
}

func (inspector Inspector) Matches(identity state.Identity) (bool, error) {
	return inspector.inner.Matches(identity)
}

// Start spawns a child through the native runtime after translating the
// version 2 launch record into its version 1 shape. The child receives the
// fully qualified service ref in PROCANCHORAGE_SERVICE.
func (inspector Inspector) Start(spec Launch) (*Child, error) {
	if spec.Listener == nil || len(spec.Spec.Command) == 0 || spec.Generation == 0 || !spec.Service.Valid() {
		return nil, errors.New("launch requires a command, generation, service ref and reserved listener")
	}
	return inspector.inner.Start(runtime.Launch{
		Service:    spec.Service.Qualified(),
		Generation: spec.Generation,
		Address:    spec.Address,
		Spec:       toV1Spec(spec.Spec),
		Listener:   spec.Listener,
		Log:        spec.Log,
	})
}

func toV1Spec(service graph2.Service) graph.Service {
	return graph.Service{
		Command:   service.Command,
		Directory: service.Directory,
		Env:       service.Env,
		After:     service.After,
		Listen:    service.Listen,
		Disabled:  service.Disabled,
		Probe: graph.Probe{
			Path: service.Probe.Path, EveryMS: service.Probe.EveryMS,
			TimeoutMS: service.Probe.TimeoutMS, StartupMS: service.Probe.StartupMS,
		},
		Restart: graph.Restart{
			Mode: service.Restart.Mode, BaseMS: service.Restart.BaseMS,
			MaximumMS: service.Restart.MaximumMS, StableMS: service.Restart.StableMS,
		},
		StopMS: service.StopMS,
	}
}
