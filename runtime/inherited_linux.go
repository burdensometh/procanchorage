package runtime

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"regexp"
	"strconv"
	"strings"
)

const GenerationHeader = "X-ProcAnchorage-Generation"
const PIDHeader = "X-ProcAnchorage-Pid"

type Inherited struct {
	Service    string
	Generation uint64
	Listener   net.Listener
	// Group is the named listener group, empty for the single-port contract.
	Group string
	// Endpoints are the inherited listeners keyed by endpoint name in manifest
	// order. Endpoints[0] is the primary listener and matches Listener.
	Endpoints []InheritedEndpoint
}

type InheritedEndpoint struct {
	Name     string
	Address  string
	Primary  bool
	Listener net.Listener
}

// PrimaryAddress is the address of the original FD 3 listener, preserving the
// meaning of the single-port contract.
func (inherited Inherited) PrimaryAddress() string {
	if len(inherited.Endpoints) != 0 {
		return inherited.Endpoints[0].Address
	}
	if inherited.Listener != nil {
		return inherited.Listener.Addr().String()
	}
	return ""
}

func AcceptInherited() (Inherited, error) {
	generation, err := strconv.ParseUint(os.Getenv(GenerationEnv), 10, 64)
	name := os.Getenv(ServiceEnv)
	if err != nil || generation == 0 || name == "" {
		return Inherited{}, errors.New("process lacks supervisor service identity")
	}
	fdText := os.Getenv(ListenerEnv)
	gateText := os.Getenv(StartGateEnv)
	primary, err := strconv.Atoi(fdText)
	if err != nil || primary != ListenerFDBase {
		return Inherited{}, errors.New("process lacks supervisor listener or start gate")
	}
	gateFD, err := strconv.Atoi(gateText)
	if err != nil || gateFD <= primary {
		return Inherited{}, errors.New("process lacks supervisor listener or start gate")
	}
	specs, err := parseListenersEnv(os.Getenv(ListenersEnv), primary)
	if err != nil {
		return Inherited{}, err
	}
	if len(specs) == 0 {
		specs = []listenerSpec{{name: "primary", fd: primary}}
	}

	inherited := Inherited{Service: name, Generation: generation, Group: os.Getenv(ListenGroupEnv)}
	files := make([]*os.File, 0, len(specs))
	for _, spec := range specs {
		file := os.NewFile(uintptr(spec.fd), "procanchorage-listener-"+spec.name)
		if file == nil {
			closeFiles(files)
			return Inherited{}, fmt.Errorf("cannot access listener descriptor %d", spec.fd)
		}
		files = append(files, file)
	}
	defer func() {
		for _, file := range files {
			file.Close()
		}
	}()

	gate := os.NewFile(uintptr(gateFD), "procanchorage-start-gate")
	if gate == nil {
		return Inherited{}, errors.New("cannot access start gate descriptor")
	}
	defer gate.Close()
	var token [1]byte
	if _, err := io.ReadFull(gate, token[:]); err != nil || token[0] != 1 {
		return Inherited{}, errors.New("supervisor did not commit process start")
	}

	// Descriptors are consecutive from the primary FD. Validate each one names
	// the address the supervisor promised before exposing any of them.
	addresses := parseAddressEnv(os.Getenv(AddressEnv), specs)
	for i, spec := range specs {
		expected, ok := addresses[spec.name]
		if !ok {
			closeFiles(files)
			return Inherited{}, fmt.Errorf("inherited endpoint %q lacks a supervisor address", spec.name)
		}
		listener, err := net.FileListener(files[i])
		if err != nil {
			closeFiles(files)
			return Inherited{}, fmt.Errorf("open inherited listener %q: %w", spec.name, err)
		}
		if listener.Addr().String() != expected {
			listener.Close()
			closeFiles(files)
			return Inherited{}, fmt.Errorf("inherited address of %q differs from supervisor allocation", spec.name)
		}
		inherited.Endpoints = append(inherited.Endpoints, InheritedEndpoint{
			Name: spec.name, Address: expected, Primary: i == 0, Listener: listener,
		})
	}
	inherited.Listener = inherited.Endpoints[0].Listener
	return inherited, nil
}

type listenerSpec struct {
	name string
	fd   int
}

func parseListenersEnv(raw string, primary int) ([]listenerSpec, error) {
	if raw == "" {
		return nil, nil
	}
	var specs []listenerSpec
	seenName := make(map[string]bool)
	seenFD := make(map[int]bool)
	for _, item := range strings.Split(raw, ",") {
		name, fdText, found := strings.Cut(item, "=")
		if !found || !endpointPattern.MatchString(name) {
			return nil, errors.New("PROCANCHORAGE_LISTENERS has an invalid entry")
		}
		fd, err := strconv.Atoi(fdText)
		if err != nil || fd < primary {
			return nil, errors.New("PROCANCHORAGE_LISTENERS has an invalid descriptor")
		}
		if seenName[name] || seenFD[fd] {
			return nil, errors.New("PROCANCHORAGE_LISTENERS repeats an endpoint or descriptor")
		}
		seenName[name], seenFD[fd] = true, true
		specs = append(specs, listenerSpec{name: name, fd: fd})
	}
	return specs, nil
}

// parseAddressEnv maps endpoint names to their promised addresses. A legacy
// single-port child sees only PROCANCHORAGE_ADDRESS. A single-endpoint group
// may use any name, so a bare address is accepted whenever exactly one
// descriptor is present.
func parseAddressEnv(raw string, specs []listenerSpec) map[string]string {
	out := make(map[string]string, len(specs))
	if len(specs) == 0 {
		return out
	}
	if len(specs) == 1 && !strings.Contains(raw, "=") {
		out[specs[0].name] = raw
		return out
	}
	for _, item := range strings.Split(raw, ",") {
		name, address, found := strings.Cut(item, "=")
		if found {
			out[name] = address
		}
	}
	return out
}

func closeFiles(files []*os.File) {
	for _, file := range files {
		file.Close()
	}
}

var endpointPattern = regexp.MustCompile("^[a-z][a-z0-9-]{0,63}$")
