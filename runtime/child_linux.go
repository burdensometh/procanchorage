package runtime

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	goruntime "runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"procanchorage/graph"
	"procanchorage/state"
)

var syscallNoProcess = syscall.ESRCH

const (
	ListenerEnv   = "PROCANCHORAGE_LISTENER_FD"
	StartGateEnv  = "PROCANCHORAGE_START_GATE_FD"
	GenerationEnv = "PROCANCHORAGE_GENERATION"
	ServiceEnv    = "PROCANCHORAGE_SERVICE"
	AddressEnv    = "PROCANCHORAGE_ADDRESS"
	// ListenerFDBase is the descriptor number of the primary listener. It is
	// unchanged from the single-port contract so an older program still takes
	// its one and only listener from FD 3.
	ListenerFDBase = 3
	// ListenersEnv names every inherited endpoint as "name=fd" pairs separated
	// by commas, in manifest order. A single-port child ignores it.
	ListenersEnv = "PROCANCHORAGE_LISTENERS"
	// ListenGroupEnv names the service's listener group, empty when ungrouped.
	ListenGroupEnv = "PROCANCHORAGE_LISTEN_GROUP"
)

type Launch struct {
	Service    string
	Generation uint64
	Address    string
	Spec       graph.Service
	// Listener is the primary descriptor delivered on FD 3.
	Listener *os.File
	// Listeners optionally carries additional descriptors for a named group,
	// in manifest order. Listeners[0], when present, is the primary and is the
	// same file as Listener. Each descriptor follows the previous one.
	Listeners []*os.File
	// Endpoints names the inherited endpoints in the same order as the
	// descriptors. A legacy launch may leave it empty.
	Endpoints []Endpoint
	Log       io.Writer
}

// Endpoint identifies one inherited listener and the descriptor that serves it.
type Endpoint struct {
	Name    string
	Address string
	FD      int
	Primary bool
}

type Exit struct {
	At        time.Time `json:"at"`
	Code      *int      `json:"code,omitempty"`
	Signal    string    `json:"signal,omitempty"`
	WaitError string    `json:"wait_error,omitempty"`
}

func (exit Exit) Succeeded() bool {
	return exit.Code != nil && *exit.Code == 0 && exit.Signal == "" && exit.WaitError == ""
}

type Child struct {
	identity state.Identity
	process  *os.Process
	gateMu   sync.Mutex
	gate     *os.File
	done     chan struct{}
	exit     Exit
}

type launchResult struct {
	child *Child
	err   error
}

func (inspector Inspector) Start(spec Launch) (*Child, error) {
	if len(spec.Listeners) == 0 && spec.Listener != nil {
		spec.Listeners = []*os.File{spec.Listener}
	}
	if spec.Listener == nil && len(spec.Listeners) != 0 {
		spec.Listener = spec.Listeners[0]
	}
	if len(spec.Listeners) == 0 || len(spec.Spec.Command) == 0 || spec.Generation == 0 {
		return nil, errors.New("launch requires a command, generation and reserved listener")
	}
	for _, listener := range spec.Listeners {
		if listener == nil {
			return nil, errors.New("launch listener descriptors must be non-nil")
		}
	}
	gateRead, gateWrite, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("create child start gate: %w", err)
	}
	result := make(chan launchResult, 1)
	go inspector.run(spec, gateRead, gateWrite, result)
	started := <-result
	return started.child, started.err
}

func (inspector Inspector) run(launch Launch, gateRead, gateWrite *os.File, result chan<- launchResult) {
	// Linux links Pdeathsig to the thread that created the child. Keep that
	// thread alive until Wait reaps the child.
	goruntime.LockOSThread()
	defer goruntime.UnlockOSThread()

	command := exec.Command(launch.Spec.Command[0], launch.Spec.Command[1:]...)
	command.Dir = launch.Spec.Directory
	command.Env = childEnvironment(launch)
	command.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	command.ExtraFiles = append(append([]*os.File{}, launch.Listeners...), gateRead)
	command.Stdout = launch.Log
	command.Stderr = launch.Log
	command.WaitDelay = 250 * time.Millisecond
	startErr := command.Start()
	gateRead.Close()
	if startErr != nil {
		gateWrite.Close()
		result <- launchResult{err: fmt.Errorf("exec %s: %w", launch.Service, startErr)}
		return
	}
	observation, err := inspector.Read(command.Process.Pid)
	if err != nil || !observation.Alive() || observation.Parent != os.Getpid() {
		gateWrite.Close()
		_ = command.Process.Kill()
		_ = command.Wait()
		if err == nil {
			err = errors.New("exec child exited or failed parent identity check")
		}
		result <- launchResult{err: fmt.Errorf("identify %s: %w", launch.Service, err)}
		return
	}
	child := &Child{
		identity: observation.Identity,
		process:  command.Process, gate: gateWrite,
		done: make(chan struct{}),
	}
	result <- launchResult{child: child}
	child.exit = wait(command)
	child.closeGate()
	close(child.done)
}

func childEnvironment(launch Launch) []string {
	gateFD := ListenerFDBase + len(launch.Listeners)
	endpoints := launch.Endpoints
	if len(endpoints) == 0 {
		endpoints = make([]Endpoint, len(launch.Listeners))
		for i := range endpoints {
			endpoints[i] = Endpoint{FD: ListenerFDBase + i, Primary: i == 0}
		}
	}
	listeners := make([]string, 0, len(endpoints))
	addresses := make([]string, 0, len(endpoints))
	seen := make(map[string]bool, len(endpoints))
	for _, endpoint := range endpoints {
		name := endpoint.Name
		if name == "" {
			name = "primary"
		}
		if !seen[name] {
			seen[name] = true
			listeners = append(listeners, name+"="+strconv.Itoa(endpoint.FD))
			addresses = append(addresses, name+"="+endpoint.Address)
		}
	}
	// A multi-endpoint group advertises every address so the child can verify
	// each inherited descriptor. A single-endpoint service keeps the original
	// bare address, so a legacy program reads exactly the value it always did.
	address := launch.Address
	if len(endpoints) > 1 {
		address = strings.Join(addresses, ",")
	}
	env := []string{
		"PATH=/usr/bin:/bin",
		"LANG=C",
		ListenerEnv + "=" + strconv.Itoa(ListenerFDBase),
		StartGateEnv + "=" + strconv.Itoa(gateFD),
		GenerationEnv + "=" + strconv.FormatUint(launch.Generation, 10),
		ServiceEnv + "=" + launch.Service,
		AddressEnv + "=" + address,
		ListenersEnv + "=" + strings.Join(listeners, ","),
		ListenGroupEnv + "=" + launch.Spec.Group(),
	}
	for _, key := range graph.Names(launch.Spec.Env) {
		env = append(env, key+"="+launch.Spec.Env[key])
	}
	return env
}

func wait(command *exec.Cmd) Exit {
	err := command.Wait()
	exit := Exit{At: time.Now().UTC()}
	if command.ProcessState != nil {
		status := command.ProcessState.Sys().(syscall.WaitStatus)
		if status.Exited() {
			code := status.ExitStatus()
			exit.Code = &code
		}
		if status.Signaled() {
			exit.Signal = status.Signal().String()
		}
	}
	if err != nil {
		var processExit *exec.ExitError
		if !errors.As(err, &processExit) {
			exit.WaitError = err.Error()
		}
	}
	return exit
}

func (child *Child) Identity() state.Identity { return child.identity }

func (child *Child) Done() <-chan struct{} { return child.done }

func (child *Child) CurrentExit() (Exit, bool) {
	select {
	case <-child.done:
		return child.exit, true
	default:
		return Exit{}, false
	}
}

func (child *Child) Wait(ctx context.Context) (Exit, error) {
	select {
	case <-child.done:
		return child.exit, nil
	case <-ctx.Done():
		return Exit{}, ctx.Err()
	}
}

func (child *Child) Commit() error {
	child.gateMu.Lock()
	defer child.gateMu.Unlock()
	if child.gate == nil {
		return errors.New("process start gate is closed")
	}
	gate := child.gate
	child.gate = nil
	_, writeErr := gate.Write([]byte{1})
	return errors.Join(writeErr, gate.Close())
}

func (child *Child) closeGate() {
	child.gateMu.Lock()
	defer child.gateMu.Unlock()
	if child.gate != nil {
		child.gate.Close()
		child.gate = nil
	}
}

func (child *Child) Signal(signal os.Signal) error {
	err := child.process.Signal(signal)
	if errors.Is(err, os.ErrProcessDone) {
		return nil
	}
	return err
}

func (child *Child) Abort() error {
	child.closeGate()
	killErr := child.Signal(syscall.SIGKILL)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, waitErr := child.Wait(ctx)
	return errors.Join(killErr, waitErr)
}
