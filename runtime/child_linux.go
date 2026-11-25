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
)

type Launch struct {
	Service    string
	Generation uint64
	Address    string
	Spec       graph.Service
	Listener   *os.File
	Log        io.Writer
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
	if spec.Listener == nil || len(spec.Spec.Command) == 0 || spec.Generation == 0 {
		return nil, errors.New("launch requires a command, generation and reserved listener")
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
	command.ExtraFiles = []*os.File{launch.Listener, gateRead}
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
	env := []string{
		"PATH=/usr/bin:/bin",
		"LANG=C",
		ListenerEnv + "=3",
		StartGateEnv + "=4",
		GenerationEnv + "=" + strconv.FormatUint(launch.Generation, 10),
		ServiceEnv + "=" + launch.Service,
		AddressEnv + "=" + launch.Address,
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
