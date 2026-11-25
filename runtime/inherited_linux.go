package runtime

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
)

const GenerationHeader = "X-ProcAnchorage-Generation"
const PIDHeader = "X-ProcAnchorage-Pid"

type Inherited struct {
	Service    string
	Generation uint64
	Listener   net.Listener
}

func AcceptInherited() (Inherited, error) {
	generation, err := strconv.ParseUint(os.Getenv(GenerationEnv), 10, 64)
	name := os.Getenv(ServiceEnv)
	if err != nil || generation == 0 || name == "" {
		return Inherited{}, errors.New("process lacks supervisor service identity")
	}
	fdText := os.Getenv(ListenerEnv)
	gateText := os.Getenv(StartGateEnv)
	if fdText != "3" || gateText != "4" {
		return Inherited{}, errors.New("process lacks supervisor listener or start gate")
	}
	listenerFile := os.NewFile(3, "procanchorage-listener")
	if listenerFile == nil {
		return Inherited{}, errors.New("cannot access listener descriptor")
	}
	defer listenerFile.Close()
	gate := os.NewFile(4, "procanchorage-start-gate")
	if gate == nil {
		return Inherited{}, errors.New("cannot access start gate descriptor")
	}
	defer gate.Close()
	var token [1]byte
	if _, err := io.ReadFull(gate, token[:]); err != nil || token[0] != 1 {
		return Inherited{}, errors.New("supervisor did not commit process start")
	}
	listener, err := net.FileListener(listenerFile)
	if err != nil {
		return Inherited{}, fmt.Errorf("open inherited listener: %w", err)
	}
	if listener.Addr().String() != os.Getenv(AddressEnv) {
		listener.Close()
		return Inherited{}, errors.New("inherited address differs from supervisor allocation")
	}
	return Inherited{Service: name, Generation: generation, Listener: listener}, nil
}
