package runtime

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"procanchorage/state"
)

type Observation struct {
	Identity state.Identity `json:"identity"`
	Parent   int            `json:"parent"`
	Stat     string         `json:"stat"`
}

func (observation Observation) Alive() bool {
	switch observation.Stat {
	case "Z", "X", "x":
		return false
	default:
		return true
	}
}

type Inspector struct {
	bootID string
}

func LinuxInspector() (Inspector, error) {
	raw, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return Inspector{}, fmt.Errorf("read Linux boot identity: %w", err)
	}
	id := strings.TrimSpace(string(raw))
	if len(id) != 36 {
		return Inspector{}, errors.New("invalid Linux boot identity")
	}
	return Inspector{bootID: id}, nil
}

func (inspector Inspector) Read(pid int) (Observation, error) {
	if pid <= 0 {
		return Observation{}, errors.New("process ID must be positive")
	}
	path := filepath.Join("/proc", strconv.Itoa(pid), "stat")
	raw, err := os.ReadFile(path)
	if err != nil {
		return Observation{}, err
	}
	return parseStat(string(raw), pid, inspector.bootID)
}

func parseStat(raw string, pid int, bootID string) (Observation, error) {
	open := strings.Index(raw, " (")
	close := strings.LastIndex(raw, ") ")
	if open < 1 || close <= open || raw[:open] != strconv.Itoa(pid) {
		return Observation{}, errors.New("proc stat lacks the expected PID and command fields")
	}
	fields := strings.Fields(raw[close+2:])
	if len(fields) <= 19 || len(fields[0]) != 1 {
		return Observation{}, errors.New("proc stat is missing process state or start ticks")
	}
	parent, parentErr := strconv.Atoi(fields[1])
	start, startErr := strconv.ParseUint(fields[19], 10, 64)
	if parentErr != nil || startErr != nil || parent < 0 || start == 0 || bootID == "" {
		return Observation{}, errors.New("proc stat has an invalid parent or birth identity")
	}
	return Observation{
		Identity: state.Identity{PID: pid, StartTicks: start, BootID: bootID},
		Parent:   parent, Stat: fields[0],
	}, nil
}

func (inspector Inspector) Matches(identity state.Identity) (bool, error) {
	if !identity.Valid() || identity.BootID != inspector.bootID {
		return false, nil
	}
	observed, err := inspector.Read(identity.PID)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscallNoProcess) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return observed.Identity == identity && observed.Alive(), nil
}
