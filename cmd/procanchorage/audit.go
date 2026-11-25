package main

import (
	"errors"
	"os"
	"time"

	"procanchorage/graph"
	"procanchorage/runtime"
	"procanchorage/state"
)

type auditResult struct {
	CheckedAt  time.Time     `json:"checked_at"`
	StateSeq   uint64        `json:"state_sequence"`
	Revision   uint64        `json:"revision"`
	Supervisor *auditMember  `json:"supervisor,omitempty"`
	Processes  []auditMember `json:"processes"`
}

type auditMember struct {
	Service    string               `json:"service,omitempty"`
	Generation uint64               `json:"generation,omitempty"`
	Identity   state.Identity       `json:"identity"`
	Lease      uint64               `json:"lease,omitempty"`
	Verdict    string               `json:"verdict"`
	Kernel     *runtime.Observation `json:"kernel,omitempty"`
}

func audit(snapshot state.Snapshot) (auditResult, error) {
	inspector, err := runtime.LinuxInspector()
	if err != nil {
		return auditResult{}, err
	}
	report := auditResult{
		CheckedAt: time.Now().UTC(), StateSeq: snapshot.LastSequence,
		Processes: make([]auditMember, 0),
	}
	if snapshot.Manifest != nil {
		report.Revision = snapshot.Manifest.Revision
	}
	if snapshot.Supervisor != nil {
		observation := checkIdentity(inspector, *snapshot.Supervisor)
		report.Supervisor = &observation
	}
	for _, name := range graph.Names(snapshot.Instances) {
		instance := snapshot.Instances[name]
		if instance.Phase.Active() {
			observation := checkIdentity(inspector, *instance.Identity)
			observation.Service, observation.Generation, observation.Lease = name, instance.Generation, instance.Lease
			report.Processes = append(report.Processes, observation)
		}
	}
	return report, nil
}

func checkIdentity(inspector runtime.Inspector, id state.Identity) auditMember {
	report := auditMember{Identity: id}
	observation, err := inspector.Read(id.PID)
	switch {
	case errors.Is(err, os.ErrNotExist):
		report.Verdict = "gone"
	case err != nil:
		report.Verdict = "unverified"
	case observation.Identity != id:
		report.Verdict = "different-birth"
	case !observation.Alive():
		report.Verdict = "exited"
		report.Kernel = &observation
	default:
		report.Verdict = "live"
		report.Kernel = &observation
	}
	return report
}
