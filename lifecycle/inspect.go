package lifecycle

import (
	"context"

	"procanchorage/runtime"
	"procanchorage/state"
)

type Inspection struct {
	state.Inspection
	Process      *runtime.Observation `json:"kernel_process,omitempty"`
	ProcessIssue string               `json:"kernel_process_issue,omitempty"`
}

func (supervisor *Supervisor) Inspect(ctx context.Context, name string, generation uint64) (Inspection, error) {
	return invoke(ctx, supervisor, func(engine *engine) (Inspection, error) {
		report, present := state.Inspect(engine.current, name, generation, engine.now())
		if !present {
			return Inspection{}, newProblem("not-found", "no declaration or retained receipts for that service generation")
		}
		result := Inspection{Inspection: report}
		instance := report.View.Instance
		if report.View.Current && instance != nil && instance.Phase.Active() {
			observation, err := engine.observe(name)
			if err == nil {
				result.Process = &observation
			} else {
				result.ProcessIssue = err.Error()
			}
		}
		return result, nil
	})
}
