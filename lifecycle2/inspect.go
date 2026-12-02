package lifecycle2

import (
	"context"

	"procanchorage/graph2"
	"procanchorage/state2"
)

func (supervisor *Supervisor) Inspect(ctx context.Context, ref graph2.Ref, generation uint64) (state2.Inspection, error) {
	return invoke(ctx, supervisor, func(engine *engine) (state2.Inspection, error) {
		report, exists := state2.Inspect(engine.current, ref, generation, engine.now())
		if !exists {
			return state2.Inspection{}, newProblem("not-found", "no declaration or retained receipts for that service generation")
		}
		return report, nil
	})
}
