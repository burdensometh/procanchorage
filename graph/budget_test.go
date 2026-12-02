package graph

import (
	"strings"
	"testing"
)

func TestRestartBudgetNormalizesAndRejectsInvalidInput(t *testing.T) {
	valid := `{"version":1,"revision":1,"services":{"a":{
		"command":["/bin/true"],
		"restart":{"mode":"on-failure","budget":{"limit":3,"window_ms":5000}}
	}}}`
	manifest, err := Decode(strings.NewReader(valid))
	if err != nil {
		t.Fatalf("valid budget rejected: %v", err)
	}
	budget := manifest.Services["a"].Restart.Budget
	if budget == nil || budget.Limit != 3 || budget.WindowMS != 5000 {
		t.Fatalf("budget not preserved through normalization: %+v", budget)
	}
	// Omitting the budget entirely keeps restart unbudgeted.
	without := `{"version":1,"revision":1,"services":{"a":{"command":["/bin/true"]}}}`
	plain, err := Decode(strings.NewReader(without))
	if err != nil || plain.Services["a"].Restart.Budget != nil {
		t.Fatalf("missing budget must stay nil: %+v err=%v", plain.Services["a"].Restart, err)
	}

	base := `{"version":1,"revision":1,"services":{"a":{"command":["/bin/true"],"restart":{`
	for name, fragment := range map[string]string{
		"zero limit":           `"budget":{"limit":0,"window_ms":5000}`,
		"limit too large":      `"budget":{"limit":65,"window_ms":5000}`,
		"window too short":     `"budget":{"limit":2,"window_ms":50}`,
		"window too long":      `"budget":{"limit":2,"window_ms":86400001}`,
		"window below backoff": `"maximum_ms":3000,"budget":{"limit":2,"window_ms":1000}`,
	} {
		raw := base + fragment + `}}}}`
		if _, err := Decode(strings.NewReader(raw)); err == nil {
			t.Errorf("%s accepted invalid manifest: %s", name, raw)
		}
	}
}
