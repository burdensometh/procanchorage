package graph2

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"procanchorage/graph"
)

func unit(deps ...string) Service {
	return Service{Command: []string{"/bin/true"}, After: deps}
}

func TestRefParsingAndRendering(t *testing.T) {
	defaultRef := Ref{Domain: DefaultDomain, Name: "api"}
	if defaultRef.String() != "api" {
		t.Fatalf("default ref rendered %q", defaultRef.String())
	}
	qualified := Ref{Domain: "billing", Name: "api"}
	if qualified.String() != "billing/api" {
		t.Fatalf("qualified ref rendered %q", qualified.String())
	}
	for _, text := range []string{"api", "billing/api", "a-b/c-1"} {
		ref, err := ParseRef(text)
		if err != nil {
			t.Fatalf("parse %q: %v", text, err)
		}
		if ref.Name != "api" && ref.Name != "c-1" {
			t.Fatalf("unexpected parsed ref %s", ref)
		}
		// A parsed bare name keeps an empty domain until a context binds it.
		if !strings.Contains(text, "/") && ref.Domain != "" {
			t.Fatalf("bare ref gained a domain: %s", ref)
		}
	}
	bare, err := In("api", "billing")
	if err != nil || bare != MustRef("billing", "api") {
		t.Fatalf("bare resolution = %+v, %v", bare, err)
	}
	explicit, err := In("other/api", "billing")
	if err != nil || explicit != MustRef("other", "api") {
		t.Fatalf("explicit resolution = %+v, %v", explicit, err)
	}
	for _, bad := range []string{"", "UPPER", "billing//api", "billing/", "/api", "domain/name/extra", "bad domain/api"} {
		if _, err := ParseRef(bad); err == nil {
			t.Errorf("accepted invalid ref %q", bad)
		}
	}
	if _, err := ParseQualified("api"); err == nil {
		t.Error("bare reference accepted where a qualified reference is required")
	}
	raw, err := MustRef("billing", "api").MarshalJSON()
	if err != nil || string(raw) != `"billing/api"` {
		t.Fatalf("marshal = %s, %v", raw, err)
	}
	// The default domain is preserved through JSON instead of being reduced
	// to a bare name that would lose its domain on the next decode.
	defaultRaw, err := MustRef(DefaultDomain, "api").MarshalJSON()
	if err != nil || string(defaultRaw) != `"default/api"` {
		t.Fatalf("default-domain marshal = %s, %v", defaultRaw, err)
	}
	var roundTrip Ref
	if err := roundTrip.UnmarshalJSON(defaultRaw); err != nil || roundTrip != MustRef(DefaultDomain, "api") {
		t.Fatalf("default-domain round trip = %+v, %v", roundTrip, err)
	}
	var decoded Ref
	if err := decoded.UnmarshalJSON([]byte(`"api"`)); err != nil || decoded.Domain != "" || decoded.Name != "api" {
		t.Fatalf("unmarshal bare = %+v, %v", decoded, err)
	}
}

func TestNormalizesDomainsAndSameNameServices(t *testing.T) {
	manifest := Manifest{Version: 2, Revision: 1, Domains: []string{"billing"}, Services: map[string]Service{
		"api":            unit(),
		"billing/api":    unit(),
		"billing/worker": unit("api"),
	}}
	got, err := Normalize(manifest)
	if err != nil {
		t.Fatal(err)
	}
	// A bare dependency resolves to the declaring service's own domain and is
	// stored in its bare, same-domain form.
	worker := got.Services["billing/worker"]
	if !reflect.DeepEqual(worker.After, []string{"api"}) {
		t.Fatalf("bare dependency resolved to %v", worker.After)
	}
	if _, exists := got.Services["api"]; !exists {
		t.Fatal("default-domain service missing")
	}
	topology, err := Build(got)
	if err != nil {
		t.Fatal(err)
	}
	if order := topology.Order(); !reflect.DeepEqual(order, []Ref{
		MustRef(DefaultDomain, "api"), MustRef("billing", "api"), MustRef("billing", "worker"),
	}) {
		t.Fatalf("order = %v", order)
	}
}

func TestCrossDomainRequiresExplicitQualification(t *testing.T) {
	// billing/worker needs the default-domain api: it must spell "api"
	// resolution explicitly through the qualified default ref.
	manifest := Manifest{Version: 2, Revision: 1, Domains: []string{"billing"}, Services: map[string]Service{
		"api":            unit(),
		"billing/api":    unit(),
		"billing/worker": unit("default/api"),
	}}
	topology, err := Build(manifest)
	if err != nil {
		t.Fatal(err)
	}
	worker := MustRef("billing", "worker")
	if deps := topology.Dependencies(worker); !reflect.DeepEqual(deps, []Ref{MustRef(DefaultDomain, "api")}) {
		t.Fatalf("cross-domain dependency = %v", deps)
	}
	edges := topology.Edges()
	if len(edges) != 1 || edges[0].Service != worker ||
		edges[0].Dependency != MustRef(DefaultDomain, "api") {
		t.Fatalf("edges = %+v", edges)
	}
	// The cross-domain dependency keeps its explicit default qualification.
	workerSpec := got2(t, topology)
	if after := workerSpec.After[0]; after != "default/api" {
		t.Fatalf("cross-domain after entry = %q", after)
	}
}

func got2(t *testing.T, topology *Topology) Service {
	t.Helper()
	service, present := topology.Service(MustRef("billing", "worker"))
	if !present {
		t.Fatal("worker missing")
	}
	return service
}

func TestRejectsBrokenDependenciesBeforeBuild(t *testing.T) {
	cases := map[string]Manifest{
		"missing same-domain dependency": {Version: 2, Revision: 1, Services: map[string]Service{
			"a": unit("ghost"),
		}},
		"missing cross-domain dependency": {Version: 2, Revision: 1, Domains: []string{"billing"}, Services: map[string]Service{
			"billing/a": unit("default/ghost"),
		}},
		"undeclared domain on service": {Version: 2, Revision: 1, Services: map[string]Service{
			"billing/a": unit(),
		}},
		"repeated dependency": {Version: 2, Revision: 1, Services: map[string]Service{
			"a": unit(), "b": unit("a", "a"),
		}},
	}
	for name, manifest := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := Build(manifest); err == nil {
				t.Fatal("broken manifest accepted")
			}
		})
	}
	cycle := Manifest{Version: 2, Revision: 1, Domains: []string{"billing"}, Services: map[string]Service{
		"api":            unit("billing/worker"),
		"billing/api":    unit(),
		"billing/worker": unit("default/api"),
	}}
	_, err := Build(cycle)
	var cycleErr *CycleError
	if !errors.As(err, &cycleErr) || len(cycleErr.Path) < 3 {
		t.Fatalf("cycle error = %v", err)
	}
	missing := Manifest{Version: 2, Revision: 1, Domains: []string{"billing"}, Services: map[string]Service{
		"billing/a": unit("billing/ghost"),
	}}
	_, err = Build(missing)
	var missingErr *MissingDependencyError
	if !errors.As(err, &missingErr) || missingErr.Service != MustRef("billing", "a") ||
		missingErr.Dependency != MustRef("billing", "ghost") {
		t.Fatalf("missing error = %v", err)
	}
}

func TestMigrateV1PlacesEverythingInDefaultDomain(t *testing.T) {
	v1, err := graph.Normalize(graph.Manifest{Version: 1, Revision: 7, Services: map[string]graph.Service{
		"root": {Command: []string{"/bin/true"}},
		"leaf": {Command: []string{"/bin/true"}, After: []string{"root"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	v2 := MigrateV1(v1)
	if v2.Version != 2 || v2.Revision != 7 {
		t.Fatalf("migrated header = %+v", v2)
	}
	if leaf := v2.Services["leaf"]; !reflect.DeepEqual(leaf.After, []string{"root"}) {
		t.Fatalf("migrated dependency = %v", leaf.After)
	}
	topology, err := Build(v2)
	if err != nil {
		t.Fatal(err)
	}
	if !topology.Has(MustRef(DefaultDomain, "root")) || topology.Has(MustRef("billing", "root")) {
		t.Fatal("v1 services were not bound to the default domain")
	}
	// Re-migrating is deterministic: identical digest and no domain drift.
	if Digest(MigrateV1(v1)) != Digest(v2) {
		t.Fatal("repeated migration produced a different document")
	}
}

func TestDecodeRejectsUnknownFieldsAndVersions(t *testing.T) {
	input := `{"version":2,"revision":1,"services":{"a":{"command":["/bin/true"]}}}`
	got, err := Decode(strings.NewReader(input))
	if err != nil || got.Services["a"].Listen != "127.0.0.1:0" {
		t.Fatalf("decode = %+v, %v", got, err)
	}
	for _, raw := range []string{
		`{"version":1,"revision":1,"services":{"a":{"command":["/bin/true"]}}}`,
		`{"version":2,"revision":1,"services":{"a":{"command":["/bin/true"]},"typo":true}}`,
		`{"version":2,"revision":0,"services":{}}`,
	} {
		if _, err := Decode(strings.NewReader(raw)); err == nil {
			t.Errorf("invalid v2 manifest accepted: %s", raw)
		}
	}
}

func TestComparePlansAcrossDomains(t *testing.T) {
	old, err := Build(Manifest{Version: 2, Revision: 1, Domains: []string{"billing"}, Services: map[string]Service{
		"api":         unit(),
		"billing/api": unit(),
	}})
	if err != nil {
		t.Fatal(err)
	}
	next, err := Build(Manifest{Version: 2, Revision: 2, Domains: []string{"billing"}, Services: map[string]Service{
		"api":            unit(),
		"billing/api":    unit(),
		"billing/worker": unit("billing/api", "default/api"),
	}})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := Compare(old, next)
	if err != nil || !reflect.DeepEqual(plan.Add, []Ref{MustRef("billing", "worker")}) {
		t.Fatalf("plan = %+v, %v", plan, err)
	}
	if _, err := Compare(next, old); err == nil {
		t.Fatal("stale revision accepted")
	}
}
