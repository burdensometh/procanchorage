package graph2

import (
	"container/heap"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
)

type Edge struct {
	Dependency Ref `json:"dependency"`
	Service    Ref `json:"service"`
}

type Topology struct {
	manifest  Manifest
	refs      []Ref
	order     []Ref
	children  map[Ref][]Ref
	positions map[Ref]int
}

type CycleError struct{ Path []Ref }

func (err *CycleError) Error() string {
	parts := make([]string, len(err.Path))
	for i, ref := range err.Path {
		parts[i] = ref.String()
	}
	return "dependency cycle: " + strings.Join(parts, " -> ")
}

type MissingDependencyError struct {
	Service    Ref
	Dependency Ref
}

func (err *MissingDependencyError) Error() string {
	return fmt.Sprintf("service %s depends on undeclared service %s", err.Service, err.Dependency)
}

type refHeap []Ref

func (refs refHeap) Len() int           { return len(refs) }
func (refs refHeap) Less(i, j int) bool { return compareRefs(refs[i], refs[j]) < 0 }
func (refs refHeap) Swap(i, j int)      { refs[i], refs[j] = refs[j], refs[i] }
func (refs *refHeap) Push(value any)    { *refs = append(*refs, value.(Ref)) }
func (refs *refHeap) Pop() any {
	last := len(*refs) - 1
	value := (*refs)[last]
	*refs = (*refs)[:last]
	return value
}

// Build normalizes the manifest and resolves every dependency. A bare
// dependency is bound to the declaring service's domain; a qualified
// dependency must name a declared service. Any unresolvable or cyclic
// dependency fails before a service can be started.
func Build(input Manifest) (*Topology, error) {
	manifest, err := Normalize(input)
	if err != nil {
		return nil, err
	}
	services, err := index(manifest)
	if err != nil {
		return nil, err
	}
	topology := &Topology{
		manifest: manifest, refs: Refs(services),
		children:  make(map[Ref][]Ref, len(services)),
		positions: make(map[Ref]int, len(services)),
	}
	counts := make(map[Ref]int, len(services))
	queue := make(refHeap, 0, len(services))
	for _, ref := range topology.refs {
		service := services[ref]
		dependencies, err := dependenciesOf(service, ref)
		if err != nil {
			return nil, err
		}
		counts[ref] = len(dependencies)
		if len(dependencies) == 0 {
			queue = append(queue, ref)
		}
		for _, dependency := range dependencies {
			if _, exists := services[dependency]; !exists {
				return nil, &MissingDependencyError{Service: ref, Dependency: dependency}
			}
			topology.children[dependency] = append(topology.children[dependency], ref)
		}
	}
	heap.Init(&queue)
	for queue.Len() != 0 {
		ref := heap.Pop(&queue).(Ref)
		topology.positions[ref] = len(topology.order)
		topology.order = append(topology.order, ref)
		for _, child := range topology.children[ref] {
			counts[child]--
			if counts[child] == 0 {
				heap.Push(&queue, child)
			}
		}
	}
	if len(topology.order) != len(services) {
		return nil, &CycleError{Path: findCycle(services, counts)}
	}
	return topology, nil
}

func index(manifest Manifest) (map[Ref]Service, error) {
	refs, err := KeyRefs(manifest)
	if err != nil {
		return nil, err
	}
	services := make(map[Ref]Service, len(refs))
	for _, ref := range refs {
		services[ref] = manifest.Services[ref.String()]
	}
	return services, nil
}

func dependenciesOf(service Service, owner Ref) ([]Ref, error) {
	dependencies := make([]Ref, 0, len(service.After))
	for _, raw := range service.After {
		ref, err := In(raw, owner.Domain)
		if err != nil {
			return nil, fmt.Errorf("normalized dependency %q: %w", raw, err)
		}
		dependencies = append(dependencies, ref)
	}
	return dependencies, nil
}

func findCycle(services map[Ref]Service, remaining map[Ref]int) []Ref {
	onPath := make(map[Ref]int)
	var path []Ref
	var visit func(Ref) []Ref
	visit = func(ref Ref) []Ref {
		if index, seen := onPath[ref]; seen {
			return append(slices.Clone(path[index:]), ref)
		}
		// Only nodes that never reached indegree zero can still be on a cycle.
		if remaining[ref] == 0 {
			return nil
		}
		onPath[ref] = len(path)
		path = append(path, ref)
		dependencies, _ := dependenciesOf(services[ref], ref)
		for _, dependency := range dependencies {
			if cycle := visit(dependency); len(cycle) != 0 {
				return cycle
			}
		}
		path = path[:len(path)-1]
		delete(onPath, ref)
		return nil
	}
	for _, ref := range Refs(services) {
		if cycle := visit(ref); len(cycle) != 0 {
			return cycle
		}
	}
	return nil
}

func (topology *Topology) Revision() uint64 { return topology.manifest.Revision }

func (topology *Topology) Order() []Ref { return slices.Clone(topology.order) }

func (topology *Topology) ReverseOrder() []Ref {
	order := topology.Order()
	slices.Reverse(order)
	return order
}

func (topology *Topology) Has(ref Ref) bool {
	_, present := topology.positions[ref]
	return present
}

func (topology *Topology) Service(ref Ref) (Service, bool) {
	service, present := topology.manifest.Services[ref.String()]
	return service, present
}

func (topology *Topology) Dependencies(ref Ref) []Ref {
	service, present := topology.manifest.Services[ref.String()]
	if !present {
		return nil
	}
	dependencies, _ := dependenciesOf(service, ref)
	return dependencies
}

func (topology *Topology) Dependents(ref Ref) []Ref {
	return slices.Clone(topology.children[ref])
}

func (topology *Topology) Edges() []Edge {
	edges := make([]Edge, 0)
	for _, ref := range topology.order {
		service := topology.manifest.Services[ref.String()]
		dependencies, _ := dependenciesOf(service, ref)
		for _, dependency := range dependencies {
			edges = append(edges, Edge{Dependency: dependency, Service: ref})
		}
	}
	return edges
}

func (topology *Topology) Waves() [][]Ref {
	depth := make(map[Ref]int, len(topology.order))
	waves := make([][]Ref, 0)
	for _, ref := range topology.order {
		level := 0
		dependencies, _ := dependenciesOf(topology.manifest.Services[ref.String()], ref)
		for _, dependency := range dependencies {
			level = max(level, depth[dependency]+1)
		}
		depth[ref] = level
		if level == len(waves) {
			waves = append(waves, nil)
		}
		waves[level] = append(waves[level], ref)
	}
	return waves
}

func (topology *Topology) DependentsClosure(roots []Ref) map[Ref]bool {
	seen := make(map[Ref]bool, len(roots))
	todo := slices.Clone(roots)
	for len(todo) != 0 {
		ref := todo[len(todo)-1]
		todo = todo[:len(todo)-1]
		if seen[ref] || !topology.Has(ref) {
			continue
		}
		seen[ref] = true
		todo = append(todo, topology.children[ref]...)
	}
	return seen
}

func (topology *Topology) Blockers(ref Ref, ready func(Ref) bool) []Ref {
	var blockers []Ref
	dependencies, _ := dependenciesOf(topology.manifest.Services[ref.String()], ref)
	for _, dependency := range dependencies {
		if !ready(dependency) {
			blockers = append(blockers, dependency)
		}
	}
	return blockers
}

type Plan struct {
	From    uint64 `json:"from"`
	To      uint64 `json:"to"`
	Stop    []Ref  `json:"stop"`
	Remove  []Ref  `json:"remove"`
	Add     []Ref  `json:"add"`
	Changed []Ref  `json:"changed"`
	Release []Ref  `json:"release"`
}

func Compare(old, next *Topology) (Plan, error) {
	plan := Plan{To: next.Revision()}
	if old == nil {
		plan.Add = next.Order()
		plan.Release = next.Order()
		return plan, nil
	}
	plan.From = old.Revision()
	if next.Revision() < old.Revision() {
		return Plan{}, errors.New("manifest revision is older than the active revision")
	}
	if next.Revision() == old.Revision() {
		if Digest(next.manifest) != Digest(old.manifest) {
			return Plan{}, errors.New("manifest contents differ at the current revision")
		}
		return plan, nil
	}
	oldServices, _ := index(old.manifest)
	nextServices, _ := index(next.manifest)
	for _, ref := range old.order {
		before := oldServices[ref]
		after, found := nextServices[ref]
		switch {
		case !found:
			plan.Remove = append(plan.Remove, ref)
		case !reflect.DeepEqual(before, after):
			plan.Changed = append(plan.Changed, ref)
		}
	}
	for _, ref := range next.order {
		if !old.Has(ref) {
			plan.Add = append(plan.Add, ref)
		}
	}
	affected := old.DependentsClosure(append(slices.Clone(plan.Remove), plan.Changed...))
	for _, ref := range old.ReverseOrder() {
		if affected[ref] {
			plan.Stop = append(plan.Stop, ref)
		}
	}
	added := make(map[Ref]bool, len(plan.Add))
	for _, ref := range plan.Add {
		added[ref] = true
	}
	for _, ref := range next.order {
		if affected[ref] || added[ref] {
			plan.Release = append(plan.Release, ref)
		}
	}
	return plan, nil
}
