package graph

import (
	"container/heap"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
)

type Edge struct {
	Dependency string `json:"dependency"`
	Service    string `json:"service"`
}

type Topology struct {
	manifest  Manifest
	order     []string
	children  map[string][]string
	positions map[string]int
}

type CycleError struct{ Path []string }

func (err *CycleError) Error() string {
	return "dependency cycle: " + strings.Join(err.Path, " -> ")
}

type MissingDependencyError struct {
	Service, Dependency string
}

func (err *MissingDependencyError) Error() string {
	return fmt.Sprintf("service %s depends on undeclared service %s", err.Service, err.Dependency)
}

func Build(input Manifest) (*Topology, error) {
	manifest, err := Normalize(input)
	if err != nil {
		return nil, err
	}
	topology := &Topology{
		manifest: manifest, children: make(map[string][]string, len(manifest.Services)),
		positions: make(map[string]int, len(manifest.Services)),
	}
	counts := make(map[string]int, len(manifest.Services))
	queue := make(nameHeap, 0, len(manifest.Services))
	for _, name := range Names(manifest.Services) {
		service := manifest.Services[name]
		counts[name] = len(service.After)
		if len(service.After) == 0 {
			queue = append(queue, name)
		}
		for _, dependency := range service.After {
			if _, exists := manifest.Services[dependency]; !exists {
				return nil, &MissingDependencyError{name, dependency}
			}
			topology.children[dependency] = append(topology.children[dependency], name)
		}
	}
	heap.Init(&queue)
	for queue.Len() != 0 {
		name := heap.Pop(&queue).(string)
		topology.positions[name] = len(topology.order)
		topology.order = append(topology.order, name)
		for _, child := range topology.children[name] {
			counts[child]--
			if counts[child] == 0 {
				heap.Push(&queue, child)
			}
		}
	}
	if len(topology.order) != len(manifest.Services) {
		return nil, &CycleError{Path: findCycle(manifest.Services, counts)}
	}
	return topology, nil
}

func findCycle(services map[string]Service, remaining map[string]int) []string {
	walked := make(map[string]bool, len(services))
	onPath := make(map[string]int)
	var path []string
	var visit func(string) []string
	visit = func(name string) []string {
		if index, seen := onPath[name]; seen {
			return append(slices.Clone(path[index:]), name)
		}
		if walked[name] || remaining[name] == 0 {
			return nil
		}
		onPath[name] = len(path)
		path = append(path, name)
		for _, dependency := range services[name].After {
			if cycle := visit(dependency); len(cycle) != 0 {
				return cycle
			}
		}
		path = path[:len(path)-1]
		delete(onPath, name)
		walked[name] = true
		return nil
	}
	for _, name := range Names(services) {
		if cycle := visit(name); len(cycle) != 0 {
			return cycle
		}
	}
	return nil
}

func (topology *Topology) Revision() uint64 { return topology.manifest.Revision }

func (topology *Topology) Order() []string { return slices.Clone(topology.order) }

func (topology *Topology) ReverseOrder() []string {
	order := topology.Order()
	slices.Reverse(order)
	return order
}

func (topology *Topology) Has(name string) bool {
	_, present := topology.positions[name]
	return present
}

func (topology *Topology) Service(name string) (Service, bool) {
	service, present := topology.manifest.Services[name]
	return service, present
}

func (topology *Topology) Dependencies(name string) []string {
	return slices.Clone(topology.manifest.Services[name].After)
}

func (topology *Topology) Dependents(name string) []string {
	return slices.Clone(topology.children[name])
}

func (topology *Topology) Edges() []Edge {
	edges := make([]Edge, 0)
	for _, name := range topology.order {
		for _, dependency := range topology.manifest.Services[name].After {
			edges = append(edges, Edge{dependency, name})
		}
	}
	return edges
}

func (topology *Topology) Waves() [][]string {
	depth := make(map[string]int, len(topology.order))
	waves := make([][]string, 0)
	for _, name := range topology.order {
		level := 0
		for _, dependency := range topology.manifest.Services[name].After {
			level = max(level, depth[dependency]+1)
		}
		depth[name] = level
		if level == len(waves) {
			waves = append(waves, nil)
		}
		waves[level] = append(waves[level], name)
	}
	return waves
}

func (topology *Topology) DependentsClosure(roots []string) map[string]bool {
	seen := make(map[string]bool, len(roots))
	todo := slices.Clone(roots)
	for len(todo) != 0 {
		name := todo[len(todo)-1]
		todo = todo[:len(todo)-1]
		if seen[name] || !topology.Has(name) {
			continue
		}
		seen[name] = true
		todo = append(todo, topology.children[name]...)
	}
	return seen
}

func (topology *Topology) Blockers(name string, ready func(string) bool) []string {
	var blockers []string
	for _, dependency := range topology.manifest.Services[name].After {
		if !ready(dependency) {
			blockers = append(blockers, dependency)
		}
	}
	return blockers
}

type Plan struct {
	From    uint64   `json:"from"`
	To      uint64   `json:"to"`
	Stop    []string `json:"stop"`
	Remove  []string `json:"remove"`
	Add     []string `json:"add"`
	Changed []string `json:"changed"`
	// Retain lists services whose declaration changed only by removing one or
	// more dependency edges. Their running processes, PIDs and listener leases
	// stay valid and are retargeted to the new topology instead of restarted.
	Retain  []string `json:"retain,omitempty"`
	Release []string `json:"release"`
}

// EdgeRemovalOnly reports whether before and after are identical except for
// the After list, and every remaining dependency was already declared before
// (the edge set only shrank). Adding or reassigning an edge is a real
// declaration change and follows the ordinary restart convergence.
func EdgeRemovalOnly(before, after Service) bool {
	strippedBefore, strippedAfter := before, after
	strippedBefore.After = nil
	strippedAfter.After = nil
	if !reflect.DeepEqual(strippedBefore, strippedAfter) {
		return false
	}
	if len(after.After) >= len(before.After) {
		return false
	}
	oldDependencies := make(map[string]bool, len(before.After))
	for _, dependency := range before.After {
		oldDependencies[dependency] = true
	}
	for _, dependency := range after.After {
		if !oldDependencies[dependency] {
			return false
		}
	}
	return true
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
	for _, name := range old.order {
		before := old.manifest.Services[name]
		after, found := next.manifest.Services[name]
		switch {
		case !found:
			plan.Remove = append(plan.Remove, name)
		case EdgeRemovalOnly(before, after):
			plan.Retain = append(plan.Retain, name)
		case !reflect.DeepEqual(before, after):
			plan.Changed = append(plan.Changed, name)
		}
	}
	for _, name := range next.order {
		if !old.Has(name) {
			plan.Add = append(plan.Add, name)
		}
	}
	// Edge-only removals do not seed the restart closure: the retained
	// processes stay alive and the new edge set governs their dependencies.
	affected := old.DependentsClosure(append(slices.Clone(plan.Remove), plan.Changed...))
	for _, name := range old.ReverseOrder() {
		if affected[name] {
			plan.Stop = append(plan.Stop, name)
		}
	}
	added := make(map[string]bool, len(plan.Add))
	for _, name := range plan.Add {
		added[name] = true
	}
	retained := make(map[string]bool, len(plan.Retain))
	for _, name := range plan.Retain {
		retained[name] = true
	}
	for _, name := range next.order {
		if affected[name] || added[name] || retained[name] {
			plan.Release = append(plan.Release, name)
		}
	}
	return plan, nil
}

type nameHeap []string

func (names nameHeap) Len() int           { return len(names) }
func (names nameHeap) Less(i, j int) bool { return names[i] < names[j] }
func (names nameHeap) Swap(i, j int)      { names[i], names[j] = names[j], names[i] }
func (names *nameHeap) Push(value any)    { *names = append(*names, value.(string)) }
func (names *nameHeap) Pop() any {
	last := len(*names) - 1
	value := (*names)[last]
	*names = (*names)[:last]
	return value
}
