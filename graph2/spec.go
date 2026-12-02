package graph2

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"net/url"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"procanchorage/graph"
	"procanchorage/graph/jsondoc"
)

const (
	ManifestVersion = 2
	MaxManifest     = 2 << 20
	MaxServices     = 256
)

var envName = regexp.MustCompile("^[A-Za-z_][A-Za-z_0-9]{0,63}$")

// Manifest is the version 2 launch declaration. Services are keyed by their
// canonical ref: a bare name for the default domain, "domain/name" otherwise.
type Manifest struct {
	Version  int                `json:"version"`
	Revision uint64             `json:"revision"`
	Domains  []string           `json:"domains,omitempty"`
	Services map[string]Service `json:"services"`
}

type Service struct {
	Command   []string          `json:"command"`
	Directory string            `json:"directory,omitempty"`
	Env       map[string]string `json:"env,omitempty"`
	After     []string          `json:"after,omitempty"`
	Listen    string            `json:"listen"`
	Disabled  bool              `json:"disabled,omitempty"`
	Probe     Probe             `json:"probe"`
	Restart   Restart           `json:"restart"`
	StopMS    int               `json:"stop_ms"`
}

type Probe struct {
	Path      string `json:"path"`
	EveryMS   int    `json:"every_ms"`
	TimeoutMS int    `json:"timeout_ms"`
	StartupMS int    `json:"startup_ms"`
}

type Restart struct {
	Mode      string `json:"mode"`
	BaseMS    int    `json:"base_ms"`
	MaximumMS int    `json:"maximum_ms"`
	StableMS  int    `json:"stable_ms"`
}

func Decode(reader io.Reader) (Manifest, error) {
	var manifest Manifest
	if err := jsondoc.Decode(reader, MaxManifest, &manifest); err != nil {
		return Manifest{}, fmt.Errorf("decode manifest: %w", err)
	}
	return Normalize(manifest)
}

// Normalize validates the manifest and returns a canonical copy whose service
// keys and dependency strings use the qualified ref form.
func Normalize(input Manifest) (Manifest, error) {
	if input.Version != ManifestVersion || input.Revision == 0 {
		return Manifest{}, errors.New("manifest requires version 2 and a positive revision")
	}
	if input.Services == nil || len(input.Services) > MaxServices {
		return Manifest{}, fmt.Errorf("manifest requires a services object with at most %d services", MaxServices)
	}
	domains, err := normalizeDomains(input.Domains)
	if err != nil {
		return Manifest{}, err
	}
	keys := make([]string, 0, len(input.Services))
	for key := range input.Services {
		keys = append(keys, key)
	}
	slices.Sort(keys)

	declared := make(map[Ref]Service, len(input.Services))
	canonicalKeys := make(map[Ref]string, len(input.Services))
	for _, key := range keys {
		ref, err := normalizeServiceKey(key, domains)
		if err != nil {
			return Manifest{}, err
		}
		if _, duplicate := canonicalKeys[ref]; duplicate {
			return Manifest{}, fmt.Errorf("duplicate service declaration for %s", ref)
		}
		service, err := normalizeService(input.Services[key], ref)
		if err != nil {
			return Manifest{}, fmt.Errorf("service %s: %w", ref, err)
		}
		declared[ref] = service
		canonicalKeys[ref] = ref.String()
	}

	out := Manifest{
		Version: input.Version, Revision: input.Revision,
		Services: make(map[string]Service, len(declared)),
	}
	for domain := range domains {
		if domain != DefaultDomain {
			out.Domains = append(out.Domains, domain)
		}
	}
	slices.Sort(out.Domains)
	addresses := make(map[string]string)
	for _, ref := range Refs(declared) {
		service := declared[ref]
		address, _ := netip.ParseAddrPort(service.Listen)
		if address.Port() != 0 {
			if other := addresses[service.Listen]; other != "" {
				return Manifest{}, fmt.Errorf("services %s and %s request the same fixed listener %s", other, ref, service.Listen)
			}
			addresses[service.Listen] = ref.String()
		}
		out.Services[ref.String()] = service
	}
	return out, nil
}

func normalizeDomains(input []string) (map[string]bool, error) {
	domains := map[string]bool{DefaultDomain: true}
	for _, domain := range input {
		if !ValidDomain(domain) {
			return nil, fmt.Errorf("invalid domain name %q", domain)
		}
		if domains[domain] {
			return nil, fmt.Errorf("domain %q is declared more than once", domain)
		}
		domains[domain] = true
	}
	return domains, nil
}

func normalizeServiceKey(key string, domains map[string]bool) (Ref, error) {
	ref, err := ParseRef(key)
	if err != nil {
		return Ref{}, err
	}
	if ref.Domain == "" {
		ref.Domain = DefaultDomain
	}
	if !domains[ref.Domain] {
		return Ref{}, fmt.Errorf("service %s uses undeclared domain %q", ref, ref.Domain)
	}
	return ref, nil
}

func normalizeService(service Service, owner Ref) (Service, error) {
	if len(service.Command) == 0 || len(service.Command) > 64 {
		return Service{}, errors.New("command must contain 1–64 arguments")
	}
	if !cleanAbsolutePath(service.Command[0]) {
		return Service{}, errors.New("executable must be a clean absolute path")
	}
	for _, arg := range service.Command {
		if len(arg) > 4096 || strings.ContainsRune(arg, 0) {
			return Service{}, errors.New("invalid command argument")
		}
	}
	if service.Directory != "" && !cleanAbsolutePath(service.Directory) {
		return Service{}, errors.New("directory must be a clean absolute path")
	}
	service.Command = slices.Clone(service.Command)
	env, err := normalizeEnv(service.Env)
	if err != nil {
		return Service{}, err
	}
	service.Env = env
	if len(service.After) > MaxServices {
		return Service{}, errors.New("too many dependencies")
	}
	dependencies := make([]Ref, 0, len(service.After))
	seen := make(map[Ref]bool, len(service.After))
	for _, raw := range service.After {
		ref, err := In(raw, owner.Domain)
		if err != nil {
			return Service{}, fmt.Errorf("invalid dependency %q: %w", raw, err)
		}
		if seen[ref] {
			return Service{}, fmt.Errorf("repeated dependency %s", ref)
		}
		seen[ref] = true
		dependencies = append(dependencies, ref)
	}
	slices.SortFunc(dependencies, compareRefs)
	service.After = make([]string, len(dependencies))
	for i, ref := range dependencies {
		if ref.Domain == owner.Domain {
			// Same-domain dependency: the bare name resolves to this domain.
			service.After[i] = ref.Name
		} else {
			// Cross-domain dependency: the explicit domain is mandatory and
			// must survive normalization, including for the default domain.
			service.After[i] = ref.Qualified()
		}
	}
	if service.Listen == "" {
		service.Listen = "127.0.0.1:0"
	}
	address, err := netip.ParseAddrPort(service.Listen)
	if err != nil || address.Addr().Zone() != "" || !address.Addr().IsLoopback() {
		return Service{}, errors.New("listen must be a numeric loopback IP and port")
	}
	service.Listen = netip.AddrPortFrom(address.Addr().Unmap(), address.Port()).String()
	if err := normalizeProbe(&service.Probe); err != nil {
		return Service{}, err
	}
	if err := normalizeRestart(&service.Restart); err != nil {
		return Service{}, err
	}
	if err := defaultMS(&service.StopMS, 1500, 20, 30000, "stop_ms"); err != nil {
		return Service{}, err
	}
	return service, nil
}

func normalizeEnv(input map[string]string) (map[string]string, error) {
	if len(input) > 64 {
		return nil, errors.New("too many environment entries")
	}
	if len(input) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(input))
	for key, value := range input {
		if !envName.MatchString(key) || strings.HasPrefix(key, "PROCANCHORAGE_") ||
			strings.ContainsRune(value, 0) || len(value) > 4096 {
			return nil, fmt.Errorf("invalid environment entry %q", key)
		}
		out[key] = value
	}
	return out, nil
}

func normalizeProbe(probe *Probe) error {
	if probe.Path == "" {
		probe.Path = "/ready"
	}
	if !strings.HasPrefix(probe.Path, "/") || strings.HasPrefix(probe.Path, "//") ||
		strings.ContainsAny(probe.Path, "?#\\\r\n\t ") || len(probe.Path) > 128 {
		return errors.New("probe.path must be an absolute HTTP path")
	}
	if _, err := url.ParseRequestURI(probe.Path); err != nil {
		return errors.New("probe.path contains invalid HTTP escaping")
	}
	if err := defaultMS(&probe.EveryMS, 100, 10, 60000, "probe.every_ms"); err != nil {
		return err
	}
	if err := defaultMS(&probe.TimeoutMS, 80, 5, 30000, "probe.timeout_ms"); err != nil {
		return err
	}
	if err := defaultMS(&probe.StartupMS, 3000, 20, 120000, "probe.startup_ms"); err != nil {
		return err
	}
	if probe.TimeoutMS > probe.StartupMS {
		return errors.New("probe timeout exceeds the startup window")
	}
	return nil
}

func normalizeRestart(restart *Restart) error {
	if restart.Mode == "" {
		restart.Mode = "on-failure"
	}
	switch restart.Mode {
	case "never", "on-failure", "always":
	default:
		return errors.New("restart.mode must be never, on-failure or always")
	}
	if err := defaultMS(&restart.BaseMS, 200, 10, 120000, "restart.base_ms"); err != nil {
		return err
	}
	if err := defaultMS(&restart.MaximumMS, 2000, 10, 300000, "restart.maximum_ms"); err != nil {
		return err
	}
	if err := defaultMS(&restart.StableMS, 5000, 20, 3600000, "restart.stable_ms"); err != nil {
		return err
	}
	if restart.BaseMS > restart.MaximumMS {
		return errors.New("restart base exceeds the maximum")
	}
	return nil
}

func defaultMS(value *int, fallback, minimum, maximum int, field string) error {
	if *value == 0 {
		*value = fallback
	}
	if *value < minimum || *value > maximum {
		return fmt.Errorf("%s must be in [%d, %d] milliseconds", field, minimum, maximum)
	}
	return nil
}

func cleanAbsolutePath(path string) bool {
	return len(path) <= 4096 && filepath.IsAbs(path) && filepath.Clean(path) == path && !strings.ContainsRune(path, 0)
}

// Refs returns the declared services in stable lexical order of their
// canonical identifiers.
func Refs[V any](values map[Ref]V) []Ref {
	refs := make([]Ref, 0, len(values))
	for ref := range values {
		refs = append(refs, ref)
	}
	slices.SortFunc(refs, compareRefs)
	return refs
}

func compareRefs(a, b Ref) int {
	if a.Domain != b.Domain {
		// The default domain always sorts first so its services keep the
		// bare-name ordering native v1 documents had.
		if a.Domain == DefaultDomain {
			return -1
		}
		if b.Domain == DefaultDomain {
			return 1
		}
		return strings.Compare(a.Domain, b.Domain)
	}
	return strings.Compare(a.Name, b.Name)
}

// KeyRefs parses the canonical string keys of a normalized manifest.
func KeyRefs(manifest Manifest) ([]Ref, error) {
	refs := make([]Ref, 0, len(manifest.Services))
	for key := range manifest.Services {
		ref, err := ParseQualified(key)
		if err != nil {
			// Bare keys belong to the default domain.
			parsed, perr := ParseRef(key)
			if perr != nil || parsed.Domain != "" {
				return nil, fmt.Errorf("invalid normalized service key %q", key)
			}
			parsed.Domain = DefaultDomain
			ref = parsed
		}
		refs = append(refs, ref)
	}
	slices.SortFunc(refs, compareRefs)
	return refs, nil
}

func Milliseconds(ms int) time.Duration {
	return time.Duration(ms) * time.Millisecond
}

func Digest(manifest Manifest) string {
	raw, _ := json.Marshal(manifest)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// MigrateV1 lifts a normalized native version 1 manifest into the version 2
// domain model. Every v1 service and dependency is placed in the default
// domain, so historical bare identifiers continue to resolve.
func MigrateV1(input graph.Manifest) Manifest {
	manifest := Manifest{Version: ManifestVersion, Revision: input.Revision, Services: make(map[string]Service, len(input.Services))}
	for _, name := range graph.Names(input.Services) {
		old := input.Services[name]
		service := Service{
			Command: slices.Clone(old.Command), Directory: old.Directory,
			Listen: old.Listen, Disabled: old.Disabled, StopMS: old.StopMS,
			Probe: Probe{
				Path: old.Probe.Path, EveryMS: old.Probe.EveryMS,
				TimeoutMS: old.Probe.TimeoutMS, StartupMS: old.Probe.StartupMS,
			},
			Restart: Restart{
				Mode: old.Restart.Mode, BaseMS: old.Restart.BaseMS,
				MaximumMS: old.Restart.MaximumMS, StableMS: old.Restart.StableMS,
			},
		}
		if len(old.Env) != 0 {
			service.Env = mapsClone(old.Env)
		}
		if len(old.After) != 0 {
			service.After = slices.Clone(old.After)
		}
		manifest.Services[name] = service
	}
	normalized, err := Normalize(manifest)
	if err != nil {
		// A manifest that passed v1 validation cannot fail this translation.
		panic(fmt.Sprintf("v1 manifest could not be migrated to v2: %v", err))
	}
	return normalized
}

func mapsClone(input map[string]string) map[string]string {
	out := make(map[string]string, len(input))
	for key, value := range input {
		out[key] = value
	}
	return out
}
