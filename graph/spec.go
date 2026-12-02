package graph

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

	"procanchorage/graph/jsondoc"
)

const (
	ManifestVersion = 1
	MaxManifest     = 2 << 20
	MaxServices     = 256
)

var serviceName = regexp.MustCompile("^[a-z][a-z0-9-]{0,63}$")
var envName = regexp.MustCompile("^[A-Za-z_][A-Za-z_0-9]{0,63}$")

type Manifest struct {
	Version  int                `json:"version"`
	Revision uint64             `json:"revision"`
	Services map[string]Service `json:"services"`
}

type Service struct {
	Command   []string          `json:"command"`
	Directory string            `json:"directory,omitempty"`
	Env       map[string]string `json:"env,omitempty"`
	After     []string          `json:"after,omitempty"`
	Listen    string            `json:"listen"`
	// ListenGroup optionally declares a named set of endpoints for this
	// service. The legacy Listen field always denotes the first endpoint, which
	// keeps its original descriptor and address meaning. When ListenGroup is
	// absent the service has exactly one endpoint and v1 documents are
	// byte-identical to earlier releases.
	ListenGroup *ListenGroup `json:"listen_group,omitempty"`
	Disabled    bool         `json:"disabled,omitempty"`
	Probe       Probe        `json:"probe"`
	Restart     Restart      `json:"restart"`
	StopMS      int          `json:"stop_ms"`
}

// ListenGroup is a named, ordered set of service endpoints. Endpoints[0] is the
// primary endpoint and is the one delivered on the original FD 3 descriptor.
type ListenGroup struct {
	Name      string     `json:"name"`
	Endpoints []Endpoint `json:"endpoints"`
}

type Endpoint struct {
	Name   string `json:"name"`
	Listen string `json:"listen"`
}

const MaxGroupEndpoints = 16

var endpointName = regexp.MustCompile("^[a-z][a-z0-9-]{0,63}$")

// ListenerEndpoints returns the service's endpoints in delivery order. A
// service without a group has the single legacy endpoint named "primary".
func (service Service) ListenerEndpoints() []Endpoint {
	if service.ListenGroup != nil {
		return slices.Clone(service.ListenGroup.Endpoints)
	}
	return []Endpoint{{Name: "primary", Listen: service.Listen}}
}

// Group returns the service's named listener group, or an empty name when the
// service keeps the legacy single-port contract.
func (service Service) Group() string {
	if service.ListenGroup == nil {
		return ""
	}
	return service.ListenGroup.Name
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

func Normalize(input Manifest) (Manifest, error) {
	if input.Version != ManifestVersion || input.Revision == 0 {
		return Manifest{}, errors.New("manifest requires version 1 and a positive revision")
	}
	if input.Services == nil || len(input.Services) > MaxServices {
		return Manifest{}, fmt.Errorf("manifest requires a services object with at most %d services", MaxServices)
	}
	out := Manifest{
		Version: input.Version, Revision: input.Revision,
		Services: make(map[string]Service, len(input.Services)),
	}
	fixed := make(map[string]string)
	for _, name := range Names(input.Services) {
		if !ValidName(name) {
			return Manifest{}, fmt.Errorf("invalid service name %q", name)
		}
		service, err := normalizeService(input.Services[name])
		if err != nil {
			return Manifest{}, fmt.Errorf("service %s: %w", name, err)
		}
		for _, endpoint := range service.ListenerEndpoints() {
			address, _ := netip.ParseAddrPort(endpoint.Listen)
			if address.Port() == 0 {
				continue
			}
			if other := fixed[endpoint.Listen]; other != "" {
				return Manifest{}, fmt.Errorf("services %s and %s request the same fixed listener %s", other, name, endpoint.Listen)
			}
			fixed[endpoint.Listen] = name
		}
		out.Services[name] = service
	}
	return out, nil
}

func normalizeService(service Service) (Service, error) {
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
	service.After = slices.Clone(service.After)
	slices.Sort(service.After)
	for i, name := range service.After {
		if !ValidName(name) || (i > 0 && service.After[i-1] == name) {
			return Service{}, fmt.Errorf("invalid or repeated dependency %q", name)
		}
	}
	// A grouped service takes its legacy Listen field from the group's first
	// endpoint so the FD 3 contract and the group agree. A service without a
	// group keeps the standalone Listen field.
	if service.ListenGroup != nil {
		if len(service.ListenGroup.Endpoints) == 0 {
			return Service{}, errors.New("listen_group.endpoints must not be empty")
		}
		first := service.ListenGroup.Endpoints[0].Listen
		if first == "" {
			first = "127.0.0.1:0"
		}
		if service.Listen != "" && service.Listen != first {
			return Service{}, errors.New("listen must equal the first listen_group endpoint")
		}
		service.Listen = first
	}
	if service.Listen == "" {
		service.Listen = "127.0.0.1:0"
	}
	address, err := normalizeListen(service.Listen)
	if err != nil {
		return Service{}, err
	}
	service.Listen = address
	if err := normalizeListenGroup(&service); err != nil {
		return Service{}, err
	}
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

func normalizeListen(raw string) (string, error) {
	address, err := netip.ParseAddrPort(raw)
	if err != nil || address.Addr().Zone() != "" || !address.Addr().IsLoopback() {
		return "", errors.New("listen must be a numeric loopback IP and port")
	}
	return netip.AddrPortFrom(address.Addr().Unmap(), address.Port()).String(), nil
}

func normalizeListenGroup(service *Service) error {
	group := service.ListenGroup
	if group == nil {
		return nil
	}
	if !endpointName.MatchString(group.Name) {
		return errors.New("listen_group.name must match [a-z][a-z0-9-]{0,63}")
	}
	if len(group.Endpoints) == 0 || len(group.Endpoints) > MaxGroupEndpoints {
		return fmt.Errorf("listen_group.endpoints must contain 1–%d entries", MaxGroupEndpoints)
	}
	seen := make(map[string]bool, len(group.Endpoints))
	endpoints := make([]Endpoint, len(group.Endpoints))
	for i, endpoint := range group.Endpoints {
		if !endpointName.MatchString(endpoint.Name) {
			return fmt.Errorf("listen_group endpoint %d has an invalid name", i)
		}
		if seen[endpoint.Name] {
			return fmt.Errorf("listen_group repeats endpoint %q", endpoint.Name)
		}
		seen[endpoint.Name] = true
		address, err := normalizeListen(endpoint.Listen)
		if err != nil {
			return fmt.Errorf("listen_group endpoint %q: %w", endpoint.Name, err)
		}
		endpoints[i] = Endpoint{Name: endpoint.Name, Listen: address}
	}
	// The legacy Listen field is the primary endpoint and must agree with the
	// first group member so both descriptors describe the same contract.
	if endpoints[0].Listen != service.Listen {
		return errors.New("listen_group first endpoint must match listen")
	}
	service.ListenGroup = &ListenGroup{Name: group.Name, Endpoints: endpoints}
	return nil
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

func ValidName(name string) bool {
	return serviceName.MatchString(name)
}

func Names[V any](values map[string]V) []string {
	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func Milliseconds(ms int) time.Duration {
	return time.Duration(ms) * time.Millisecond
}

func Digest(manifest Manifest) string {
	raw, _ := json.Marshal(manifest)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}
