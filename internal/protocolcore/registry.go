package protocolcore

import (
	"net"
	"sort"
	"strconv"
	"sync"
)

// Endpoint is one registered Parser Pod. Its Codec address is the peer IP of
// the registration connection plus the port reported in the register
// message, so every replica of a Parser registers as its own endpoint.
type Endpoint struct {
	Parser    string
	Namespace string
	Priority  int32
	CodecPort int32
	PeerIP    string

	// codec writes detect requests on the registration connection.
	codec *lineCodec
	// connection backs codec. Writes carry a deadline so a Parser that
	// stopped reading cannot stall every other Parser's Detector round.
	connection net.Conn
	// routes detectResult answers back to the round that is waiting for
	// them.
	results *resultRouter
}

// CodecAddress returns the host:port the core process dials to hand over a
// device connection.
func (endpoint *Endpoint) CodecAddress() string {
	return net.JoinHostPort(endpoint.PeerIP, strconv.Itoa(int(endpoint.CodecPort)))
}

// Key uniquely identifies the endpoint within the registry.
func (endpoint *Endpoint) Key() string {
	return endpoint.CodecAddress()
}

// Registry is the in-memory set of Parsers registered with this core
// process. It only ever lives in memory: a core process restart means every
// Parser re-registers.
type Registry struct {
	mu        sync.RWMutex
	endpoints map[string]*Endpoint
	// parsers counts endpoints per "namespace/parser" so the gauge and the
	// Operator can tell a Parser with several replicas from several Parsers.
	parsers map[string]int
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry {
	return &Registry{
		endpoints: make(map[string]*Endpoint),
		parsers:   make(map[string]int),
	}
}

// Add registers an endpoint. An endpoint with the same Codec address replaces
// the previous one; this happens when a Parser Pod restarts quickly and keeps
// its IP.
func (registry *Registry) Add(endpoint *Endpoint) {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if previous, ok := registry.endpoints[endpoint.Key()]; ok {
		registry.removeLocked(previous)
	}
	registry.endpoints[endpoint.Key()] = endpoint
	registry.parsers[parserKey(endpoint.Namespace, endpoint.Parser)]++
}

// Remove unregisters the endpoint with the given key, if present.
func (registry *Registry) Remove(key string) {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if endpoint, ok := registry.endpoints[key]; ok {
		delete(registry.endpoints, key)
		registry.removeLocked(endpoint)
	}
}

func (registry *Registry) removeLocked(endpoint *Endpoint) {
	key := parserKey(endpoint.Namespace, endpoint.Parser)
	registry.parsers[key]--
	if registry.parsers[key] <= 0 {
		delete(registry.parsers, key)
	}
}

// Endpoints returns a snapshot of the registered endpoints in selection
// order: priority first, then namespace, parser name and Codec address. The
// Detector round walks the list in this order, and the first claiming
// endpoint is the winner.
func (registry *Registry) Endpoints() []*Endpoint {
	registry.mu.RLock()
	snapshot := make([]*Endpoint, 0, len(registry.endpoints))
	for _, endpoint := range registry.endpoints {
		snapshot = append(snapshot, endpoint)
	}
	registry.mu.RUnlock()
	sortEndpoints(snapshot)
	return snapshot
}

// RegisteredParsers returns the number of endpoints registered per
// "namespace/parser".
func (registry *Registry) RegisteredParsers() map[string]int {
	registry.mu.RLock()
	defer registry.mu.RUnlock()
	parsers := make(map[string]int, len(registry.parsers))
	for key, count := range registry.parsers {
		parsers[key] = count
	}
	return parsers
}

// Len returns the number of registered endpoints.
func (registry *Registry) Len() int {
	registry.mu.RLock()
	defer registry.mu.RUnlock()
	return len(registry.endpoints)
}

func parserKey(namespace string, parser string) string {
	return namespace + "/" + parser
}

func sortEndpoints(endpoints []*Endpoint) {
	sort.SliceStable(endpoints, func(left int, right int) bool {
		if endpoints[left].Priority != endpoints[right].Priority {
			return endpoints[left].Priority < endpoints[right].Priority
		}
		if endpoints[left].Namespace != endpoints[right].Namespace {
			return endpoints[left].Namespace < endpoints[right].Namespace
		}
		if endpoints[left].Parser != endpoints[right].Parser {
			return endpoints[left].Parser < endpoints[right].Parser
		}
		return endpoints[left].Key() < endpoints[right].Key()
	})
}
