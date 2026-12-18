// Package dispatcher holds the Dispatcher's routing table: the compiled
// identification rules of every Protocol, hot-reloaded from the Kubernetes
// API and looked up per connection namespace. Connection relay and dead-letter
// writing belong to later steps and are not part of this package yet.
package dispatcher

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	axisv1alpha1 "github.com/keveon/axis/internal/apis/v1alpha1"
	"github.com/keveon/axis/internal/identify"
)

var routingtableLogger = log.Log.WithName("dispatcher").WithName("routingtable")

const (
	// allNamespaces marks a rebuild that must list every Protocol at once.
	allNamespaces = metav1.NamespaceAll
	// rebuildInterval coalesces a burst of Protocol events into one rebuild
	// per namespace. It is far below the match timeout, so a Protocol change
	// becomes visible long before the next connection times out.
	rebuildInterval = 50 * time.Millisecond
)

// compiledSnapshot is one namespace's compiled table and the revision it was
// published at. The revision is a monotonically increasing counter local to
// the RoutingTable; the cache's ListMeta.ResourceVersion is not populated
// reliably, so it is not used.
type compiledSnapshot struct {
	table    *identify.CompiledRoutingTable
	revision uint64
}

// RoutingTable keeps one compiled routing table per namespace in sync with
// the Protocol objects in the cache. It is a manager Runnable; the data path
// only calls Snapshot.
//
// Snapshots are immutable and published through atomic pointers, so every
// connection matches against the rules it started with and a rebuild can
// never expose a half-built table.
type RoutingTable struct {
	cache cache.Cache

	synced    atomic.Bool
	revision  atomic.Uint64
	tables    sync.Map // namespace -> *compiledSnapshot
	dirty     chan string
	dirtySet  sync.Map // namespace -> struct{}
	startOnce sync.Once
}

// NewRoutingTable returns a RoutingTable backed by the manager's cache.
func NewRoutingTable(protocolCache cache.Cache) *RoutingTable {
	return &RoutingTable{
		cache: protocolCache,
		dirty: make(chan string, 256),
	}
}

// Start registers the Protocol handler and performs the first full rebuild
// before returning, so no connection is served with an empty table.
func (routingTable *RoutingTable) Start(ctx context.Context) error {
	var startErr error
	routingTable.startOnce.Do(func() {
		informer, err := routingTable.cache.GetInformer(ctx, &axisv1alpha1.Protocol{})
		if err != nil {
			startErr = fmt.Errorf("get Protocol informer: %w", err)
			return
		}
		if _, err := informer.AddEventHandler(protocolHandler{
			onChange: routingTable.markDirty,
		}); err != nil {
			startErr = fmt.Errorf("register Protocol handler: %w", err)
			return
		}
		if !routingTable.cache.WaitForCacheSync(ctx) {
			startErr = fmt.Errorf("Protocol cache did not sync: %w", ctx.Err())
			return
		}
		routingTable.rebuildAll(ctx)
		routingTable.synced.Store(true)
		go routingTable.run(ctx)
	})
	return startErr
}

// NeedLeaderElection is false: every replica serves connections and keeps
// its own table. Nothing here writes to the API server.
func (routingTable *RoutingTable) NeedLeaderElection() bool {
	return false
}

// Synced reports whether the first full rebuild has completed.
func (routingTable *RoutingTable) Synced() bool {
	return routingTable.synced.Load()
}

// Snapshot returns the compiled routing table of namespace. A namespace
// without usable Protocols yields an empty table, which rejects every
// connection with NoMatch.
func (routingTable *RoutingTable) Snapshot(namespace string) *identify.CompiledRoutingTable {
	if value, ok := routingTable.tables.Load(namespace); ok {
		return value.(*compiledSnapshot).table
	}
	return identify.CompileRoutingTable(namespace, nil)
}

// Revision reports which rebuild produced the namespace's table. It is 0
// when the namespace has no table and grows by one on every rebuild that
// publishes a table, so callers can wait for a change without inspecting
// rules. It carries no meaning across processes.
func (routingTable *RoutingTable) Revision(namespace string) uint64 {
	if value, ok := routingTable.tables.Load(namespace); ok {
		return value.(*compiledSnapshot).revision
	}
	return 0
}

// protocolHandler adapts informer callbacks to a namespace-level dirty mark.
type protocolHandler struct {
	onChange func(namespace string)
}

func (handler protocolHandler) OnAdd(object any, _ bool) {
	handler.onChange(namespaceOf(object))
}

func (handler protocolHandler) OnUpdate(_, newObject any) {
	handler.onChange(namespaceOf(newObject))
}

func (handler protocolHandler) OnDelete(object any) {
	handler.onChange(namespaceOf(object))
}

func namespaceOf(object any) string {
	if item, ok := object.(metav1.Object); ok {
		return item.GetNamespace()
	}
	return allNamespaces
}

func (routingTable *RoutingTable) markDirty(namespace string) {
	if _, alreadyQueued := routingTable.dirtySet.LoadOrStore(namespace, struct{}{}); alreadyQueued {
		return
	}
	select {
	case routingTable.dirty <- namespace:
	default:
		// The queue is full. The namespace stays in dirtySet; the periodic
		// sweep in run() picks it up on the next tick.
	}
}

func (routingTable *RoutingTable) run(ctx context.Context) {
	ticker := time.NewTicker(rebuildInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			routingTable.rebuildQueued(ctx)
		}
	}
}

// rebuildQueued rebuilds every namespace marked dirty since the last tick.
func (routingTable *RoutingTable) rebuildQueued(ctx context.Context) {
	var namespaces []string
	routingTable.dirtySet.Range(func(key, _ any) bool {
		namespace, _ := key.(string)
		routingTable.dirtySet.Delete(namespace)
		namespaces = append(namespaces, namespace)
		return true
	})
	for _, namespace := range namespaces {
		if namespace == allNamespaces {
			routingTable.rebuildAll(ctx)
			continue
		}
		routingTable.rebuildNamespace(ctx, namespace)
	}
	// Drain whatever markDirty appended to the channel while we were
	// rebuilding; those namespaces are already in dirtySet again.
	for {
		select {
		case <-routingTable.dirty:
		default:
			return
		}
	}
}

// rebuildAll lists every Protocol once and publishes one table per
// namespace. Namespaces that lost their last Protocol drop their table.
func (routingTable *RoutingTable) rebuildAll(ctx context.Context) {
	var protocols axisv1alpha1.ProtocolList
	if err := routingTable.cache.List(ctx, &protocols); err != nil {
		routingtableLogger.Error(err, "list Protocols for routing table rebuild")
		return
	}
	grouped := make(map[string][]axisv1alpha1.Protocol)
	for _, item := range protocols.Items {
		grouped[item.Namespace] = append(grouped[item.Namespace], item)
	}
	routingTable.tables.Range(func(key, _ any) bool {
		if namespace, ok := key.(string); ok {
			if _, present := grouped[namespace]; !present {
				routingTable.tables.Delete(namespace)
			}
		}
		return true
	})
	for namespace, items := range grouped {
		routingTable.publish(namespace, items)
	}
}

func (routingTable *RoutingTable) rebuildNamespace(ctx context.Context, namespace string) {
	var protocols axisv1alpha1.ProtocolList
	if err := routingTable.cache.List(ctx, &protocols, client.InNamespace(namespace)); err != nil {
		if apierrors.IsNotFound(err) {
			routingTable.tables.Delete(namespace)
			return
		}
		routingtableLogger.Error(err, "list Protocols for routing table rebuild", "namespace", namespace)
		return
	}
	if len(protocols.Items) == 0 {
		routingTable.tables.Delete(namespace)
		return
	}
	routingTable.publish(namespace, protocols.Items)
}

func (routingTable *RoutingTable) publish(namespace string, protocols []axisv1alpha1.Protocol) {
	table := identify.CompileRoutingTable(namespace, protocols)
	revision := routingTable.revision.Add(1)
	routingTable.tables.Store(namespace, &compiledSnapshot{table: table, revision: revision})
	routingtableLogger.V(1).Info("routing table rebuilt",
		"namespace", namespace,
		"protocols", len(protocols),
		"usable", len(table.Protocols()),
		"matchTimeout", table.MatchTimeout(),
		"bufferSize", table.BufferSize(),
	)
}

// ensure the handler satisfies the informer interface at compile time.
var _ toolscache.ResourceEventHandler = protocolHandler{}
