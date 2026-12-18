package protocolcore

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/log"

	axisv1alpha1 "github.com/keveon/axis/internal/apis/v1alpha1"
	"github.com/keveon/axis/internal/identify"
)

var protocolLogger = log.Log.WithName("protocolcore").WithName("protocol")

// ProtocolConfig is the immutable, compiled view of the Protocol object this
// core process belongs to. It is rebuilt when the object changes and read
// once per connection.
type ProtocolConfig struct {
	Protocol *axisv1alpha1.Protocol
	// Header is the compiled Protocol.spec.header.
	Header *identify.CompiledHeader
	// DetectorTimeout bounds one Detector round.
	DetectorTimeout time.Duration
	// MaxFrameBytes is the raw prefix length handed to Detectors.
	MaxFrameBytes int
	// BufferSize is the most pre-parsing retains for one connection.
	BufferSize int
	// Transport is TCP or UDP.
	Transport axisv1alpha1.Transport
}

// ProtocolWatcher keeps the compiled ProtocolConfig of one Protocol object
// in sync with the Kubernetes API. It is a manager Runnable; the data path
// only calls Snapshot. It watches exactly the object named in its
// configuration: the core process must not know about other Protocols.
type ProtocolWatcher struct {
	cache     cache.Cache
	namespace string
	name      string

	current atomic.Pointer[ProtocolConfig]
	synced  atomic.Bool
	dirty   chan struct{}
}

// NewProtocolWatcher returns a watcher for the given Protocol object.
func NewProtocolWatcher(protocolCache cache.Cache, namespace string, name string) *ProtocolWatcher {
	return &ProtocolWatcher{
		cache:     protocolCache,
		namespace: namespace,
		name:      name,
		dirty:     make(chan struct{}, 1),
	}
}

// Start registers the handler and performs the first load before returning.
// A core process that cannot load its Protocol is not ready: without the
// header declaration it cannot pre-parse anything.
func (watcher *ProtocolWatcher) Start(ctx context.Context) error {
	informer, err := watcher.cache.GetInformer(ctx, &axisv1alpha1.Protocol{})
	if err != nil {
		return fmt.Errorf("get Protocol informer: %w", err)
	}
	if _, err := informer.AddEventHandler(toolscache.FilteringResourceEventHandler{
		FilterFunc: func(object any) bool {
			item, ok := object.(*axisv1alpha1.Protocol)
			return ok && item.Namespace == watcher.namespace && item.Name == watcher.name
		},
		Handler: toolscache.ResourceEventHandlerFuncs{
			AddFunc:    func(any) { watcher.markDirty() },
			UpdateFunc: func(_, _ any) { watcher.markDirty() },
			DeleteFunc: func(any) { watcher.markDirty() },
		},
	}); err != nil {
		return fmt.Errorf("register Protocol handler: %w", err)
	}
	if !watcher.cache.WaitForCacheSync(ctx) {
		return fmt.Errorf("Protocol cache did not sync: %w", ctx.Err())
	}
	// The initial list has already been delivered as events; drop the
	// resulting mark so the first load below is not immediately repeated.
	select {
	case <-watcher.dirty:
	default:
	}
	if err := watcher.reload(ctx); err != nil {
		return err
	}
	watcher.synced.Store(true)
	go watcher.run(ctx)
	return nil
}

// NeedLeaderElection is false: the core process is a single replica that
// serves connections and reads the API server only.
func (watcher *ProtocolWatcher) NeedLeaderElection() bool {
	return false
}

// Synced reports whether the first load completed.
func (watcher *ProtocolWatcher) Synced() bool {
	return watcher.synced.Load()
}

// Snapshot returns the current compiled config, or nil before the first
// load or after the Protocol object was deleted.
func (watcher *ProtocolWatcher) Snapshot() *ProtocolConfig {
	return watcher.current.Load()
}

func (watcher *ProtocolWatcher) markDirty() {
	select {
	case watcher.dirty <- struct{}{}:
	default:
	}
}

func (watcher *ProtocolWatcher) run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-watcher.dirty:
			if err := watcher.reload(ctx); err != nil {
				protocolLogger.Error(err, "reload Protocol", "namespace", watcher.namespace, "protocol", watcher.name)
			}
		}
	}
}

// reload reads the object and publishes a new compiled config. A Protocol
// that fails to compile keeps the previous config so that a bad edit does
// not stop the data path; the Operator reports HeaderValid=False.
func (watcher *ProtocolWatcher) reload(ctx context.Context) error {
	var protocol axisv1alpha1.Protocol
	err := watcher.cache.Get(ctx, types.NamespacedName{Namespace: watcher.namespace, Name: watcher.name}, &protocol)
	if err != nil {
		if apierrors.IsNotFound(err) {
			protocolLogger.Info("Protocol object not found", "namespace", watcher.namespace, "protocol", watcher.name)
			return nil
		}
		return fmt.Errorf("get Protocol: %w", err)
	}
	config, err := compileProtocolConfig(&protocol)
	if err != nil {
		if watcher.current.Load() == nil {
			return err
		}
		protocolLogger.Error(err, "keep previous Protocol config", "namespace", watcher.namespace, "protocol", watcher.name)
		return nil
	}
	watcher.current.Store(config)
	protocolLogger.V(1).Info("Protocol config loaded",
		"namespace", watcher.namespace,
		"protocol", watcher.name,
		"headerBytes", config.Header.Size(),
		"detectorTimeout", config.DetectorTimeout,
		"maxFrameBytes", config.MaxFrameBytes,
	)
	return nil
}

func compileProtocolConfig(protocol *axisv1alpha1.Protocol) (*ProtocolConfig, error) {
	header, err := identify.CompileHeader(protocol)
	if err != nil {
		return nil, err
	}
	transport := axisv1alpha1.TransportTCP
	if protocol.Spec.Transport != "" {
		transport = axisv1alpha1.Transport(protocol.Spec.Transport)
	}
	return &ProtocolConfig{
		Protocol:        protocol,
		Header:          header,
		DetectorTimeout: identify.DetectorTimeout(protocol),
		MaxFrameBytes:   identify.DetectorMaxFrameBytes(protocol),
		BufferSize:      identify.BufferSize(protocol),
		Transport:       transport,
	}, nil
}
