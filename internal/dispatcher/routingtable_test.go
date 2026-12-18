package dispatcher_test

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	axisv1alpha1 "github.com/keveon/axis/internal/apis/v1alpha1"
	"github.com/keveon/axis/internal/dispatcher"
	"github.com/keveon/axis/internal/identify"
)

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatalf("add Kubernetes scheme: %v", err)
	}
	if err := axisv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("add Axis scheme: %v", err)
	}
	return scheme
}

type fixture struct {
	client    client.Client
	table     *dispatcher.RoutingTable
	ctx       context.Context
	cancel    context.CancelFunc
	namespace string
}

func startFixture(t *testing.T, namespace string) fixture {
	t.Helper()
	testEnv := &envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "api", "crds")}}
	config, err := testEnv.Start()
	if err != nil {
		t.Fatalf("start envtest: %v", err)
	}
	t.Cleanup(func() { _ = testEnv.Stop() })

	scheme := testScheme(t)
	protocolCache, err := cache.New(config, cache.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("create cache: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() {
		_ = protocolCache.Start(ctx)
	}()

	direct, err := client.New(config, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("create client: %v", err)
	}
	if err := direct.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}); err != nil {
		t.Fatalf("create namespace %s: %v", namespace, err)
	}

	table := dispatcher.NewRoutingTable(protocolCache)
	return fixture{client: direct, table: table, ctx: ctx, cancel: cancel, namespace: namespace}
}

func prefixProtocol(namespace string, name string, prefix string, priority int32) *axisv1alpha1.Protocol {
	return &axisv1alpha1.Protocol{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec: axisv1alpha1.ProtocolSpec{
			Header: []axisv1alpha1.HeaderField{
				{Name: "startMark", Offset: 0, Length: int32(len(prefix)), Encoding: axisv1alpha1.HeaderFieldEncodingASCII},
			},
			Rules: []axisv1alpha1.ProtocolRule{
				{Kind: axisv1alpha1.ProtocolMatchPrefix, Value: prefix, Priority: &priority},
			},
			Image: "registry.internal.example.com/axis/protocol-core:test",
		},
	}
}

func createProtocol(t *testing.T, fx fixture, protocol *axisv1alpha1.Protocol) {
	t.Helper()
	if err := fx.client.Create(fx.ctx, protocol); err != nil {
		t.Fatalf("create Protocol %s: %v", protocol.Name, err)
	}
}

// eventually polls until condition holds or the deadline passes.
func eventually(t *testing.T, fx fixture, condition func() bool, message string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		select {
		case <-fx.ctx.Done():
			t.Fatalf("context ended while waiting: %s", message)
		case <-time.After(10 * time.Millisecond):
		}
	}
	t.Fatalf("timed out waiting: %s", message)
}

func sniff(t *testing.T, table *identify.CompiledRoutingTable, payload string) *identify.SniffResult {
	t.Helper()
	result, err := table.Sniff(context.Background(), io.NopCloser(strings.NewReader(payload)))
	if err != nil {
		t.Fatalf("Sniff() = %v", err)
	}
	return result
}

func TestRoutingTableHotReloads(t *testing.T) {
	if _, found := os.LookupEnv("KUBEBUILDER_ASSETS"); !found {
		t.Skip("KUBEBUILDER_ASSETS is not configured")
	}
	fx := startFixture(t, "sensors")

	sl651 := prefixProtocol("sensors", "sl651", "\x7e\x7e", 100)
	createProtocol(t, fx, sl651)

	if err := fx.table.Start(fx.ctx); err != nil {
		t.Fatalf("Start() = %v", err)
	}
	if !fx.table.Synced() {
		t.Fatal("Synced() = false after Start")
	}

	// 1. The initial build picks up the Protocol.
	if got := sniff(t, fx.table.Snapshot("sensors"), "\x7e\x7e01"); got.State != identify.SniffMatched || got.Protocol.Name != "sl651" {
		t.Fatalf("initial snapshot: %+v", got)
	}
	// A namespace with no Protocols yields an empty, rejecting table.
	if got := sniff(t, fx.table.Snapshot("empty-ns"), "\x7e\x7e01"); got.State != identify.SniffRejected || got.Reason != identify.RejectNoMatch {
		t.Fatalf("empty namespace: %+v", got)
	}

	// 2. A snapshot taken before a rebuild keeps matching with the old rules.
	stale := fx.table.Snapshot("sensors")

	// 3. Adding a higher-priority Protocol changes the winner for a frame
	// that matches both.
	both := prefixProtocol("sensors", "both", "\x7e", 10)
	createProtocol(t, fx, both)
	eventually(t, fx, func() bool {
		return sniff(t, fx.table.Snapshot("sensors"), "\x7e\x7e01").Protocol != nil &&
			sniff(t, fx.table.Snapshot("sensors"), "\x7e\x7e01").Protocol.Name == "both"
	}, "higher-priority Protocol to win")

	if got := sniff(t, stale, "\x7e\x7e01"); got.Protocol == nil || got.Protocol.Name != "sl651" {
		t.Fatalf("stale snapshot changed underfoot: %+v", got)
	}

	// 4. Changing a Protocol's rules is picked up without restart.
	current := &axisv1alpha1.Protocol{}
	if err := fx.client.Get(fx.ctx, client.ObjectKeyFromObject(both), current); err != nil {
		t.Fatalf("get Protocol: %v", err)
	}
	current.Spec.Rules[0].Value = "##"
	current.Spec.Header[0].Length = 2
	if err := fx.client.Update(fx.ctx, current); err != nil {
		t.Fatalf("update Protocol: %v", err)
	}
	eventually(t, fx, func() bool {
		return sniff(t, fx.table.Snapshot("sensors"), "\x7e\x7e01").Protocol.Name == "sl651" &&
			sniff(t, fx.table.Snapshot("sensors"), "##01").Protocol.Name == "both"
	}, "updated rules to take effect")

	// 5. A Protocol with rules that do not compile is left out of the table
	// while the others keep matching.
	broken := prefixProtocol("sensors", "broken", "zz", 1)
	broken.Spec.Rules[0].Encoding = axisv1alpha1.PayloadEncodingBase64
	broken.Spec.Rules[0].Value = "not-base64!"
	createProtocol(t, fx, broken)
	eventually(t, fx, func() bool {
		table := fx.table.Snapshot("sensors")
		for _, item := range table.Protocols() {
			if item.Name == "broken" {
				return false
			}
		}
		return len(table.Protocols()) == 2
	}, "broken Protocol to be excluded")

	// 6. Deleting the last Protocol of another namespace drops its table.
	other := prefixProtocol("other-ns", "hj", "##", 100)
	if err := fx.client.Create(fx.ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "other-ns"}}); err != nil {
		t.Fatalf("create other namespace: %v", err)
	}
	createProtocol(t, fx, other)
	eventually(t, fx, func() bool {
		return fx.table.Revision("other-ns") > 0
	}, "other namespace to get a table")
	if err := fx.client.Delete(fx.ctx, other); err != nil {
		t.Fatalf("delete Protocol: %v", err)
	}
	eventually(t, fx, func() bool {
		return fx.table.Revision("other-ns") == 0
	}, "other namespace table to be dropped")
	// sensors is untouched by the other namespace's deletion.
	if got := sniff(t, fx.table.Snapshot("sensors"), "\x7e\x7e01"); got.Protocol == nil || got.Protocol.Name != "sl651" {
		t.Fatalf("sensors table disturbed by other namespace: %+v", got)
	}
}

func TestRoutingTableAggregatesPerNamespace(t *testing.T) {
	if _, found := os.LookupEnv("KUBEBUILDER_ASSETS"); !found {
		t.Skip("KUBEBUILDER_ASSETS is not configured")
	}
	fx := startFixture(t, "sensors")

	short := prefixProtocol("sensors", "short", "AB", 100)
	short.Spec.MatchTimeout = &metav1.Duration{Duration: 150 * time.Millisecond}
	short.Spec.BufferSize = ptrInt32(1024)
	long := prefixProtocol("sensors", "long", "CD", 100)
	long.Spec.MatchTimeout = &metav1.Duration{Duration: 250 * time.Millisecond}
	long.Spec.BufferSize = ptrInt32(8192)
	createProtocol(t, fx, short)
	createProtocol(t, fx, long)

	if err := fx.table.Start(fx.ctx); err != nil {
		t.Fatalf("Start() = %v", err)
	}
	table := fx.table.Snapshot("sensors")
	if table.MatchTimeout() != 150*time.Millisecond {
		t.Fatalf("MatchTimeout() = %s, want 150ms", table.MatchTimeout())
	}
	if table.BufferSize() != 8192 {
		t.Fatalf("BufferSize() = %d, want 8192", table.BufferSize())
	}

	// Raising short's timeout above long's makes long the new minimum.
	current := &axisv1alpha1.Protocol{}
	if err := fx.client.Get(fx.ctx, client.ObjectKeyFromObject(short), current); err != nil {
		t.Fatalf("get Protocol: %v", err)
	}
	current.Spec.MatchTimeout = &metav1.Duration{Duration: 400 * time.Millisecond}
	if err := fx.client.Update(fx.ctx, current); err != nil {
		t.Fatalf("update Protocol: %v", err)
	}
	eventually(t, fx, func() bool {
		return fx.table.Snapshot("sensors").MatchTimeout() == 250*time.Millisecond
	}, "aggregated timeout to follow the Protocol change")
}

func ptrInt32(value int32) *int32 {
	return &value
}
