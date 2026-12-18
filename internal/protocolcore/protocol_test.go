package protocolcore_test

import (
	"context"
	"path/filepath"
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
	"github.com/keveon/axis/internal/protocolcore"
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
	client  client.Client
	watcher *protocolcore.ProtocolWatcher
	ctx     context.Context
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
	protocolCache, err := cache.New(config, cache.Options{Scheme: scheme, DefaultNamespaces: map[string]cache.Config{namespace: {}}})
	if err != nil {
		t.Fatalf("create cache: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = protocolCache.Start(ctx) }()

	direct, err := client.New(config, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("create client: %v", err)
	}
	if err := direct.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}); err != nil {
		t.Fatalf("create namespace %s: %v", namespace, err)
	}
	return fixture{
		client:  direct,
		watcher: protocolcore.NewProtocolWatcher(protocolCache, namespace, "sl651"),
		ctx:     ctx,
	}
}

func sl651Protocol(namespace string, timeout time.Duration) *axisv1alpha1.Protocol {
	return &axisv1alpha1.Protocol{
		ObjectMeta: metav1.ObjectMeta{Name: "sl651", Namespace: namespace},
		Spec: axisv1alpha1.ProtocolSpec{
			Transport: "TCP",
			Header: []axisv1alpha1.HeaderField{
				{Name: "startMark", Offset: 0, Length: 2, Encoding: axisv1alpha1.HeaderFieldEncodingHex},
				{Name: "stationAddress", Offset: 3, Length: 5, Encoding: axisv1alpha1.HeaderFieldEncodingBCD},
			},
			Rules:    []axisv1alpha1.ProtocolRule{{Kind: axisv1alpha1.ProtocolMatchMagic, Value: "fn4=", Encoding: axisv1alpha1.PayloadEncodingBase64}},
			Image:    "registry.internal.example.com/axis/protocol-core:test",
			Detector: axisv1alpha1.DetectorConfig{Timeout: &metav1.Duration{Duration: timeout}},
		},
	}
}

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

func TestProtocolWatcherLoadsAndHotReloads(t *testing.T) {
	fx := startFixture(t, "sensors")
	if err := fx.client.Create(fx.ctx, sl651Protocol("sensors", 150*time.Millisecond)); err != nil {
		t.Fatalf("create Protocol: %v", err)
	}
	if err := fx.watcher.Start(fx.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if !fx.watcher.Synced() {
		t.Fatal("Synced = false after Start")
	}
	snapshot := fx.watcher.Snapshot()
	if snapshot == nil {
		t.Fatal("Snapshot = nil after Start")
	}
	if snapshot.DetectorTimeout != 150*time.Millisecond || snapshot.Header.Size() != 8 || snapshot.MaxFrameBytes != 64 {
		t.Fatalf("snapshot = timeout %s header %d frame %d", snapshot.DetectorTimeout, snapshot.Header.Size(), snapshot.MaxFrameBytes)
	}
	fields, err := snapshot.Header.Parse([]byte{0x7E, 0x7E, 0x01, 0x00, 0x12, 0x34, 0x56, 0x78})
	if err != nil || fields["stationAddress"] != "0012345678" {
		t.Fatalf("Parse = %v, %v", fields, err)
	}

	// Change the Detector timeout and add a field.
	var current axisv1alpha1.Protocol
	if err := fx.client.Get(fx.ctx, client.ObjectKeyFromObject(sl651Protocol("sensors", 0)), &current); err != nil {
		t.Fatalf("get Protocol: %v", err)
	}
	current.Spec.Detector.Timeout = &metav1.Duration{Duration: 400 * time.Millisecond}
	current.Spec.Header = append(current.Spec.Header, axisv1alpha1.HeaderField{Name: "functionCode", Offset: 10, Length: 1, Encoding: axisv1alpha1.HeaderFieldEncodingBCD})
	if err := fx.client.Update(fx.ctx, &current); err != nil {
		t.Fatalf("update Protocol: %v", err)
	}
	eventually(t, fx, func() bool {
		snapshot := fx.watcher.Snapshot()
		return snapshot.DetectorTimeout == 400*time.Millisecond && snapshot.Header.Size() == 11
	}, "Detector timeout and header to reload")
}

func TestProtocolWatcherKeepsLastGoodConfigOnBadEdit(t *testing.T) {
	fx := startFixture(t, "sensors")
	if err := fx.client.Create(fx.ctx, sl651Protocol("sensors", 150*time.Millisecond)); err != nil {
		t.Fatalf("create Protocol: %v", err)
	}
	if err := fx.watcher.Start(fx.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	before := fx.watcher.Snapshot()

	var current axisv1alpha1.Protocol
	if err := fx.client.Get(fx.ctx, client.ObjectKeyFromObject(sl651Protocol("sensors", 0)), &current); err != nil {
		t.Fatalf("get Protocol: %v", err)
	}
	// Overlapping fields do not compile.
	current.Spec.Header = append(current.Spec.Header, axisv1alpha1.HeaderField{Name: "overlap", Offset: 4, Length: 1, Encoding: axisv1alpha1.HeaderFieldEncodingBCD})
	if err := fx.client.Update(fx.ctx, &current); err != nil {
		t.Fatalf("update Protocol: %v", err)
	}
	time.Sleep(500 * time.Millisecond)
	after := fx.watcher.Snapshot()
	t.Logf("before header=%d timeout=%s | after header=%d timeout=%s samePointer=%v",
		before.Header.Size(), before.DetectorTimeout, after.Header.Size(), after.DetectorTimeout, before == after)
	if after.Header.Size() != before.Header.Size() || after.DetectorTimeout != before.DetectorTimeout {
		t.Fatal("a bad edit replaced the last good config")
	}
}

func TestProtocolWatcherIgnoresOtherObjects(t *testing.T) {
	fx := startFixture(t, "sensors")
	if err := fx.client.Create(fx.ctx, sl651Protocol("sensors", 150*time.Millisecond)); err != nil {
		t.Fatalf("create Protocol: %v", err)
	}
	other := sl651Protocol("sensors", 999*time.Millisecond)
	other.Name = "hj212"
	if err := fx.client.Create(fx.ctx, other); err != nil {
		t.Fatalf("create other Protocol: %v", err)
	}
	if err := fx.watcher.Start(fx.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if got := fx.watcher.Snapshot().Protocol.Name; got != "sl651" {
		t.Fatalf("watcher follows %s, want sl651", got)
	}
	// Updating the other Protocol must not replace the snapshot.
	var current axisv1alpha1.Protocol
	if err := fx.client.Get(fx.ctx, client.ObjectKey{Namespace: "sensors", Name: "hj212"}, &current); err != nil {
		t.Fatalf("get other: %v", err)
	}
	current.Spec.Detector.Timeout = &metav1.Duration{Duration: 5 * time.Millisecond}
	if err := fx.client.Update(fx.ctx, &current); err != nil {
		t.Fatalf("update other: %v", err)
	}
	time.Sleep(300 * time.Millisecond)
	if got := fx.watcher.Snapshot().DetectorTimeout; got != 150*time.Millisecond {
		t.Fatalf("snapshot changed to %s after editing another Protocol", got)
	}
}

func TestProtocolWatcherFailsStartWhenProtocolInvalid(t *testing.T) {
	fx := startFixture(t, "sensors")
	broken := sl651Protocol("sensors", 150*time.Millisecond)
	broken.Spec.Header = []axisv1alpha1.HeaderField{{Name: "tooFar", Offset: 100, Length: 4, Encoding: axisv1alpha1.HeaderFieldEncodingBCD}}
	broken.Spec.BufferSize = func() *int32 { value := int32(16); return &value }()
	if err := fx.client.Create(fx.ctx, broken); err != nil {
		t.Fatalf("create Protocol: %v", err)
	}
	if err := fx.watcher.Start(fx.ctx); err == nil {
		t.Fatal("Start succeeded with an uncompilable header, want error")
	}
	if fx.watcher.Synced() {
		t.Fatal("Synced = true after a failed first load")
	}
}
