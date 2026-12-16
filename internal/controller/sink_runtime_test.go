package controller

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/jackc/pgx/v5"
	axisv1alpha1 "github.com/keveon/axis/internal/apis/v1alpha1"
	"github.com/keveon/axis/internal/event"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

type staticSecretReader struct{}

func (staticSecretReader) GetSecret(context.Context, string, string) (*corev1.Secret, error) {
	return &corev1.Secret{Data: map[string][]byte{
		"password": []byte("unused"),
		"username": []byte("unused"),
	}}, nil
}

type outboxStub struct{}

const testSinkConsumerName = "axis-sensor-ingest-local-history"

func (outboxStub) Insert(context.Context, pgx.Tx, []event.Message) error      { return nil }
func (outboxStub) FetchPending(context.Context, int) ([]event.Message, error) { return nil, nil }
func (outboxStub) MarkPublished(context.Context, []string) error              { return nil }

type lifecycleSystem struct {
	mu        sync.Mutex
	consumers map[string]*lifecycleConsumer
}

func newLifecycleSystem() *lifecycleSystem {
	return &lifecycleSystem{consumers: make(map[string]*lifecycleConsumer)}
}

func (system *lifecycleSystem) PublisherFor(string) (event.Publisher, error) {
	return nil, errors.New("not used")
}

func (system *lifecycleSystem) ConsumerFor(topic string, consumerName string) (event.Consumer, error) {
	consumer := newLifecycleConsumer(consumerName)
	system.consumers[consumerName] = consumer
	return consumer, nil
}

type lifecycleConsumer struct {
	name      string
	trigger   chan struct{}
	close     chan struct{}
	closeOnce sync.Once
}

func newLifecycleConsumer(name string) *lifecycleConsumer {
	return &lifecycleConsumer{name: name, trigger: make(chan struct{}), close: make(chan struct{})}
}

func (consumer *lifecycleConsumer) Next(ctx context.Context) (event.Delivery, error) {
	select {
	case <-consumer.trigger:
		return nil, errors.New("handler failed")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func testDatabase(t *testing.T, namespace string, name string) *unstructured.Unstructured {
	t.Helper()
	database := &unstructured.Unstructured{}
	database.SetGroupVersionKind(schema.GroupVersionKind{Group: "postgresql.cnpg.io", Version: "v1", Kind: "Database"})
	database.SetNamespace(namespace)
	database.SetName(name)
	return database
}

func (consumer *lifecycleConsumer) Close() error {
	consumer.closeOnce.Do(func() {
		if consumer.close != nil {
			close(consumer.close)
		}
	})
	return nil
}

func testPostgreSQLPipeline() *axisv1alpha1.Pipeline {
	databaseRef := axisv1alpha1.ObjectReference{
		APIGroup: "postgresql.cnpg.io",
		Kind:     "Database",
		Name:     "history",
	}
	sourceTopic := "sensor.events"
	publishesTopic := "sensor.persisted"
	table := "measurements"
	return &axisv1alpha1.Pipeline{
		ObjectMeta: metav1.ObjectMeta{Name: "sensor-ingest", Namespace: "axis", Generation: 1},
		Spec: axisv1alpha1.PipelineSpec{Sinks: []axisv1alpha1.SinkSpec{{
			Name:           "local-history",
			Type:           axisv1alpha1.SinkTypePostgreSQL,
			SourceTopic:    &sourceTopic,
			PublishesTopic: &publishesTopic,
			PostgreSQL: &axisv1alpha1.PostgreSQLSinkSpec{
				Database: databaseRef,
				Table:    &table,
			},
		}}},
	}
}

func newSinkRuntimeTest(t *testing.T, ctx context.Context, objects []client.Object) (*SinkRuntime, *lifecycleSystem) {
	t.Helper()
	scheme := testScheme(t)
	testClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).
		WithStatusSubresource(&axisv1alpha1.Pipeline{}).Build()
	system := newLifecycleSystem()
	runtime := &SinkRuntime{
		Client:       testClient,
		EventSystem:  system,
		Outbox:       outboxStub{},
		SecretReader: staticSecretReader{},
		Recorder:     record.NewFakeRecorder(100),
		ResyncPeriod: time.Hour,
	}
	return runtime, system
}

func newSinkRuntimeFailureTest(t *testing.T, ctx context.Context, objects []client.Object) (*SinkRuntime, *lifecycleSystem) {
	t.Helper()
	scheme := testScheme(t)
	listCount := 0
	testClient := interceptor.NewClient(fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).
		WithStatusSubresource(&axisv1alpha1.Pipeline{}).Build(), interceptor.Funcs{
		List: func(_ context.Context, intercepted client.WithWatch, list client.ObjectList, _ ...client.ListOption) error {
			listCount++
			if listCount == 1 {
				return errors.New("list unavailable")
			}
			var pipelines axisv1alpha1.PipelineList
			if err := intercepted.List(ctx, &pipelines); err != nil {
				return err
			}
			if typedList, ok := list.(*axisv1alpha1.PipelineList); ok {
				*typedList = pipelines
				return nil
			}
			return errors.New("sink runtime sync test expects PipelineList")
		},
	})
	system := newLifecycleSystem()
	runtime := &SinkRuntime{
		Client:       testClient,
		EventSystem:  system,
		Outbox:       outboxStub{},
		SecretReader: staticSecretReader{},
		Recorder:     record.NewFakeRecorder(100),
		ResyncPeriod: time.Millisecond,
	}
	return runtime, system
}

func waitForPipelineCondition(t *testing.T, ctx context.Context, testClient client.Client, key types.NamespacedName, status metav1.ConditionStatus) {
	t.Helper()
	var pipeline axisv1alpha1.Pipeline
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if err := testClient.Get(ctx, key, &pipeline); err == nil {
			condition := findCondition(pipeline.Status.Conditions, PipelineSinksRunningCondition)
			if condition != nil && condition.Status == status {
				return
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("wait for SinksRunning=%s: %v", status, ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	t.Fatalf("SinksRunning did not become %s", status)
}

func waitForPipelineConditionEvent(t *testing.T, recorder *record.FakeRecorder, expected string) {
	t.Helper()
	for {
		select {
		case event := <-recorder.Events:
			if event == expected || event == expected+"\n" {
				return
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("expected event %q", expected)
		}
	}
}

func startRuntimeForTest(t *testing.T, ctx context.Context, runtime *SinkRuntime, system *lifecycleSystem, key types.NamespacedName) (*lifecycleConsumer, chan error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- runtime.Start(ctx) }()

	deadline := time.Now().Add(2 * time.Second)
	var consumer *lifecycleConsumer
	for consumer == nil && time.Now().Before(deadline) {
		system.mu.Lock()
		consumer = system.consumers[testSinkConsumerName]
		system.mu.Unlock()
		select {
		case <-ctx.Done():
			t.Fatalf("wait for consumer: %v", ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	if consumer == nil {
		t.Fatal("sink consumer was not started")
	}
	waitForPipelineCondition(t, ctx, runtime.Client, key, metav1.ConditionTrue)
	return consumer, done
}

func TestSinkRuntimeRetriesSyncFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pipeline := testPostgreSQLPipeline()
	runtime, system := newSinkRuntimeFailureTest(t, ctx, []client.Object{
		testDatabase(t, pipeline.Namespace, "history"),
		pipeline,
	})
	key := types.NamespacedName{Namespace: pipeline.Namespace, Name: pipeline.Name}

	done := make(chan error, 1)
	go func() { done <- runtime.Start(ctx) }()
	startRuntimeDeadline := time.Now().Add(2 * time.Second)
	for len(system.consumers) == 0 && time.Now().Before(startRuntimeDeadline) {
		select {
		case err := <-done:
			t.Fatalf("sink runtime exited: %v", err)
		case <-ctx.Done():
			t.Fatalf("wait for sync retry: %v", ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	if len(system.consumers) == 0 {
		recorder := runtime.Recorder.(*record.FakeRecorder)
		for {
			select {
			case event := <-recorder.Events:
				if event == "Warning SinkRuntimeFailed start sink local-history: get Database axis/history not found" {
					goto consumerChecked
				}
			case <-time.After(2 * time.Second):
				t.Fatal("expected sink start failure event")
			}
		}
	consumerChecked:
		t.Fatal("sink runtime did not retry sync")
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("stop sink runtime: %v", err)
	}
	waitForPipelineCondition(t, ctx, runtime.Client, key, metav1.ConditionTrue)
}

func TestSinkRuntimeRecordsDeliveryMetrics(t *testing.T) {
	registry := prometheus.NewRegistry()
	metricsSet := event.NewMetrics(registry)
	system := event.NewMemorySystem()
	pipelineName := "sensor-ingest"
	sourceTopic := "sensor.events"
	options := event.Options{
		Mode:            event.DeliveryModeAtMostOnce,
		MaxAttempts:     1,
		DeadLetterTopic: "sensor.dead",
		Metrics:         metricsSet,
	}
	consumer, err := system.ConsumerFor(sourceTopic, "metric-test")
	if err != nil {
		t.Fatalf("create consumer: %v", err)
	}
	publisher, err := system.PublisherFor(sourceTopic)
	if err != nil {
		t.Fatalf("create publisher: %v", err)
	}
	deadLetterPublisher, err := system.PublisherFor("sensor.dead")
	if err != nil {
		t.Fatalf("create dead letter publisher: %v", err)
	}
	options.Publisher = deadLetterPublisher
	if err := publisher.Publish(context.Background(), event.Message{
		ID:       "message-1",
		Pipeline: pipelineName,
		Topic:    sourceTopic,
		Payload:  []byte(`{}`),
	}); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if err := event.ConsumeOne(context.Background(), consumer, event.HandlerFunc(func(context.Context, event.Message) error {
		return errors.New("write failed")
	}), options); err != nil {
		t.Fatalf("consume: %v", err)
	}
	if value := testutil.ToFloat64(metricsSet.HandlerFailures.WithLabelValues(pipelineName, sourceTopic)); value != 1 {
		t.Fatalf("handler failures = %g, want 1", value)
	}
	if value := testutil.ToFloat64(metricsSet.DeadLetters.WithLabelValues(pipelineName, sourceTopic, "sensor.dead")); value != 1 {
		t.Fatalf("dead letters = %g, want 1", value)
	}
}

func TestSinkRuntimeStartsAndStopsPipeline(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pipeline := testPostgreSQLPipeline()
	runtime, system := newSinkRuntimeTest(t, ctx, []client.Object{
		testDatabase(t, pipeline.Namespace, "history"),
		pipeline,
	})
	key := types.NamespacedName{Namespace: pipeline.Namespace, Name: pipeline.Name}
	consumer, done := startRuntimeForTest(t, ctx, runtime, system, key)

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("stop sink runtime: %v", err)
	}
	select {
	case <-consumer.close:
	case <-time.After(time.Second):
		t.Fatal("sink consumer was not stopped")
	}
}

func TestSinkRuntimeMarksStoppedConsumerFailed(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pipeline := testPostgreSQLPipeline()
	runtime, system := newSinkRuntimeTest(t, ctx, []client.Object{
		testDatabase(t, pipeline.Namespace, "history"),
		pipeline,
	})
	key := types.NamespacedName{Namespace: pipeline.Namespace, Name: pipeline.Name}
	consumer, done := startRuntimeForTest(t, ctx, runtime, system, key)

	close(consumer.trigger)
	waitForPipelineCondition(t, ctx, runtime.Client, key, metav1.ConditionFalse)
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("stop sink runtime: %v", err)
	}
}

func TestSinkRuntimeReconcilesPipelineLifecycle(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runtime, system := newSinkRuntimeTest(t, ctx, []client.Object{
		testDatabase(t, "axis", "history"),
	})
	runtime.ResyncPeriod = time.Millisecond

	done := make(chan error, 1)
	go func() { done <- runtime.Start(ctx) }()
	pipeline := testPostgreSQLPipeline()
	key := types.NamespacedName{Namespace: pipeline.Namespace, Name: pipeline.Name}
	if err := runtime.Client.Create(ctx, pipeline); err != nil {
		t.Fatalf("create Pipeline: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	var consumer *lifecycleConsumer
	for consumer == nil && time.Now().Before(deadline) {
		system.mu.Lock()
		consumer = system.consumers[testSinkConsumerName]
		system.mu.Unlock()
		select {
		case err := <-done:
			t.Fatalf("sink runtime exited: %v", err)
		case <-time.After(time.Millisecond):
		}
	}
	if consumer == nil {
		t.Fatal("new Pipeline consumer was not started")
	}
	waitForPipelineCondition(t, ctx, runtime.Client, key, metav1.ConditionTrue)

	if err := runtime.Client.Delete(ctx, pipeline); err != nil {
		t.Fatalf("delete Pipeline: %v", err)
	}
	select {
	case <-consumer.close:
	case <-time.After(time.Second):
		t.Fatal("deleted Pipeline consumer was not stopped")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("stop sink runtime: %v", err)
	}
}
