package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	axisv1alpha1 "github.com/keveon/axis/internal/apis/v1alpha1"
	"github.com/keveon/axis/internal/event"
	"github.com/keveon/axis/internal/sink"
)

const PipelineSinksRunningCondition = "SinksRunning"

const (
	PipelineSinkRuntimeFailedReason   = "SinkRuntimeFailed"
	PipelineSinkRuntimeResolvedReason = "SinksRunning"
)

type runningSink struct {
	stopped chan struct{}
}

type pipelineSinks struct {
	cancel context.CancelFunc
	sinks  []runningSink
	hash   string
}

// SinkRuntime maintains PostgreSQL consumers and reports their health in
// Pipeline status.
type SinkRuntime struct {
	Client       client.Client
	EventSystem  event.System
	Outbox       event.OutboxStore
	SecretReader sink.SecretReader
	Recorder     record.EventRecorder
	Metrics      *event.Metrics
	ResyncPeriod time.Duration

	mu        sync.Mutex
	started   bool
	pipelines map[types.NamespacedName]*pipelineSinks
}

// NeedLeaderElection ensures only the active manager runs data-plane writers.
func (runtime *SinkRuntime) NeedLeaderElection() bool { return true }

// Start synchronizes PostgreSQL sink consumers until the manager stops. New,
// changed and deleted Pipelines are handled by the periodic sync. Startup
// failures do not prevent control-plane reconciliation.
func (runtime *SinkRuntime) Start(ctx context.Context) error {
	if runtime.Outbox == nil {
		return fmt.Errorf("outbox store is required")
	}
	if runtime.EventSystem == nil {
		return fmt.Errorf("event system is required")
	}
	if runtime.Recorder == nil {
		return fmt.Errorf("event recorder is required")
	}
	runtime.mu.Lock()
	runtime.pipelines = make(map[types.NamespacedName]*pipelineSinks)
	runtime.started = true
	runtime.mu.Unlock()
	defer runtime.stopAll()

	resyncPeriod := runtime.ResyncPeriod
	if resyncPeriod <= 0 {
		resyncPeriod = 2 * time.Second
	}
	ticker := time.NewTicker(resyncPeriod)
	defer ticker.Stop()
	for {
		if err := runtime.sync(ctx); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			log.FromContext(ctx).Error(err, "sink runtime sync failed; retrying")
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (runtime *SinkRuntime) sync(ctx context.Context) error {
	var pipelines axisv1alpha1.PipelineList
	if err := runtime.Client.List(ctx, &pipelines); err != nil {
		return fmt.Errorf("list Pipelines for sink runtime: %w", err)
	}

	desired := make(map[types.NamespacedName]struct{}, len(pipelines.Items))
	for index := range pipelines.Items {
		pipeline := &pipelines.Items[index]
		key := client.ObjectKeyFromObject(pipeline)
		desired[key] = struct{}{}
		if err := runtime.startPipeline(ctx, key, pipeline); err != nil {
			return err
		}
	}

	runtime.mu.Lock()
	stopped := make([]*pipelineSinks, 0)
	for key, sinks := range runtime.pipelines {
		if _, found := desired[key]; !found {
			stopped = append(stopped, sinks)
			delete(runtime.pipelines, key)
		}
	}
	runtime.mu.Unlock()
	for _, sinks := range stopped {
		runtime.stopPipeline(sinks)
	}
	return nil
}

func (runtime *SinkRuntime) startPipeline(ctx context.Context, key types.NamespacedName, pipeline *axisv1alpha1.Pipeline) error {
	desiredHash := pipelineSinksHash(pipeline)
	runtime.mu.Lock()
	existing := runtime.pipelines[key]
	existingHash := ""
	if existing != nil {
		existingHash = existing.hash
	}
	if existing != nil && existingHash == desiredHash {
		runtime.mu.Unlock()
		return nil
	}
	if existing != nil {
		delete(runtime.pipelines, key)
	}
	runtime.mu.Unlock()
	if existing != nil {
		runtime.stopPipeline(existing)
	}

	sinks := &pipelineSinks{hash: desiredHash}
	startCtx, cancel := context.WithCancel(ctx)
	sinks.cancel = cancel
	for index := range pipeline.Spec.Sinks {
		sinkSpec := pipeline.Spec.Sinks[index]
		if sinkSpec.Type != axisv1alpha1.SinkTypePostgreSQL {
			continue
		}
		if err := runtime.startSink(startCtx, pipeline, &sinkSpec, sinks); err != nil {
			runtime.stopPipeline(sinks)
			runtime.setPipelineSinksRunning(ctx, pipeline, false,
				fmt.Sprintf("sink %s failed to start: %s", sinkSpec.Name, err.Error()))
			runtime.Recorder.Eventf(pipeline, corev1.EventTypeWarning, PipelineSinkRuntimeFailedReason,
				"start sink %s: %s", sinkSpec.Name, err.Error())
			return nil
		}
	}

	runtime.mu.Lock()
	current := runtime.pipelines[key]
	if current != nil {
		runtime.mu.Unlock()
		runtime.stopPipeline(sinks)
		return nil
	}
	runtime.pipelines[key] = sinks
	runtime.mu.Unlock()
	runtime.setPipelineSinksRunning(ctx, pipeline, true, "all PostgreSQL sink consumers are running")
	return nil
}

func pipelineSinksHash(pipeline *axisv1alpha1.Pipeline) string {
	encoded, err := json.Marshal(pipeline.Spec)
	if err != nil {
		return fmt.Sprintf("%d:%s", pipeline.Generation, pipeline.ResourceVersion)
	}
	return string(encoded)
}

func (runtime *SinkRuntime) startSink(
	ctx context.Context,
	pipeline *axisv1alpha1.Pipeline,
	sinkSpec *axisv1alpha1.SinkSpec,
	sinks *pipelineSinks,
) error {
	if sinkSpec.SourceTopic == nil || *sinkSpec.SourceTopic == "" {
		return fmt.Errorf("source topic is required")
	}
	if sinkSpec.PublishesTopic == nil || *sinkSpec.PublishesTopic == "" {
		return fmt.Errorf("publishes topic is required")
	}
	databaseName := sinkSpec.PostgreSQL.Database.Name
	namespace := referenceNamespace(pipeline.Namespace, sinkSpec.PostgreSQL.Database.Namespace)
	_, err := runtime.getDatabase(ctx, namespace, databaseName)
	if err != nil {
		return err
	}
	secretName := ""
	if sinkSpec.PostgreSQL.SecretRef != nil {
		secretName = sinkSpec.PostgreSQL.SecretRef.Name
		namespace = referenceNamespace(pipeline.Namespace, sinkSpec.PostgreSQL.SecretRef.Namespace)
	}
	pool, err := sink.PostgreSQLConnection(ctx, runtime.SecretReader, namespace, databaseName, secretName)
	if err != nil {
		return err
	}
	postgresSink, err := sink.NewPostgreSQLSink(sink.PostgreSQLSinkConfig{
		Pool:           pool,
		Outbox:         runtime.Outbox,
		Schema:         pointerValue(sinkSpec.PostgreSQL.Schema),
		Table:          pointerValue(sinkSpec.PostgreSQL.Table),
		Statement:      pointerValue(sinkSpec.PostgreSQL.Statement),
		PublishesTopic: *sinkSpec.PublishesTopic,
	})
	if err != nil {
		pool.Close()
		return err
	}
	consumer, err := runtime.EventSystem.ConsumerFor(*sinkSpec.SourceTopic, consumerName(pipeline, sinkSpec.Name))
	if err != nil {
		pool.Close()
		return err
	}
	delivery := sinkSpec.Delivery
	if delivery == nil {
		delivery = &axisv1alpha1.DeliverySpec{Mode: axisv1alpha1.DeliveryModeAtLeastOnce}
	}
	options := event.Options{Mode: string(delivery.Mode)}
	if retry := delivery.Retry; retry != nil {
		options.MaxAttempts = retryAttempts(retry)
		options.InitialBackoff = retryDuration(retry.InitialBackoff)
		options.MaxBackoff = retryDuration(retry.MaxBackoff)
	}
	options.Timeout = pointerDuration(delivery.Timeout)
	options.DeadLetterTopic = pointerValue(delivery.DeadLetterTopic)
	options.Metrics = runtime.Metrics
	if deadLetterTopic := options.DeadLetterTopic; deadLetterTopic != "" {
		publisher, err := runtime.EventSystem.PublisherFor(deadLetterTopic)
		if err != nil {
			consumer.Close()
			pool.Close()
			return fmt.Errorf("create dead letter publisher for sink %s: %w", sinkSpec.Name, err)
		}
		options.Publisher = publisher
	}

	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		err := event.Run(ctx, consumer, postgresSink, options)
		consumer.Close()
		pool.Close()
		if ctx.Err() == nil {
			pipelineKey := client.ObjectKeyFromObject(pipeline)
			runtime.mu.Lock()
			if current := runtime.pipelines[pipelineKey]; current != nil && current == sinks {
				delete(runtime.pipelines, pipelineKey)
			}
			runtime.mu.Unlock()
			runtime.setPipelineSinksRunning(ctx, pipeline, false,
				fmt.Sprintf("sink consumer %s stopped: %s", sinkSpec.Name, err.Error()))
			runtime.Recorder.Eventf(pipeline, corev1.EventTypeWarning, PipelineSinkRuntimeFailedReason,
				"sink consumer %s stopped: %s", sinkSpec.Name, err.Error())
		}
	}()
	sinks.sinks = append(sinks.sinks, runningSink{stopped: stopped})
	return nil
}

func (runtime *SinkRuntime) stopPipeline(sinks *pipelineSinks) {
	if sinks == nil {
		return
	}
	if sinks.cancel != nil {
		sinks.cancel()
	}
	for _, running := range sinks.sinks {
		<-running.stopped
	}
}

func (runtime *SinkRuntime) stopAll() {
	runtime.mu.Lock()
	pipelines := runtime.pipelines
	runtime.pipelines = make(map[types.NamespacedName]*pipelineSinks)
	runtime.mu.Unlock()
	for _, sinks := range pipelines {
		runtime.stopPipeline(sinks)
	}
}

func (runtime *SinkRuntime) setPipelineSinksRunning(ctx context.Context, pipeline *axisv1alpha1.Pipeline, healthy bool, message string) {
	logger := log.FromContext(ctx)
	var current axisv1alpha1.Pipeline
	if err := runtime.Client.Get(ctx, client.ObjectKeyFromObject(pipeline), &current); err != nil {
		if !apierrors.IsNotFound(err) {
			logger.Error(err, "get Pipeline for SinksRunning status")
		}
		return
	}
	status := current.Status
	builder := newConditionBuilder(current.Generation, status.Conditions)
	existing := findCondition(status.Conditions, PipelineSinksRunningCondition)
	conditionStatus := metav1.ConditionTrue
	reason := PipelineSinkRuntimeResolvedReason
	if !healthy {
		conditionStatus = metav1.ConditionFalse
		reason = PipelineSinkRuntimeFailedReason
	}
	builder.set(PipelineSinksRunningCondition, conditionStatus, reason, "%s", message)
	status.Conditions = builder.conditions
	if existing != nil && existing.Status == conditionStatus &&
		existing.Reason == reason && existing.Message == message &&
		existing.ObservedGeneration == current.Generation {
		return
	}
	desired := current.DeepCopy()
	desired.Status = status
	if err := runtime.Client.Status().Patch(ctx, desired, client.MergeFrom(&current)); err != nil {
		logger.Error(err, "patch Pipeline SinksRunning status")
		runtime.Recorder.Eventf(pipeline, corev1.EventTypeWarning, PipelineSinkRuntimeFailedReason,
			"patch Pipeline status: %s", err.Error())
	}
}

func (runtime *SinkRuntime) getDatabase(ctx context.Context, namespace string, name string) (*unstructured.Unstructured, error) {
	database := &unstructured.Unstructured{}
	database.SetGroupVersionKind(schema.GroupVersionKind{Group: "postgresql.cnpg.io", Version: "v1", Kind: "Database"})
	if err := runtime.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, database); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("Database %s/%s not found", namespace, name)
		}
		return nil, fmt.Errorf("get Database %s/%s: %w", namespace, name, err)
	}
	return database, nil
}

func pointerValue[T any](value *T) T {
	if value == nil {
		var zero T
		return zero
	}
	return *value
}

// consumerName derives a durable consumer name that is unique across
// namespaces, because JetStream durable consumers are stream-scoped.
func consumerName(pipeline *axisv1alpha1.Pipeline, sinkName string) string {
	return fmt.Sprintf("%s-%s-%s", pipeline.Namespace, pipeline.Name, sinkName)
}

func retryAttempts(policy *axisv1alpha1.RetryPolicy) int {
	if policy == nil || policy.MaxAttempts == nil {
		return 0
	}
	return int(*policy.MaxAttempts)
}

func retryDuration(duration *metav1.Duration) time.Duration {
	if duration == nil {
		return 0
	}
	return duration.Duration
}

func pointerDuration(duration *metav1.Duration) time.Duration {
	return retryDuration(duration)
}
