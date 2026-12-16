package controller

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestSinkRuntimeRestartsStoppedConsumer(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pipeline := testPostgreSQLPipeline()
	runtime, system := newSinkRuntimeTest(t, ctx, []client.Object{
		testDatabase(t, pipeline.Namespace, "history"),
		pipeline,
	})
	runtime.ResyncPeriod = 10 * time.Millisecond
	key := types.NamespacedName{Namespace: pipeline.Namespace, Name: pipeline.Name}
	consumer, done := startRuntimeForTest(t, ctx, runtime, system, key)
	startedConsumer := consumer

	close(consumer.trigger)
	waitForPipelineCondition(t, ctx, runtime.Client, key, metav1.ConditionFalse)
	waitForSinkRuntimeRestart(t, ctx, system, startedConsumer)
	waitForPipelineCondition(t, ctx, runtime.Client, key, metav1.ConditionTrue)

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("stop sink runtime: %v", err)
	}
}

func waitForSinkRuntimeRestart(
	t *testing.T,
	ctx context.Context,
	system *lifecycleSystem,
	startedConsumer *lifecycleConsumer,
) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		system.mu.Lock()
		consumer := system.consumers["sensor-ingest-local-history"]
		system.mu.Unlock()
		if consumer != nil && consumer != startedConsumer {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("wait for sink consumer restart: %v", ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	t.Fatal("sink consumer was not restarted")
}
