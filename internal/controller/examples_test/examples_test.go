package examples_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

// TestExamplesPassAPIServerValidation applies every example object through a
// real API server so the generated CRD schemas are exercised, not only the
// Go types.
func TestExamplesPassAPIServerValidation(t *testing.T) {
	if _, found := os.LookupEnv("KUBEBUILDER_ASSETS"); !found {
		t.Skip("KUBEBUILDER_ASSETS is not configured")
	}
	testEnv := &envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "..", "api", "crds")}}
	config, err := testEnv.Start()
	if err != nil {
		t.Fatalf("start envtest: %v", err)
	}
	t.Cleanup(func() { _ = testEnv.Stop() })

	testClient, err := client.New(config, client.Options{})
	if err != nil {
		t.Fatalf("create client: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const namespace = "sensors"
	if err := testClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}); err != nil {
		t.Fatalf("create namespace: %v", err)
	}

	files, err := filepath.Glob(filepath.Join("..", "..", "..", "examples", "protocols", "*", "*.yaml"))
	if err != nil || len(files) == 0 {
		t.Fatalf("find examples: %v (%d files)", err, len(files))
	}
	applied := 0
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatalf("read %s: %v", file, err)
		}
		for index, document := range bytes.Split(data, []byte("\n---\n")) {
			object := &unstructured.Unstructured{Object: map[string]interface{}{}}
			if err := yaml.Unmarshal(document, object); err != nil {
				t.Fatalf("%s[%d]: %v", file, index, err)
			}
			if object.GetKind() == "" {
				continue
			}
			object.SetNamespace(namespace)
			if err := testClient.Create(ctx, object); err != nil {
				t.Errorf("%s[%d]: create %s %s: %v", file, index, object.GetKind(), object.GetName(), err)
				continue
			}
			applied++
		}
	}
	if applied != 5 {
		t.Errorf("applied %d objects, want 5", applied)
	}
}
