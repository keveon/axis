package v1alpha1_test

import (
	"testing"
	"time"

	"github.com/keveon/axis/internal/apis/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

func validProtocol() *v1alpha1.Protocol {
	offset := int32(0)
	priority := int32(10)
	return &v1alpha1.Protocol{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "axis.keveon.com/v1alpha1",
			Kind:       "Protocol",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sl651",
			Namespace: "default",
		},
		Spec: v1alpha1.ProtocolSpec{
			Rules: []v1alpha1.ProtocolRule{
				{
					Kind:            v1alpha1.ProtocolMatchMagic,
					Value:           "7e7e",
					Encoding:        v1alpha1.PayloadEncodingText,
					Offset:          &offset,
					CaseInsensitive: new(bool),
					Priority:        &priority,
				},
			},
			BufferSize:   ptrInt32(4096),
			MatchTimeout: &metav1.Duration{Duration: time.Second},
			Parser: v1alpha1.ParserReference{
				Name: "sl651-parser",
				Port: 9501,
			},
		},
	}
}

func validPipeline() *v1alpha1.Pipeline {
	return &v1alpha1.Pipeline{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "axis.keveon.com/v1alpha1",
			Kind:       "Pipeline",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sensor-ingest",
			Namespace: "default",
		},
		Spec: v1alpha1.PipelineSpec{
			Ingress: v1alpha1.GatewayIngressSpec{
				Gateway: v1alpha1.ObjectReference{
					APIGroup: "gateway.networking.k8s.io",
					Kind:     "Gateway",
					Name:     "sensor-gateway",
				},
				Route: v1alpha1.ObjectReference{
					APIGroup: "gateway.networking.k8s.io",
					Kind:     "TCPRoute",
					Name:     "sensor-tcp",
				},
			},
			Parse: &v1alpha1.ParseSpec{
				ProtocolRef: "sl651",
			},
			Sinks: []v1alpha1.SinkSpec{
				{
					Name:           "local-history",
					Type:           v1alpha1.SinkTypePostgreSQL,
					PublishesTopic: ptrString("sensor.persisted"),
					PostgreSQL: &v1alpha1.PostgreSQLSinkSpec{
						Database: v1alpha1.ObjectReference{
							APIGroup: "postgresql.cnpg.io",
							Kind:     "Database",
							Name:     "axis-history",
						},
					},
				},
			},
		},
	}
}

func TestSchemeRoundTrip(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme() = %v", err)
	}

	objects := []runtime.Object{validProtocol(), validPipeline()}
	for _, object := range objects {
		gvk := object.GetObjectKind().GroupVersionKind()
		if !scheme.Recognizes(gvk) {
			t.Fatalf("scheme does not know %s", gvk.Kind)
		}

		copied := object.DeepCopyObject()
		if copied == object {
			t.Fatalf("%s copy returned the same pointer", gvk.Kind)
		}
		if copied.GetObjectKind().GroupVersionKind().Kind == "" {
			t.Fatalf("%s copy lost GroupVersionKind", gvk.Kind)
		}
	}
}

func TestGeneratedDeepCopyIsIndependent(t *testing.T) {
	pipeline := validPipeline()
	pipelineCopy := pipeline.DeepCopy()
	pipelineCopy.Spec.Sinks[0].Name = "changed"
	if pipeline.Spec.Sinks[0].Name == pipelineCopy.Spec.Sinks[0].Name {
		t.Fatal("DeepCopy did not duplicate sink slice")
	}

	protocol := validProtocol()
	protocolCopy := protocol.DeepCopy()
	protocolCopy.Spec.Rules[0].Value = "changed"
	if protocol.Spec.Rules[0].Value == protocolCopy.Spec.Rules[0].Value {
		t.Fatal("DeepCopy did not duplicate rule slice")
	}
}

func TestProtocolListAndPipelineListDeepCopy(t *testing.T) {
	protocolList := &v1alpha1.ProtocolList{Items: []v1alpha1.Protocol{*validProtocol()}}
	protocolListCopy := protocolList.DeepCopy()
	protocolListCopy.Items[0].Name = "changed"
	if protocolList.Items[0].Name == protocolListCopy.Items[0].Name {
		t.Fatal("DeepCopy did not duplicate ProtocolList items")
	}

	pipelineList := &v1alpha1.PipelineList{Items: []v1alpha1.Pipeline{*validPipeline()}}
	pipelineListCopy := pipelineList.DeepCopy()
	pipelineListCopy.Items[0].Name = "changed"
	if pipelineList.Items[0].Name == pipelineListCopy.Items[0].Name {
		t.Fatal("DeepCopy did not duplicate PipelineList items")
	}
}

func ptrInt32(value int32) *int32 {
	return &value
}

func ptrString(value string) *string {
	return &value
}
