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
			Header: []v1alpha1.HeaderField{
				{Name: "startMark", Offset: 0, Length: 2, Encoding: v1alpha1.HeaderFieldEncodingHex},
			},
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
			Image:        "registry.internal.example.com/axis/protocol-core:1.0.0",
		},
	}
}

func validParser() *v1alpha1.Parser {
	return &v1alpha1.Parser{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "axis.keveon.com/v1alpha1",
			Kind:       "Parser",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "nwjc",
			Namespace: "default",
		},
		Spec: v1alpha1.ParserSpec{
			ProtocolRef: "sl651",
			Image:       "registry.internal.example.com/parsers/nwjc:1.0.0",
		},
	}
}

func validReceiver() *v1alpha1.Receiver {
	return &v1alpha1.Receiver{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "axis.keveon.com/v1alpha1",
			Kind:       "Receiver",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "device-ingress",
			Namespace: "default",
		},
		Spec: v1alpha1.ReceiverSpec{
			Port:      9000,
			Transport: v1alpha1.TransportTCP,
		},
	}
}

func validSink() *v1alpha1.Sink {
	return &v1alpha1.Sink{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "axis.keveon.com/v1alpha1",
			Kind:       "Sink",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "nwjc-history",
			Namespace: "default",
		},
		Spec: v1alpha1.SinkSpec{
			Type:           v1alpha1.SinkTypePostgreSQL,
			SourceTopic:    ptrString("axis.default.sl651.nwjc"),
			PublishesTopic: ptrString("axis.default.sl651.nwjc.persisted"),
			PostgreSQL: &v1alpha1.PostgreSQLSinkSpec{
				Database: v1alpha1.ObjectReference{
					APIGroup: "postgresql.cnpg.io",
					Kind:     "Database",
					Name:     "axis-history",
				},
			},
			Delivery: &v1alpha1.DeliverySpec{
				DeadLetterTopic: ptrString("axis.default.nwjc-history.failed"),
			},
		},
	}
}

func TestSchemeRecognizesEveryAxisKind(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme() = %v", err)
	}

	objects := []runtime.Object{validProtocol(), validParser(), validReceiver(), validSink()}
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
	sink := validSink()
	sinkCopy := sink.DeepCopy()
	sinkCopy.Spec.PostgreSQL.Database.Name = "changed"
	if sink.Spec.PostgreSQL.Database.Name == sinkCopy.Spec.PostgreSQL.Database.Name {
		t.Fatal("DeepCopy did not duplicate PostgreSQL database reference")
	}

	protocol := validProtocol()
	protocolCopy := protocol.DeepCopy()
	protocolCopy.Spec.Rules[0].Value = "changed"
	if protocol.Spec.Rules[0].Value == protocolCopy.Spec.Rules[0].Value {
		t.Fatal("DeepCopy did not duplicate rule slice")
	}
	protocolCopy.Spec.Header[0].Name = "changed"
	if protocol.Spec.Header[0].Name == protocolCopy.Spec.Header[0].Name {
		t.Fatal("DeepCopy did not duplicate header slice")
	}

	parser := validParser()
	parserCopy := parser.DeepCopy()
	parserCopy.Spec.OutputTopic = ptrString("changed")
	if parser.Spec.OutputTopic != nil {
		t.Fatal("DeepCopy unexpectedly populated OutputTopic")
	}
	if parserCopy.Spec.OutputTopic == nil || *parserCopy.Spec.OutputTopic != "changed" {
		t.Fatal("DeepCopy did not isolate OutputTopic")
	}
}

func TestListDeepCopyIsIndependent(t *testing.T) {
	protocolList := &v1alpha1.ProtocolList{Items: []v1alpha1.Protocol{*validProtocol()}}
	protocolListCopy := protocolList.DeepCopy()
	protocolListCopy.Items[0].Name = "changed"
	if protocolList.Items[0].Name == protocolListCopy.Items[0].Name {
		t.Fatal("DeepCopy did not duplicate ProtocolList items")
	}

	parserList := &v1alpha1.ParserList{Items: []v1alpha1.Parser{*validParser()}}
	parserListCopy := parserList.DeepCopy()
	parserListCopy.Items[0].Spec.ProtocolRef = "changed"
	if parserList.Items[0].Spec.ProtocolRef == parserListCopy.Items[0].Spec.ProtocolRef {
		t.Fatal("DeepCopy did not duplicate ParserList items")
	}

	receiverList := &v1alpha1.ReceiverList{Items: []v1alpha1.Receiver{*validReceiver()}}
	receiverListCopy := receiverList.DeepCopy()
	receiverListCopy.Items[0].Spec.Port = 1
	if receiverList.Items[0].Spec.Port == receiverListCopy.Items[0].Spec.Port {
		t.Fatal("DeepCopy did not duplicate ReceiverList items")
	}

	sinkList := &v1alpha1.SinkList{Items: []v1alpha1.Sink{*validSink()}}
	sinkListCopy := sinkList.DeepCopy()
	sinkListCopy.Items[0].Spec.Type = v1alpha1.SinkTypeHTTP
	if sinkList.Items[0].Spec.Type == sinkListCopy.Items[0].Spec.Type {
		t.Fatal("DeepCopy did not duplicate SinkList items")
	}
}

func ptrInt32(value int32) *int32 {
	return &value
}

func ptrString(value string) *string {
	return &value
}
