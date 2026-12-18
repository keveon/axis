package controller

import (
	"context"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"

	axisv1alpha1 "github.com/keveon/axis/internal/apis/v1alpha1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// RBAC for the Kubernetes objects the Operator generates and observes.
//
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=serviceaccounts,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch
// +kubebuilder:rbac:groups="rbac.authorization.k8s.io",resources=roles;rolebindings,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

// Label keys shared by every object the Operator generates.
const (
	ComponentLabel = "app.kubernetes.io/component"
	NameLabel      = "app.kubernetes.io/name"
	InstanceLabel  = "app.kubernetes.io/instance"
	ManagedByLabel = "app.kubernetes.io/managed-by"
	ProtocolLabel  = "axis.keveon.com/protocol"
	ParserLabel    = "axis.keveon.com/parser"

	// AxisManagedBy is the value of ManagedByLabel.
	AxisManagedBy = "axis-operator"
)

// Ports and port names of the generated workloads.
const (
	ProtocolCorePort = 9000
	ParserCodecPort  = 9000
	DispatcherPort   = 9100

	CorePortName     = "core"
	CodecPortName    = "codec"
	ReceiverPortName = "receiver"
)

// Environment variables injected by the Operator.
const (
	EnvNATSURL        = "AXIS_NATS_URL"
	EnvNATSUser       = "AXIS_NATS_USER"
	EnvNATSPassword   = "AXIS_NATS_PASSWORD"
	EnvProtocolName   = "AXIS_PROTOCOL_NAME"
	EnvParserName     = "AXIS_PARSER_NAME"
	EnvParserPriority = "AXIS_PARSER_PRIORITY"
	EnvOutputSubject  = "AXIS_OUTPUT_SUBJECT"
	EnvCoreAddress    = "AXIS_CORE_ADDRESS"
	EnvInputFraming   = "AXIS_INPUT_FRAMING"
	EnvPort           = "AXIS_PORT"

	EnvReceiverName      = "AXIS_RECEIVER_NAME"
	EnvNamespace         = "AXIS_NAMESPACE"
	EnvReceiverTransport = "AXIS_TRANSPORT"
	EnvReceiverPort      = "AXIS_LISTEN_PORT"
	EnvUpstreamMode      = "AXIS_UPSTREAM_MODE"
	EnvUpstreamHost      = "AXIS_UPSTREAM_HOST"
	EnvUpstreamPort      = "AXIS_UPSTREAM_PORT"

	FramingStream       = "stream"
	FramingLengthPrefix = "lengthPrefix"

	UpstreamDispatcher = "dispatcher"
	UpstreamProtocol   = "protocol"
)

// Images holds the images of the Axis-provided workloads.
type Images struct {
	Receiver   string
	Dispatcher string
	Sink       string
}

// NATSCredentials locates the Secret holding NATS connection settings. The
// Operator checks that the Secret exists with the expected keys; it never
// reads the values.
type NATSCredentials struct {
	Namespace   string
	Name        string
	URLKey      string
	UserKey     string
	PasswordKey string
}

// DefaultNATSCredentials returns the default Secret location and keys.
func DefaultNATSCredentials() NATSCredentials {
	return NATSCredentials{
		Namespace:   "axis-system",
		Name:        "axis-nats",
		URLKey:      "url",
		UserKey:     "user",
		PasswordKey: "password",
	}
}

// Options configures the controllers.
type Options struct {
	Images Images
	NATS   NATSCredentials
	// DispatcherName and DispatcherNamespace locate the Dispatcher Service that
	// Receivers without a protocolRef forward to.
	DispatcherName      string
	DispatcherNamespace string
}

// DefaultOptions returns the defaults used when no flag overrides them.
func DefaultOptions() Options {
	return Options{
		Images: Images{
			Receiver:   "registry.internal.example.com/axis/receiver:alpha",
			Dispatcher: "registry.internal.example.com/axis/dispatcher:alpha",
			Sink:       "registry.internal.example.com/axis/sink:alpha",
		},
		NATS:                DefaultNATSCredentials(),
		DispatcherName:      "axis-dispatcher",
		DispatcherNamespace: "axis-system",
	}
}

// Names of the generated objects.
func protocolCoreDeploymentName(protocol string) string {
	return protocol + "-core"
}

func parserDeploymentName(protocol string, parser string) string {
	return protocol + "-" + parser
}

func receiverDeploymentName(receiver string) string {
	return receiver + "-receiver"
}

func defaultOutputTopic(namespace string, protocol string, parser string) string {
	return fmt.Sprintf("axis.%s.%s.%s", namespace, protocol, parser)
}

func framingForTransport(transport axisv1alpha1.Transport) string {
	if transport == axisv1alpha1.TransportUDP {
		return FramingLengthPrefix
	}
	return FramingStream
}

func parserPort(parser *axisv1alpha1.Parser) int32 {
	if parser.Spec.Port == nil {
		return ParserCodecPort
	}
	return *parser.Spec.Port
}

func parserPriority(parser *axisv1alpha1.Parser) int32 {
	if parser.Spec.Priority == nil {
		return 100
	}
	return *parser.Spec.Priority
}

func parserReplicas(parser *axisv1alpha1.Parser) int32 {
	if parser.Spec.Replicas == nil {
		return 1
	}
	return *parser.Spec.Replicas
}

func outputTopic(parser *axisv1alpha1.Parser) string {
	if parser.Spec.OutputTopic == nil {
		return defaultOutputTopic(parser.Namespace, parser.Spec.ProtocolRef, parser.Name)
	}
	return *parser.Spec.OutputTopic
}

func coreHost(protocol *axisv1alpha1.Protocol) string {
	return fmt.Sprintf("%s.%s.svc", protocol.Name, protocol.Namespace)
}

func coreAddress(protocol *axisv1alpha1.Protocol) string {
	return fmt.Sprintf("%s:%d", coreHost(protocol), ProtocolCorePort)
}

func protocolTransport(protocol *axisv1alpha1.Protocol) axisv1alpha1.Transport {
	if protocol.Spec.Transport == "" {
		return axisv1alpha1.TransportTCP
	}
	return axisv1alpha1.Transport(protocol.Spec.Transport)
}

func protocolReplicas(protocol *axisv1alpha1.Protocol) int32 {
	if protocol.Spec.Replicas == nil {
		return 1
	}
	return *protocol.Spec.Replicas
}

func receiverTransport(receiver *axisv1alpha1.Receiver) axisv1alpha1.Transport {
	if receiver.Spec.Transport == "" {
		return axisv1alpha1.TransportTCP
	}
	return receiver.Spec.Transport
}

// Labels and selectors.
func workloadLabels(component string, instance string) map[string]string {
	return map[string]string{
		NameLabel:      "axis",
		ComponentLabel: component,
		InstanceLabel:  instance,
		ManagedByLabel: AxisManagedBy,
	}
}

func protocolCoreLabels(protocol *axisv1alpha1.Protocol) map[string]string {
	return workloadLabels("protocol-core", protocol.Name)
}

func protocolCoreSelector(protocol *axisv1alpha1.Protocol) map[string]string {
	return protocolCoreLabels(protocol)
}

func parserLabels(parser *axisv1alpha1.Parser) map[string]string {
	labels := workloadLabels("parser", parserDeploymentName(parser.Spec.ProtocolRef, parser.Name))
	labels[ProtocolLabel] = parser.Spec.ProtocolRef
	labels[ParserLabel] = parser.Name
	return labels
}

func parserSelector(parser *axisv1alpha1.Parser) map[string]string {
	return map[string]string{
		NameLabel:      "axis",
		ComponentLabel: "parser",
		InstanceLabel:  parserDeploymentName(parser.Spec.ProtocolRef, parser.Name),
		ManagedByLabel: AxisManagedBy,
	}
}

func receiverLabels(receiver *axisv1alpha1.Receiver) map[string]string {
	return workloadLabels("receiver", receiver.Name)
}

func receiverSelector(receiver *axisv1alpha1.Receiver) map[string]string {
	return receiverLabels(receiver)
}

func sinkLabels(sink *axisv1alpha1.Sink) map[string]string {
	return workloadLabels("sink", sink.Name)
}

func sinkSelector(sink *axisv1alpha1.Sink) map[string]string {
	return sinkLabels(sink)
}

// setControllerOwner makes owner the controller of object. The scheme is
// needed to resolve the owner's GroupVersionKind.
func setControllerOwner(owner metav1.Object, object metav1.Object, scheme *runtime.Scheme) error {
	return controllerutil.SetControllerReference(owner, object, scheme)
}

// natsSecretEnv returns the environment variables that point a Parser at the
// shared NATS Secret. The Operator never reads the Secret's data.
func natsSecretEnv(options Options) []corev1.EnvVar {
	secret := func(key string) *corev1.EnvVarSource {
		return &corev1.EnvVarSource{
			SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: options.NATS.Name},
				Key:                  key,
			},
		}
	}
	return []corev1.EnvVar{
		{Name: EnvNATSURL, ValueFrom: secret(options.NATS.URLKey)},
		{Name: EnvNATSUser, ValueFrom: secret(options.NATS.UserKey)},
		{Name: EnvNATSPassword, ValueFrom: secret(options.NATS.PasswordKey)},
	}
}

// apply creates object or, when it already exists, patches it to the desired
// state. Spec changes roll the workload; status is never touched.
func apply(ctx context.Context, writer client.Client, object client.Object) error {
	existing, ok := object.DeepCopyObject().(client.Object)
	if !ok {
		return fmt.Errorf("%T does not implement client.Object", object)
	}
	err := writer.Get(ctx, client.ObjectKeyFromObject(object), existing)
	switch {
	case apierrors.IsNotFound(err):
		if err := writer.Create(ctx, object); err != nil {
			return fmt.Errorf("create %s %s: %w", object.GetObjectKind().GroupVersionKind().Kind, object.GetName(), err)
		}
		return nil
	case err != nil:
		return fmt.Errorf("get %s %s: %w", object.GetObjectKind().GroupVersionKind().Kind, object.GetName(), err)
	}
	if err := writer.Patch(ctx, object, client.MergeFrom(existing)); err != nil {
		return fmt.Errorf("patch %s %s: %w", object.GetObjectKind().GroupVersionKind().Kind, object.GetName(), err)
	}
	return nil
}

// protocolCoreService returns the Service in front of the core process.
func protocolCoreService(protocol *axisv1alpha1.Protocol) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      protocol.Name,
			Namespace: protocol.Namespace,
			Labels:    protocolCoreLabels(protocol),
		},
		Spec: corev1.ServiceSpec{
			Selector: protocolCoreSelector(protocol),
			Ports: []corev1.ServicePort{{
				Name:       CorePortName,
				Port:       ProtocolCorePort,
				TargetPort: intstr.FromString(CorePortName),
				Protocol:   corev1.ProtocolTCP,
			}},
		},
	}
}

// protocolCoreDeployment returns the core process Deployment: one replica,
// Recreate strategy, the Protocol's image and a fixed set of environment
// variables.
func protocolCoreDeployment(protocol *axisv1alpha1.Protocol, options Options) *appsv1.Deployment {
	replicas := protocolReplicas(protocol)
	env := make([]corev1.EnvVar, 0, len(protocol.Spec.Env)+2)
	env = append(env, protocol.Spec.Env...)
	env = append(env,
		corev1.EnvVar{Name: EnvProtocolName, Value: protocol.Name},
		corev1.EnvVar{Name: EnvNamespace, Value: protocol.Namespace},
	)
	env = append(env, natsSecretEnv(options)...)

	var terminationGracePeriod int64 = 30
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      protocolCoreDeploymentName(protocol.Name),
			Namespace: protocol.Namespace,
			Labels:    protocolCoreLabels(protocol),
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Strategy: appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType},
			Selector: &metav1.LabelSelector{MatchLabels: protocolCoreSelector(protocol)},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: protocolCoreLabels(protocol)},
				Spec: corev1.PodSpec{
					TerminationGracePeriodSeconds: &terminationGracePeriod,
					Containers: []corev1.Container{{
						Name:            "core",
						Image:           protocol.Spec.Image,
						ImagePullPolicy: corev1.PullIfNotPresent,
						Ports: []corev1.ContainerPort{{
							Name:          CorePortName,
							ContainerPort: ProtocolCorePort,
							Protocol:      corev1.ProtocolTCP,
						}},
						Env:       env,
						Resources: protocol.Spec.Resources,
					}},
				},
			},
		},
	}
}

// parserService returns the Service in front of the Parser. The core process
// does not use it to reach Codecs; it dials Pod IPs reported at registration.
// The Service exists so the port is uniform and for debugging.
func parserService(parser *axisv1alpha1.Parser) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      parserDeploymentName(parser.Spec.ProtocolRef, parser.Name),
			Namespace: parser.Namespace,
			Labels:    parserLabels(parser),
		},
		Spec: corev1.ServiceSpec{
			Selector: parserSelector(parser),
			Ports: []corev1.ServicePort{{
				Name:       CodecPortName,
				Port:       parserPort(parser),
				TargetPort: intstr.FromString(CodecPortName),
				Protocol:   corev1.ProtocolTCP,
			}},
		},
	}
}

// parserDeployment returns the Parser Deployment with the environment the
// Parser contract requires.
func parserDeployment(
	parser *axisv1alpha1.Parser,
	protocol *axisv1alpha1.Protocol,
	options Options,
) *appsv1.Deployment {
	port := parserPort(parser)
	replicas := parserReplicas(parser)
	env := make([]corev1.EnvVar, 0, len(parser.Spec.Env)+12)
	env = append(env, parser.Spec.Env...)
	env = append(env,
		corev1.EnvVar{Name: EnvPort, Value: fmt.Sprintf("%d", port)},
		corev1.EnvVar{Name: EnvInputFraming, Value: framingForTransport(protocolTransport(protocol))},
		corev1.EnvVar{Name: EnvProtocolName, Value: protocol.Name},
		corev1.EnvVar{Name: EnvParserName, Value: parser.Name},
		corev1.EnvVar{Name: EnvParserPriority, Value: fmt.Sprintf("%d", parserPriority(parser))},
		corev1.EnvVar{Name: EnvNamespace, Value: parser.Namespace},
		corev1.EnvVar{Name: EnvOutputSubject, Value: outputTopic(parser)},
		corev1.EnvVar{Name: EnvCoreAddress, Value: coreAddress(protocol)},
	)
	env = append(env, natsSecretEnv(options)...)

	var terminationGracePeriod int64 = 60
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      parserDeploymentName(parser.Spec.ProtocolRef, parser.Name),
			Namespace: parser.Namespace,
			Labels:    parserLabels(parser),
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: parserSelector(parser)},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: parserLabels(parser)},
				Spec: corev1.PodSpec{
					TerminationGracePeriodSeconds: &terminationGracePeriod,
					Containers: []corev1.Container{{
						Name:            "parser",
						Image:           parser.Spec.Image,
						ImagePullPolicy: corev1.PullIfNotPresent,
						Ports: []corev1.ContainerPort{{
							Name:          CodecPortName,
							ContainerPort: port,
							Protocol:      corev1.ProtocolTCP,
						}},
						Env:       env,
						Resources: parser.Spec.Resources,
					}},
				},
			},
		},
	}
}

// receiverService returns the Service that devices connect to.
func receiverService(receiver *axisv1alpha1.Receiver) *corev1.Service {
	protocol := corev1.ProtocolTCP
	if receiverTransport(receiver) == axisv1alpha1.TransportUDP {
		protocol = corev1.ProtocolUDP
	}
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      receiver.Name,
			Namespace: receiver.Namespace,
			Labels:    receiverLabels(receiver),
		},
		Spec: corev1.ServiceSpec{
			Selector: receiverSelector(receiver),
			Ports: []corev1.ServicePort{{
				Name:       ReceiverPortName,
				Port:       receiver.Spec.Port,
				TargetPort: intstr.FromInt32(receiver.Spec.Port),
				Protocol:   protocol,
			}},
		},
	}
}

// receiverDeployment returns the Receiver Deployment.
func receiverDeployment(
	receiver *axisv1alpha1.Receiver,
	target upstream,
	options Options,
) *appsv1.Deployment {
	replicas := int32(2)
	env := []corev1.EnvVar{
		{Name: EnvReceiverPort, Value: fmt.Sprintf("%d", receiver.Spec.Port)},
		{Name: EnvReceiverTransport, Value: string(receiverTransport(receiver))},
		{Name: EnvUpstreamMode, Value: target.mode},
		{Name: EnvUpstreamHost, Value: target.host},
		{Name: EnvUpstreamPort, Value: fmt.Sprintf("%d", target.port)},
		{Name: EnvReceiverName, Value: receiver.Name},
		{Name: EnvNamespace, Value: receiver.Namespace},
	}
	protocol := corev1.ProtocolTCP
	if receiverTransport(receiver) == axisv1alpha1.TransportUDP {
		protocol = corev1.ProtocolUDP
	}
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      receiverDeploymentName(receiver.Name),
			Namespace: receiver.Namespace,
			Labels:    receiverLabels(receiver),
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: receiverSelector(receiver)},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: receiverLabels(receiver)},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:            "receiver",
						Image:           options.Images.Receiver,
						ImagePullPolicy: corev1.PullIfNotPresent,
						Ports: []corev1.ContainerPort{{
							Name:          ReceiverPortName,
							ContainerPort: receiver.Spec.Port,
							Protocol:      protocol,
						}},
						Env: env,
					}},
				},
			},
		},
	}
}

// sinkServiceAccount returns the ServiceAccount the Sink runs as. It may only
// update the status of its own Sink object.
func sinkServiceAccount(sink *axisv1alpha1.Sink) *corev1.ServiceAccount {
	return &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      sink.Name,
			Namespace: sink.Namespace,
			Labels:    sinkLabels(sink),
		},
	}
}

// sinkRole grants the Sink's ServiceAccount access to its own status.
func sinkRole(sink *axisv1alpha1.Sink) *rbacv1.Role {
	return &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{
			Name:      sink.Name,
			Namespace: sink.Namespace,
			Labels:    sinkLabels(sink),
		},
		Rules: []rbacv1.PolicyRule{{
			APIGroups:     []string{"axis.keveon.com"},
			Resources:     []string{"sinks/status"},
			ResourceNames: []string{sink.Name},
			Verbs:         []string{"get", "update", "patch"},
		}},
	}
}

// sinkRoleBinding binds the Sink's Role to its ServiceAccount.
func sinkRoleBinding(sink *axisv1alpha1.Sink) *rbacv1.RoleBinding {
	return &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:      sink.Name,
			Namespace: sink.Namespace,
			Labels:    sinkLabels(sink),
		},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "Role",
			Name:     sink.Name,
		},
		Subjects: []rbacv1.Subject{{
			Kind:      rbacv1.ServiceAccountKind,
			Name:      sink.Name,
			Namespace: sink.Namespace,
		}},
	}
}

// sinkDeployment returns the Sink Deployment.
func sinkDeployment(sink *axisv1alpha1.Sink, options Options) *appsv1.Deployment {
	replicas := int32(1)
	env := []corev1.EnvVar{
		{Name: "AXIS_SINK_NAME", Value: sink.Name},
		{Name: "AXIS_SINK_NAMESPACE", Value: sink.Namespace},
	}
	env = append(env, natsSecretEnv(options)...)
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      sink.Name,
			Namespace: sink.Namespace,
			Labels:    sinkLabels(sink),
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: sinkSelector(sink)},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: sinkLabels(sink)},
				Spec: corev1.PodSpec{
					ServiceAccountName: sink.Name,
					Containers: []corev1.Container{{
						Name:            "sink",
						Image:           options.Images.Sink,
						ImagePullPolicy: corev1.PullIfNotPresent,
						Env:             env,
					}},
				},
			},
		},
	}
}
