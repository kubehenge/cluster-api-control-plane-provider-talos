// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers_test

import (
	"context"
	"encoding/base64"
	"fmt"
	"hash/fnv"
	"net"
	"net/netip"
	"os"
	"slices"
	"strings"
	"sync"

	cosiv1alpha1 "github.com/cosi-project/runtime/api/v1alpha1"
	"github.com/cosi-project/runtime/pkg/resource"
	"github.com/cosi-project/runtime/pkg/state"
	"github.com/cosi-project/runtime/pkg/state/impl/inmem"
	"github.com/cosi-project/runtime/pkg/state/impl/namespaced"
	protobufserver "github.com/cosi-project/runtime/pkg/state/protobuf/server"
	"github.com/gobuffalo/flect"
	bootstrapv1alpha3 "github.com/kubehenge/cluster-api-bootstrap-provider-talos/api/v1alpha3"
	"github.com/pkg/errors"
	"github.com/siderolabs/crypto/tls"
	"github.com/siderolabs/crypto/x509"
	"github.com/siderolabs/gen/xslices"
	"github.com/siderolabs/talos/pkg/machinery/api/machine"
	"github.com/siderolabs/talos/pkg/machinery/api/storage"
	"github.com/siderolabs/talos/pkg/machinery/config/generate"
	"github.com/siderolabs/talos/pkg/machinery/config/generate/secrets"
	"github.com/siderolabs/talos/pkg/machinery/constants"
	"github.com/siderolabs/talos/pkg/machinery/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/emptypb"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/controllers/clustercache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	controlplanev1 "github.com/kubehenge/cluster-api-control-plane-provider-talos/api/v1beta1"
	"github.com/kubehenge/cluster-api-control-plane-provider-talos/controllers"
)

var fakeScheme = runtime.NewScheme()

// test utils.

type reconcilerOptions struct {
	cluster *types.NamespacedName
}

type reconcilerOption func(opts *reconcilerOptions)

func withCluster(key types.NamespacedName) reconcilerOption {
	return func(o *reconcilerOptions) {
		o.cluster = &key
	}
}

func newReconciler(client client.Client, opts ...reconcilerOption) *controllers.TalosControlPlaneReconciler {
	logger := zap.New(zap.WriteTo(os.Stdout))
	logf.SetLogger(logger)

	var options reconcilerOptions

	for _, opt := range opts {
		opt(&options)
	}

	var clusterCache clustercache.ClusterCache
	if options.cluster != nil {
		clusterCache = clustercache.NewFakeClusterCache(client, *options.cluster)
	}

	return &controllers.TalosControlPlaneReconciler{
		Client:       client,
		Log:          logger,
		APIReader:    client,
		ClusterCache: clusterCache,
	}
}

func newFakeClient(initObjs ...client.Object) client.Client {
	objects := make([]client.Object, 0, len(initObjs)+1)
	objects = append(objects, GenericInfrastructureMachineCRD.DeepCopy())
	objects = append(objects, initObjs...)

	return fake.NewClientBuilder().
		WithObjects(objects...).
		WithScheme(fakeScheme).
		WithStatusSubresource(
			&clusterv1.Cluster{},
			&clusterv1.Machine{},
			&controlplanev1.TalosControlPlane{},
		).
		Build()
}

// rejectNewFinalizersWhileDeleting makes the fake client refuse, like the API server does, to add a
// finalizer to an object that is already being deleted.
func rejectNewFinalizersWhileDeleting(c client.Client) client.Client {
	check := func(ctx context.Context, c client.WithWatch, obj client.Object) error {
		current, ok := obj.DeepCopyObject().(client.Object)
		if !ok {
			return fmt.Errorf("unexpected object %T", obj)
		}

		if err := c.Get(ctx, client.ObjectKeyFromObject(obj), current); err != nil {
			return client.IgnoreNotFound(err)
		}

		if current.GetDeletionTimestamp().IsZero() {
			return nil
		}

		for _, finalizer := range obj.GetFinalizers() {
			if !slices.Contains(current.GetFinalizers(), finalizer) {
				gvk, err := apiutil.GVKForObject(obj, c.Scheme())
				if err != nil {
					return err
				}

				return apierrors.NewInvalid(gvk.GroupKind(), obj.GetName(), field.ErrorList{
					field.Forbidden(field.NewPath("metadata", "finalizers"), "no new finalizers can be added if the object is being deleted"),
				})
			}
		}

		return nil
	}

	return interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if err := check(ctx, c, obj); err != nil {
				return err
			}

			return c.Patch(ctx, obj, patch, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if err := check(ctx, c, obj); err != nil {
				return err
			}

			return c.Update(ctx, obj, opts...)
		},
	})
}

func createSecrets(ctx context.Context, obj client.Client, cluster *clusterv1.Cluster, secretsBundle *secrets.Bundle, machineAddress string) error {
	ca := &corev1.Secret{
		TypeMeta: metav1.TypeMeta{
			Kind:       "Secret",
			APIVersion: corev1.SchemeGroupVersion.Version,
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "foo-ca",
			Namespace: "default",
		},
	}

	if err := obj.Create(ctx, ca); err != nil {
		return err
	}

	input, err := generate.NewInput(cluster.Name, "https://localhost:6443", constants.DefaultKubernetesVersion, generate.WithSecretsBundle(secretsBundle))
	if err != nil {
		return err
	}

	config, err := input.Talosconfig()
	if err != nil {
		return err
	}

	config.Contexts[config.Context].Endpoints = []string{fmt.Sprintf("https://%s", machineAddress)}

	data, err := config.Bytes()
	if err != nil {
		return err
	}

	talosconfigSecret := &corev1.Secret{
		TypeMeta: metav1.TypeMeta{
			Kind:       "Secret",
			APIVersion: corev1.SchemeGroupVersion.Version,
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "foo-talosconfig",
			Namespace: cluster.Namespace,
		},
		Data: map[string][]byte{
			"talosconfig": data,
		},
	}

	return obj.Create(ctx, talosconfigSecret)
}

func createMachineNodePair(name string, cluster *clusterv1.Cluster, tcp *controlplanev1.TalosControlPlane, ready bool, address string) (*clusterv1.Machine, *corev1.Node) {
	machine := &clusterv1.Machine{
		TypeMeta: metav1.TypeMeta{
			Kind:       "Machine",
			APIVersion: clusterv1.GroupVersion.String(),
		},
		ObjectMeta: metav1.ObjectMeta{
			Namespace: cluster.Namespace,
			Name:      name,
			Labels:    ControlPlaneMachineLabelsForCluster(tcp, cluster.Name),
			OwnerReferences: []metav1.OwnerReference{
				*metav1.NewControllerRef(tcp, controlplanev1.GroupVersion.WithKind("TalosControlPlane")),
			},
		},
		Spec: clusterv1.MachineSpec{
			ClusterName: cluster.Name,
			InfrastructureRef: clusterv1.ContractVersionedObjectReference{
				APIGroup: InfrastructureGroupVersion.Group,
				Kind:     GenericInfrastructureMachineKind,
				Name:     name,
			},
			Deletion: clusterv1.MachineDeletionSpec{
				NodeDeletionTimeoutSeconds: ptr.To[int32](10),
			},
			Version: "v1.16.6",
		},
		Status: clusterv1.MachineStatus{
			NodeRef: clusterv1.MachineNodeReference{
				Name: name,
			},
			Addresses: clusterv1.MachineAddresses{
				{
					Type:    clusterv1.MachineInternalIP,
					Address: address,
				},
			},
		},
	}

	return machine, createNode(machine, ready)
}

func createNode(machine *clusterv1.Machine, ready bool) *corev1.Node {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   machine.Name,
			Labels: map[string]string{constants.LabelNodeRoleControlPlane: ""},
		},
	}

	if ready {
		node.Spec.ProviderID = fmt.Sprintf("test://%s", machine.GetName())
		node.Status.Conditions = []corev1.NodeCondition{
			{
				Type:   corev1.NodeReady,
				Status: corev1.ConditionTrue,
			},
		}
	}

	return node
}

// newCluster return a CAPI cluster object.
func newCluster(namespacedName *types.NamespacedName) *clusterv1.Cluster {
	return &clusterv1.Cluster{
		TypeMeta: metav1.TypeMeta{
			Kind:       "Cluster",
			APIVersion: clusterv1.GroupVersion.String(),
		},
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespacedName.Namespace,
			Name:      namespacedName.Name,
		},
	}
}

// ControlPlaneMachineLabelsForCluster returns a set of labels to add to a control plane machine for this specific cluster.
func ControlPlaneMachineLabelsForCluster(tcp *controlplanev1.TalosControlPlane, clusterName string) map[string]string {
	labels := map[string]string{}

	// Always force these labels over the ones coming from the spec.
	labels[clusterv1.ClusterNameLabel] = clusterName
	labels[clusterv1.MachineControlPlaneLabel] = ""
	// Note: MustFormatValue is used here as the label value can be a hash if the control plane name is longer than 63 characters.
	labels[clusterv1.MachineControlPlaneNameLabel] = MustFormatValue(tcp.Name)
	return labels
}

// MustFormatValue returns the passed inputLabelValue if it meets the standards for a Kubernetes label value.
// If the name is not a valid label value this function returns a hash which meets the requirements.
func MustFormatValue(str string) string {
	// a valid Kubernetes label value must:
	// - be less than 64 characters long.
	// - be an empty string OR consist of alphanumeric characters, '-', '_' or '.'.
	// - start and end with an alphanumeric character
	if len(validation.IsValidLabelValue(str)) == 0 {
		return str
	}
	hasher := fnv.New32a()
	_, err := hasher.Write([]byte(str))
	if err != nil {
		// At time of writing the implementation of fnv's Write function can never return an error.
		// If this changes in a future go version this function will panic.
		panic(err)
	}
	return base64.URLEncoding.WithPadding(base64.NoPadding).EncodeToString(hasher.Sum(nil))
}

var (
	// InfrastructureGroupVersion is group version used for infrastructure objects.
	InfrastructureGroupVersion = schema.GroupVersion{Group: "infrastructure.cluster.x-k8s.io", Version: "v1beta2"}

	// GenericInfrastructureMachineKind is the Kind for the GenericInfrastructureMachine.
	GenericInfrastructureMachineKind = "GenericInfrastructureMachine"

	// GenericInfrastructureMachineCRD is a generic infrastructure machine CRD.
	GenericInfrastructureMachineCRD = untypedCRD(InfrastructureGroupVersion.WithKind(GenericInfrastructureMachineKind))
)

func untypedCRD(gvk schema.GroupVersionKind) *apiextensionsv1.CustomResourceDefinition {
	return generateCRD(gvk, map[string]apiextensionsv1.JSONSchemaProps{
		"spec": {
			Type:                   "object",
			XPreserveUnknownFields: ptr.To(true),
		},
		"status": {
			Type:                   "object",
			XPreserveUnknownFields: ptr.To(true),
		},
	})
}

func generateCRD(gvk schema.GroupVersionKind, properties map[string]apiextensionsv1.JSONSchemaProps) *apiextensionsv1.CustomResourceDefinition {
	return &apiextensionsv1.CustomResourceDefinition{
		TypeMeta: metav1.TypeMeta{
			APIVersion: apiextensionsv1.SchemeGroupVersion.String(),
			Kind:       "CustomResourceDefinition",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name: fmt.Sprintf("%s.%s", flect.Pluralize(strings.ToLower(gvk.Kind)), gvk.Group),
			Labels: map[string]string{
				clusterv1.GroupVersion.String(): "v1beta1",
			},
		},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: gvk.Group,
			Scope: apiextensionsv1.NamespaceScoped,
			Names: apiextensionsv1.CustomResourceDefinitionNames{
				Kind:   gvk.Kind,
				Plural: flect.Pluralize(strings.ToLower(gvk.Kind)),
			},
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{
				{
					Name:    gvk.Version,
					Served:  true,
					Storage: true,
					Subresources: &apiextensionsv1.CustomResourceSubresources{
						Status: &apiextensionsv1.CustomResourceSubresourceStatus{},
					},
					Schema: &apiextensionsv1.CustomResourceValidation{
						OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
							Type:       "object",
							Properties: properties,
						},
					},
				},
			},
		},
	}
}

func startMachineServer(ctx context.Context, secretsBundle *secrets.Bundle) (*machineService, string, error) {
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, "", err
	}

	ca := secretsBundle.Certs.OS

	ips := []netip.Addr{netip.MustParseAddr("127.0.0.1"), netip.MustParseAddr("::1")}

	netIPs := xslices.Map(ips, func(ip netip.Addr) net.IP { return ip.AsSlice() })

	var generator tls.Generator

	generator, err = NewLocalGenerator(ca.Key, ca.Crt)
	if err != nil {
		return nil, "", err
	}

	provider, err := tls.NewRenewingCertificateProvider(generator, x509.IPAddresses(netIPs))
	if err != nil {
		return nil, "", err
	}

	caCertPEM, err := provider.GetCA()
	if err != nil {
		return nil, "", err
	}

	tlsConfig, err := tls.New(
		tls.WithClientAuthType(tls.Mutual),
		tls.WithCACertPEM(caCertPEM),
		tls.WithServerCertificateProvider(provider),
	)

	if err != nil {
		return nil, "", err
	}

	machineServer := grpc.NewServer(grpc.Creds(
		credentials.NewTLS(tlsConfig),
	))

	machineService := &machineService{
		resetChan: make(chan struct{}, 10),
		resources: state.WrapCore(namespaced.NewState(inmem.Build)),
	}

	cosiv1alpha1.RegisterStateServer(machineServer, protobufserver.NewState(cosiState{machineService.resources, machineService}))

	machine.RegisterMachineServiceServer(machineServer, machineService)
	storage.RegisterStorageServiceServer(machineServer, machineService)

	go func() {
		for {
			err = machineServer.Serve(listener)
			if err == nil || errors.Is(err, grpc.ErrServerStopped) {
				break
			}
		}
	}()
	go func() {
		<-ctx.Done()
		machineServer.Stop()
	}()

	return machineService, listener.Addr().String(), nil
}

//nolint:govet
type machineService struct {
	lock sync.Mutex

	machine.UnimplementedMachineServiceServer
	storage.UnimplementedStorageServiceServer

	events              []*machine.Event
	etcdMembers         *machine.EtcdMemberListResponse
	serviceListResponse *machine.ServiceListResponse
	resetChan           chan struct{}
	// etcdData is what the etcd data directory holds; bootstrapping fills it, as on Talos.
	etcdData          []string
	bootstrapRequests int

	requestsMu               sync.Mutex
	etcdRemoveMemberRequests []*machine.EtcdRemoveMemberByIDRequest
	applyRequests            []*machine.ApplyConfigurationRequest
	calls                    []string

	// resources is what the COSI API serves; hung makes that API stop answering.
	resources state.State
	hung      bool
	// onApply stands in for the node acting on an applied configuration.
	onApply func()
}

// cosiState is the resource state of the machine; a hung one never answers a read.
type cosiState struct {
	state.CoreState

	ms *machineService
}

func (s cosiState) Get(ctx context.Context, pointer resource.Pointer, opts ...state.GetOption) (resource.Resource, error) {
	if s.ms.hung {
		<-ctx.Done()

		return nil, ctx.Err()
	}

	return s.CoreState.Get(ctx, pointer, opts...)
}

func (ms *machineService) ApplyConfiguration(_ context.Context, req *machine.ApplyConfigurationRequest) (*machine.ApplyConfigurationResponse, error) {
	ms.record("apply", req)

	if ms.onApply != nil {
		ms.onApply()
	}

	return &machine.ApplyConfigurationResponse{}, nil
}

func (ms *machineService) record(call string, apply ...*machine.ApplyConfigurationRequest) {
	ms.requestsMu.Lock()
	defer ms.requestsMu.Unlock()

	ms.calls = append(ms.calls, call)
	ms.applyRequests = append(ms.applyRequests, apply...)
}

func (ms *machineService) getEtcdRemoveMemberRequests() map[uint64]any {
	ms.requestsMu.Lock()
	defer ms.requestsMu.Unlock()

	return xslices.ToMap(ms.etcdRemoveMemberRequests, func(item *machine.EtcdRemoveMemberByIDRequest) (uint64, any) {
		return item.MemberId, struct{}{}
	})
}

func (ms *machineService) addSequenceEvents(events ...*machine.SequenceEvent) error {
	ms.lock.Lock()
	defer ms.lock.Unlock()

	for _, event := range events {
		data, err := proto.Marshal(event)
		if err != nil {
			return err
		}

		ms.events = append(ms.events, &machine.Event{
			Data: &anypb.Any{
				TypeUrl: "talos/runtime/" + string(event.ProtoReflect().Descriptor().FullName()),
				Value:   data,
			},
		})
	}

	return nil
}

func (ms *machineService) resetSequenceEvents() {
	ms.lock.Lock()
	defer ms.lock.Unlock()

	ms.events = nil
}

func (ms *machineService) Bootstrap(ctx context.Context, req *machine.BootstrapRequest) (*machine.BootstrapResponse, error) {
	ms.lock.Lock()
	defer ms.lock.Unlock()

	if len(ms.etcdData) > 0 {
		return nil, status.Error(codes.AlreadyExists, "etcd data directory is not empty")
	}

	ms.bootstrapRequests++
	ms.etcdData = []string{"member"}

	return &machine.BootstrapResponse{}, nil
}

func (ms *machineService) setEtcdData(entries ...string) {
	ms.lock.Lock()
	defer ms.lock.Unlock()

	ms.etcdData = entries
}

func (ms *machineService) getBootstrapRequests() int {
	ms.lock.Lock()
	defer ms.lock.Unlock()

	return ms.bootstrapRequests
}

func (ms *machineService) EtcdMemberList(ctx context.Context, req *machine.EtcdMemberListRequest) (*machine.EtcdMemberListResponse, error) {
	ms.lock.Lock()
	defer ms.lock.Unlock()

	if ms.etcdMembers == nil {
		return nil, status.Error(codes.Internal, "etcd members response is not configured")
	}

	return ms.etcdMembers, nil
}

// List answers for the etcd data directory only, the way Talos walks a directory: the directory itself
// first, then its entries.
func (ms *machineService) List(req *machine.ListRequest, serv machine.MachineService_ListServer) error {
	if req.GetRoot() != constants.EtcdDataPath {
		return status.Errorf(codes.Unknown, "lstat %s: no such file or directory", req.GetRoot())
	}

	ms.lock.Lock()
	entries := slices.Clone(ms.etcdData)
	ms.lock.Unlock()

	if err := serv.Send(&machine.FileInfo{Name: req.GetRoot(), RelativeName: ".", IsDir: true}); err != nil {
		return err
	}

	for _, entry := range entries {
		if err := serv.Send(&machine.FileInfo{Name: req.GetRoot() + "/" + entry, RelativeName: entry, IsDir: true}); err != nil {
			return err
		}
	}

	return nil
}

func (ms *machineService) ServiceList(context.Context, *emptypb.Empty) (*machine.ServiceListResponse, error) {
	ms.lock.Lock()
	defer ms.lock.Unlock()

	if ms.serviceListResponse == nil {
		return nil, status.Error(codes.Unavailable, "not available")
	}

	return ms.serviceListResponse, nil
}

func (ms *machineService) Events(req *machine.EventsRequest, serv machine.MachineService_EventsServer) error {
	ms.lock.Lock()

	events := make(chan *machine.Event, len(ms.events))

	for _, event := range ms.events {
		events <- event
	}

	ms.lock.Unlock()

	for {
		select {
		case <-serv.Context().Done():
			return serv.Context().Err()
		case e := <-events:
			serv.Send(e) //nolint:errcheck
		}
	}
}

func (ms *machineService) EtcdForfeitLeadership(ctx context.Context, req *machine.EtcdForfeitLeadershipRequest) (*machine.EtcdForfeitLeadershipResponse, error) {
	return &machine.EtcdForfeitLeadershipResponse{}, nil
}

func (ms *machineService) EtcdRemoveMemberByID(ctx context.Context, req *machine.EtcdRemoveMemberByIDRequest) (*machine.EtcdRemoveMemberByIDResponse, error) {
	ms.requestsMu.Lock()
	defer ms.requestsMu.Unlock()

	ms.etcdRemoveMemberRequests = append(ms.etcdRemoveMemberRequests, req)

	return &machine.EtcdRemoveMemberByIDResponse{}, nil
}

func (ms *machineService) EtcdLeaveCluster(ctx context.Context, req *machine.EtcdLeaveClusterRequest) (*machine.EtcdLeaveClusterResponse, error) {
	ms.record("leave")

	return &machine.EtcdLeaveClusterResponse{}, nil
}

func (ms *machineService) setEtcdMembersResponse(resp *machine.EtcdMemberListResponse) {
	ms.lock.Lock()
	defer ms.lock.Unlock()

	ms.etcdMembers = resp
}

func (ms *machineService) setServiceListResponse(resp *machine.ServiceListResponse) {
	ms.lock.Lock()
	defer ms.lock.Unlock()

	ms.serviceListResponse = resp
}

func init() {
	_ = clusterv1.AddToScheme(fakeScheme)
	_ = apiextensionsv1.AddToScheme(fakeScheme)
	_ = controlplanev1.AddToScheme(fakeScheme)
	_ = corev1.AddToScheme(fakeScheme)
	_ = appsv1.AddToScheme(fakeScheme)
	_ = bootstrapv1alpha3.AddToScheme(fakeScheme)
}
