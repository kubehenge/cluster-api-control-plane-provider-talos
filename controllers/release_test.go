// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers_test

import (
	"context"
	"net/netip"
	"testing"
	"time"

	"github.com/siderolabs/talos/pkg/machinery/api/machine"
	talosconfig "github.com/siderolabs/talos/pkg/machinery/config"
	"github.com/siderolabs/talos/pkg/machinery/config/configloader"
	"github.com/siderolabs/talos/pkg/machinery/config/generate/secrets"
	"github.com/siderolabs/talos/pkg/machinery/config/types/network"
	"github.com/siderolabs/talos/pkg/machinery/resources/config"
	networkres "github.com/siderolabs/talos/pkg/machinery/resources/network"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"

	controlplanev1 "github.com/kubehenge/cluster-api-control-plane-provider-talos/api/v1beta1"
)

const releaseConfig = `version: v1alpha1
machine:
  type: controlplane
  token: aaaaaa.bbbbbbbbbbbbbbbb
cluster:
  clusterName: foo
---
apiVersion: v1alpha1
kind: Layer2VIPConfig
name: 10.0.0.100
link: eth0
---
apiVersion: v1alpha1
kind: HostnameConfig
hostname: cp-1
auto: off
`

// leaveEtcd runs LeaveEtcd against a machine that has the address on eth0.
func leaveEtcd(t *testing.T, address string, hung bool) (*machineService, time.Duration) {
	t.Helper()

	ctx := t.Context()

	bundle, err := secrets.NewBundle(secrets.NewFixedClock(time.Now()), talosconfig.TalosVersionCurrent)
	require.NoError(t, err)

	node, nodeAddress, err := startMachineServer(ctx, bundle)
	require.NoError(t, err)

	node.hung = hung
	node.setServiceListResponse(&machine.ServiceListResponse{Messages: []*machine.ServiceList{{
		Services: []*machine.ServiceInfo{{Id: "etcd", State: "Running"}},
	}}})

	provider, err := configloader.NewFromBytes([]byte(releaseConfig))
	require.NoError(t, err)
	require.NoError(t, node.resources.Create(ctx, config.NewMachineConfig(provider)))

	status := networkres.NewAddressStatus(networkres.NamespaceName, "eth0/"+address)
	status.TypedSpec().Address = netip.MustParsePrefix(address)
	require.NoError(t, node.resources.Create(ctx, status))

	// The node drops the address some time after the config is applied.
	node.onApply = func() {
		go func() {
			time.Sleep(500 * time.Millisecond)
			node.record("released")
			_ = node.resources.Destroy(context.Background(), status.Metadata()) //nolint:errcheck
		}()
	}

	cluster := newCluster(&types.NamespacedName{Name: "foo", Namespace: "default"})
	fakeClient := newFakeClient()
	require.NoError(t, createSecrets(ctx, fakeClient, cluster, bundle, nodeAddress))

	tcp := &controlplanev1.TalosControlPlane{}
	tcp.Namespace = cluster.Namespace
	tcp.Labels = map[string]string{clusterv1.ClusterNameLabel: cluster.Name}

	cp, _ := createMachineNodePair("cp-1", cluster, tcp, true, nodeAddress)

	start := time.Now()
	require.NoError(t, newReconciler(fakeClient).LeaveEtcd(ctx, tcp, cp))

	return node, time.Since(start)
}

func TestLeaveEtcdReleasesHeldSharedAddress(t *testing.T) {
	node, _ := leaveEtcd(t, "10.0.0.100/32", false)

	require.Equal(t, []string{"apply", "released", "leave"}, node.calls)
	require.Equal(t, machine.ApplyConfigurationRequest_TRY, node.applyRequests[0].Mode)
	require.Equal(t, time.Minute, node.applyRequests[0].TryModeTimeout.AsDuration())

	applied, err := configloader.NewFromBytes(node.applyRequests[0].Data)
	require.NoError(t, err)

	original, err := configloader.NewFromBytes([]byte(releaseConfig))
	require.NoError(t, err)

	// Only the link of the shared address changes.
	want := original.Clone()

	for _, doc := range want.Documents() {
		if vip, ok := doc.(*network.Layer2VIPConfigV1Alpha1); ok {
			vip.LinkName = "released0"
		}
	}

	wantData, err := want.Bytes()
	require.NoError(t, err)

	appliedData, err := applied.Clone().Bytes()
	require.NoError(t, err)

	require.Equal(t, string(wantData), string(appliedData))
}

func TestLeaveEtcdKeepsConfigWithoutSharedAddress(t *testing.T) {
	node, _ := leaveEtcd(t, "10.0.0.11/24", false)

	require.Equal(t, []string{"leave"}, node.calls)
}

func TestLeaveEtcdWhenConfigIsNotAnswered(t *testing.T) {
	node, took := leaveEtcd(t, "10.0.0.100/32", true)

	require.Equal(t, []string{"leave"}, node.calls)
	require.Less(t, took, 8*time.Second)
}
