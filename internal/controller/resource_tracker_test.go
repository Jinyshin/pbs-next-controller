package controller

import (
	"context"
	"fmt"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"pbs-next-controller/internal/pbs"
)

type trackerAdmin struct {
	nodes          []pbs.VNode
	writes         []pbs.NodeUpdate
	offlineOnWrite string
}

func (a *trackerAdmin) ListNodes(context.Context) ([]pbs.VNode, error) { return a.nodes, nil }
func (a *trackerAdmin) UpdateNode(_ context.Context, c pbs.NodeUpdate) (pbs.VNode, error) {
	a.writes = append(a.writes, c)
	if c.VNode == a.offlineOnWrite {
		return pbs.VNode{}, fmt.Errorf("%w: %s", pbs.ErrVNodeOffline, c.VNode)
	}
	return pbs.VNode{Name: c.VNode, AvailableNCPUs: c.NCPUs}, nil
}

func TestTrackResourcesOffline(t *testing.T) {
	for _, tc := range []struct {
		state          string
		assigned       int
		offlineOnWrite string
		blocked        bool
	}{
		{"offline", 0, "", false},
		{"offline, down", 0, "", false},
		{"free", 0, "k8s-worker01", false},
		{"offline,job-busy", 2, "", true},
	} {
		t.Run(tc.state, func(t *testing.T) {
			a := &trackerAdmin{nodes: []pbs.VNode{
				{Name: "k8s-worker01", Worker: "worker01", State: tc.state, K8sOnly: true, AvailableNCPUs: 4, AssignedNCPUs: tc.assigned},
				{Name: "k8s-worker02", Worker: "worker02", State: "free", K8sOnly: true, AvailableNCPUs: 4},
			}, offlineOnWrite: tc.offlineOnWrite}
			node := func(name string) *corev1.Node {
				return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}, Status: corev1.NodeStatus{
					Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8")},
					Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
				}}
			}
			kube := fake.NewSimpleClientset(node("worker01"), node("worker02"))
			err := TrackResources(context.Background(), kube, a, nil, true)
			if tc.blocked {
				if err == nil || len(a.writes) != 0 {
					t.Fatalf("active allocation: %v, %v", err, a.writes)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			want := 1
			if tc.offlineOnWrite != "" {
				want = 2
			}
			if len(a.writes) != want || a.writes[want-1] != (pbs.NodeUpdate{VNode: "k8s-worker02", NCPUs: 8, RequireIdleK8sOnly: true}) {
				t.Fatalf("unexpected updates: %+v", a.writes)
			}
		})
	}
}

func TestB2CordonPreservesHybridCPU(t *testing.T) {
	n := syncNode("worker03")
	n.Spec.Unschedulable = true
	a := &trackerAdmin{nodes: []pbs.VNode{{Name: "hybrid-worker03", Worker: "worker03", State: "free", AvailableNCPUs: 8}}}
	if err := TrackResources(t.Context(), fake.NewSimpleClientset(n), a, nil, true); err != nil || len(a.writes) != 0 {
		t.Fatalf("hybrid write %v err %v", a.writes, err)
	}
}

func TestB2SystemRequestOnDedicatedNode(t *testing.T) {
	for _, tc := range []struct {
		cpu  string
		want int
	}{{"3", 5}, {"250m", 7}} {
		a := &trackerAdmin{nodes: []pbs.VNode{{Name: "k8s-worker01", Worker: "worker01", State: "free", AvailableNCPUs: 8, K8sOnly: true}}}
		kube := fake.NewSimpleClientset(syncNode("worker01"), syncPod("agent", "worker01", tc.cpu))
		if err := TrackResources(t.Context(), kube, a, nil, false); err != nil || len(a.writes) != 0 {
			t.Fatalf("preview %v %v", err, a.writes)
		}
		if err := TrackResources(t.Context(), kube, a, nil, true); err != nil || len(a.writes) != 1 || a.writes[0] != (pbs.NodeUpdate{VNode: "k8s-worker01", NCPUs: tc.want, RequireIdleK8sOnly: true}) {
			t.Fatalf("apply %v %v", err, a.writes)
		}
	}
}
