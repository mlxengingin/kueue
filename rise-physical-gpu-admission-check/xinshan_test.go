package main

import (
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// Xinshan PRO5000 nodes: no gpu-node label, GPUs exposed as tke.cloud.tencent.com/qgpu-core (800 = 8 GPUs).
var xsNodes = []string{"10.30.16.111", "10.30.16.114", "10.30.17.241", "10.30.17.70"}

func xsNodeInfos() []NodeInfo {
	var out []NodeInfo
	for _, n := range xsNodes {
		out = append(out, NodeInfo{Name: n, Labels: map[string]string{"kubernetes.io/hostname": n, "node.type": "pro5000"},
			Ready: true, AllocatableGPUs: 8, HasGPUAllocatable: true})
	}
	return out
}

// xsSamples: idle PRO5000 cards report 3-4 MiB framebuffer used.
func xsSamples(used map[string][]float64) []GPUSample {
	var out []GPUSample
	for _, n := range xsNodes {
		u, ok := used[n]
		if !ok {
			u = []float64{3, 4, 3, 4, 3, 4, 3, 4}
		}
		for i, v := range u {
			out = append(out, GPUSample{Node: n, UUID: fmt.Sprintf("GPU-%s-%d", n, i), Index: fmt.Sprint(i), UsedMB: v, Time: now.Add(-30 * time.Second)})
		}
	}
	return out
}

func xsBusy() []float64 { return []float64{26175, 26175, 26215, 26215, 26215, 26195, 26215, 26195} }

func xsCfg() Config {
	return Config{CheckName: "rise-physical-gpu-check", NodeLabelKey: "kubernetes.io/hostname", FreeFBMiB: 512,
		ReservationGrace: 10 * time.Minute, MaxMetricAge: 5 * time.Minute, Now: now, InjectGPUUUID: false, CapByK8sAllocation: true}
}

// xswl builds a Xinshan training workload: node affinity node.type In [pro5000].
func xswl(name string, prio int32, createdOffset time.Duration, count, gpus int) WorkloadInfo {
	w := wl(name, prio, createdOffset, count, gpus, nil)
	w.PodSets[0].AffinityTerms = [][]LabelRequirement{{{Key: "node.type", Operator: "In", Values: []string{"pro5000"}}}}
	return w
}

func xspinned(d Decision) string {
	for _, u := range d.PodSetUpdates {
		if v, ok := u.NodeSelector["kubernetes.io/hostname"]; ok {
			return v
		}
	}
	return ""
}

func wlUnstructured(t *testing.T, core string) *unstructured.Unstructured {
	t.Helper()
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"metadata": map[string]interface{}{"name": "job-x", "namespace": "rise-training"},
		"spec": map[string]interface{}{
			"podSets": []interface{}{map[string]interface{}{
				"name": "main", "count": int64(2),
				"template": map[string]interface{}{"spec": map[string]interface{}{
					"containers": []interface{}{map[string]interface{}{
						"name": "trainer",
						"resources": map[string]interface{}{
							"limits":   map[string]interface{}{qgpuCoreResource: core},
							"requests": map[string]interface{}{qgpuCoreResource: core},
						},
					}},
				}},
			}},
		},
	}}
}

func qgpuPodSpec(core string) corev1.PodSpec {
	rl := corev1.ResourceList{corev1.ResourceName(qgpuCoreResource): resource.MustParse(core)}
	return corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Resources: corev1.ResourceRequirements{Limits: rl, Requests: rl}}}}
}

func TestQGPUCoreCountsAsGPUs(t *testing.T) {
	cases := map[string]int{"100": 1, "800": 8, "50": 1, "200": 2, "0": 0}
	for core, want := range cases {
		spec := qgpuPodSpec(core)
		if got := podSpecGPUs(&spec); got != want {
			t.Errorf("qgpu-core %s: got %d GPUs, want %d", core, got, want)
		}
	}
	nv := corev1.PodSpec{Containers: []corev1.Container{{Resources: corev1.ResourceRequirements{
		Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("4")}}}}}
	if got := podSpecGPUs(&nv); got != 4 {
		t.Errorf("nvidia.com/gpu 4: got %d", got)
	}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "10.30.16.111"},
		Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{corev1.ResourceName(qgpuCoreResource): resource.MustParse("800")}}}
	ni := parseNode(node)
	if !ni.HasGPUAllocatable || ni.AllocatableGPUs != 8 {
		t.Errorf("node allocatable qgpu-core 800: got %d known=%v, want 8", ni.AllocatableGPUs, ni.HasGPUAllocatable)
	}
	if _, err := parseGPUResources("nvidia.com/gpu=1," + qgpuCoreResource + "=100"); err != nil {
		t.Errorf("parseGPUResources: %v", err)
	}
}

func TestParseWorkloadQGPU(t *testing.T) {
	u := wlUnstructured(t, "800")
	w := parseWorkload(u, "rise-physical-gpu-check", "kubernetes.io/hostname")
	if len(w.PodSets) != 1 || w.PodSets[0].GPUsPerPod != 8 || w.PodSets[0].Count != 2 {
		t.Fatalf("expected 2x8 GPU podset from qgpu-core 800, got %+v", w.PodSets)
	}
}

func TestXinshanIdleThreshold512(t *testing.T) {
	// Idle cards at 3-4 MiB must count as free with a 512 MiB threshold.
	ds := Plan(xsCfg(), []WorkloadInfo{xswl("a", 100, 0, 1, 8)}, nil, xsNodeInfos(), xsSamples(nil), nil)
	if d := find(ds, "a"); !d.Ready {
		t.Fatalf("idle 3-4MiB cards should be free: %s", d.Message)
	}
	cfg := xsCfg()
	cfg.FreeFBMiB = 1.0
	ds = Plan(cfg, []WorkloadInfo{xswl("a", 100, 0, 1, 8)}, nil, xsNodeInfos(), xsSamples(nil), nil)
	if d := find(ds, "a"); d.Ready {
		t.Fatalf("with 1MiB threshold idle cards are misjudged busy (documents why Xinshan uses 512)")
	}
}

func TestXinshanMultiNode2x8RejectedWhenOnlyOneFullNode(t *testing.T) {
	// 10.30.17.70 fully free (8); 10.30.16.114 and 10.30.17.241 each have 1 busy card (7 free);
	// 10.30.16.111 fully busy. Total free = 22, but only one node can host an 8-GPU Pod.
	s := xsSamples(map[string][]float64{
		"10.30.16.111": xsBusy(),
		"10.30.16.114": {4, 4, 4, 4, 4, 4, 4, 57577},
		"10.30.17.241": {3, 3, 3, 3, 3, 3, 3, 26000},
	})
	ds := Plan(xsCfg(), []WorkloadInfo{xswl("m", 100, 0, 2, 8)}, nil, xsNodeInfos(), s, nil)
	d := find(ds, "m")
	if d.Ready || !strings.Contains(d.Message, "当前满足的节点 1 台") {
		t.Fatalf("2x8 must stay pending with only one full node, got ready=%v msg=%s", d.Ready, d.Message)
	}
	// A single-node 8-GPU job fits on 10.30.17.70.
	ds = Plan(xsCfg(), []WorkloadInfo{xswl("s", 100, 0, 1, 8)}, nil, xsNodeInfos(), s, nil)
	if d := find(ds, "s"); !d.Ready || xspinned(d) != "10.30.17.70" {
		t.Fatalf("single 8-GPU job should be pinned to 10.30.17.70, got ready=%v pin=%q msg=%s", d.Ready, xspinned(d), d.Message)
	}
}

func TestXinshanIdleAllocatedQGPUCountsAsUsed(t *testing.T) {
	// Dev machine on 10.30.17.241 holds 1 qGPU (qgpu-core 100) but is idle: DCGM shows all 8 cards at 3 MiB.
	dev := PodInfo{Namespace: "rise-training", Name: "dev", NodeName: "10.30.17.241", Phase: "Running", GPUs: 1,
		Created: now.Add(-2 * time.Hour), StartedAt: now.Add(-2 * time.Hour)}
	s := xsSamples(map[string][]float64{"10.30.16.111": xsBusy(), "10.30.16.114": xsBusy(), "10.30.17.70": xsBusy()})
	ds := Plan(xsCfg(), []WorkloadInfo{xswl("s", 100, 0, 1, 8)}, []PodInfo{dev}, xsNodeInfos(), s, nil)
	if d := find(ds, "s"); d.Ready {
		t.Fatalf("8-GPU job must not be admitted on a node whose 8th GPU is allocated to an idle dev Pod: %s", d.Message)
	}
	ds = Plan(xsCfg(), []WorkloadInfo{xswl("s7", 100, 0, 1, 7)}, []PodInfo{dev}, xsNodeInfos(), s, nil)
	if d := find(ds, "s7"); !d.Ready || xspinned(d) != "10.30.17.241" {
		t.Fatalf("7-GPU job should fit, got ready=%v pin=%q msg=%s", d.Ready, xspinned(d), d.Message)
	}
	// Without the cap (Hong Kong behaviour) the idle allocation is invisible.
	cfg := xsCfg()
	cfg.CapByK8sAllocation = false
	ds = Plan(cfg, []WorkloadInfo{xswl("s", 100, 0, 1, 8)}, []PodInfo{dev}, xsNodeInfos(), s, nil)
	if d := find(ds, "s"); !d.Ready {
		t.Fatalf("sanity: without cap the idle allocation is not seen")
	}
}

func TestXinshanSingleNodePinnedByHostnameWithoutUUID(t *testing.T) {
	s := xsSamples(map[string][]float64{"10.30.16.111": xsBusy(), "10.30.17.241": xsBusy(), "10.30.17.70": xsBusy()})
	ds := Plan(xsCfg(), []WorkloadInfo{xswl("s", 100, 0, 1, 2)}, nil, xsNodeInfos(), s, nil)
	d := find(ds, "s")
	if !d.Ready || len(d.PodSetUpdates) != 1 {
		t.Fatalf("expected ready with one podSetUpdate, got ready=%v updates=%+v msg=%s", d.Ready, d.PodSetUpdates, d.Message)
	}
	upd := d.PodSetUpdates[0]
	if upd.NodeSelector["kubernetes.io/hostname"] != "10.30.16.114" || len(upd.NodeSelector) != 1 {
		t.Fatalf("expected pin kubernetes.io/hostname=10.30.16.114, got %+v", upd.NodeSelector)
	}
	if len(upd.Annotations) != 0 {
		t.Fatalf("UUID annotation must not be injected on Xinshan (TKE qGPU): %+v", upd.Annotations)
	}
}

func TestXinshanQueueRankOrdering(t *testing.T) {
	// Only one fully free node (10.30.17.70); two equal-priority 8-GPU jobs, the newer one has queue-rank 1.
	s := xsSamples(map[string][]float64{"10.30.16.111": xsBusy(), "10.30.16.114": xsBusy(), "10.30.17.241": xsBusy()})
	older := xswl("older", 100, -time.Hour, 1, 8)
	newer := xswl("newer-ranked", 100, 0, 1, 8)
	newer.HasQueueRank, newer.QueueRank = true, 1
	ds := Plan(xsCfg(), []WorkloadInfo{older, newer}, nil, xsNodeInfos(), s, nil)
	if d := find(ds, "newer-ranked"); !d.Ready || xspinned(d) != "10.30.17.70" {
		t.Fatalf("ranked workload should win the free node, got ready=%v pin=%q msg=%s", d.Ready, xspinned(d), d.Message)
	}
	if d := find(ds, "older"); d.Ready {
		t.Fatalf("older unranked workload must wait: %s", d.Message)
	}
}
