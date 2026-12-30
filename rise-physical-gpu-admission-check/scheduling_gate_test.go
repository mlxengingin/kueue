package main

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// Reproduces the 2026-12-30 Xinshan PRO5000 incident:
// 3 nodes run 8-GPU training jobs, 10.30.16.114 has 8 completely free GPUs (4 MiB FB),
// and a Kueue-managed 8-GPU dev-machine Deployment Pod exists in Phase=Pending with
// spec.schedulingGates=[kueue.x-k8s.io/admission, kueue.x-k8s.io/topology] and NodeName="".
// Previously, the gated Pod added its own 8 GPUs to unpinnedPool and deadlocked itself
// and all other queued workloads ("另有 8 卡已放行但尚未调度").
func TestXinshanLiveIncident_SchedulingGated8GPUDevPodDoesNotSelfDeadlock(t *testing.T) {
	runningPods := []PodInfo{
		{Namespace: "rise-training", Name: "rise-train-1798597041898482873-0-kc6lg", WorkloadName: "job-rise-train-1798597041898482873-b17a8", NodeName: "10.30.16.111", Phase: "Running", GPUs: 8, Created: now.Add(-4 * time.Hour), StartedAt: now.Add(-4 * time.Hour)},
		{Namespace: "rise-training", Name: "rise-train-1798600539879589072-0-xxt6s", WorkloadName: "job-rise-train-1798600539879589072-464cd", NodeName: "10.30.17.70", Phase: "Running", GPUs: 8, Created: now.Add(-3 * time.Hour), StartedAt: now.Add(-3 * time.Hour)},
		{Namespace: "rise-training", Name: "rise-train-1798610150383601978-0-7vghr", WorkloadName: "job-rise-train-1798610150383601978-09ff2", NodeName: "10.30.17.241", Phase: "Running", GPUs: 8, Created: now.Add(-1 * time.Hour), StartedAt: now.Add(-1 * time.Hour)},
	}
	rawDevPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "rise-training",
			Name:      "rise-dev-1798599493055848303-7fbc78c486-bxnht",
			Labels: map[string]string{
				"kueue.x-k8s.io/managed":    "true",
				"kueue.x-k8s.io/queue-name": "rise-training",
			},
			CreationTimestamp: metav1.NewTime(now.Add(-18 * time.Minute)),
		},
		Spec: corev1.PodSpec{
			SchedulingGates: []corev1.PodSchedulingGate{
				{Name: "kueue.x-k8s.io/admission"},
				{Name: "kueue.x-k8s.io/topology"},
			},
			Containers: []corev1.Container{{
				Name: "dev",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceName(qgpuCoreResource): resource.MustParse("800"),
					},
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodPending},
	}
	devPod := parsePod(rawDevPod)
	if !devPod.SchedulingGated {
		t.Fatalf("expected parsePod to set SchedulingGated=true")
	}

	devWl := xswl("pod-rise-dev-1798599493055848303-7fbc78c486-bxnht-c57af", 100, -18*time.Minute, 1, 8)
	devWl.OwnerPodNames = []string{rawDevPod.Name}

	s := xsSamples(map[string][]float64{
		"10.30.16.111": xsBusy(),
		"10.30.17.70":  xsBusy(),
		"10.30.17.241": xsBusy(),
		// 10.30.16.114 defaults to 8 idle GPUs at 4 MiB
	})
	pods := append(runningPods, devPod)
	ds := Plan(xsCfg(), []WorkloadInfo{devWl}, pods, xsNodeInfos(), s, nil)
	d := find(ds, devWl.Name)
	if !d.Ready {
		t.Fatalf("8-GPU dev pod must be admitted onto idle 10.30.16.114, got pending: %s", d.Message)
	}
	if got := xsPinned(d); got != "10.30.16.114" {
		t.Fatalf("expected pinned node 10.30.16.114, got %q (msg=%s)", got, d.Message)
	}
}

// Verifies 4-GPU dev machine + 4-GPU training job can both share the 8 free GPUs on 10.30.16.114,
// both while SchedulingGated and after the 4-GPU dev machine is Running (even without kueue.x-k8s.io/workload label).
func TestXinshan4GPUDevAnd4GPUTrainingShareFreeNode(t *testing.T) {
	running3x8 := []PodInfo{
		{Namespace: "rise-training", Name: "t1", NodeName: "10.30.16.111", Phase: "Running", GPUs: 8, Created: now.Add(-2 * time.Hour), StartedAt: now.Add(-2 * time.Hour)},
		{Namespace: "rise-training", Name: "t2", NodeName: "10.30.17.70", Phase: "Running", GPUs: 8, Created: now.Add(-2 * time.Hour), StartedAt: now.Add(-2 * time.Hour)},
		{Namespace: "rise-training", Name: "t3", NodeName: "10.30.17.241", Phase: "Running", GPUs: 8, Created: now.Add(-2 * time.Hour), StartedAt: now.Add(-2 * time.Hour)},
	}
	s := xsSamples(map[string][]float64{
		"10.30.16.111": xsBusy(),
		"10.30.17.70":  xsBusy(),
		"10.30.17.241": xsBusy(),
	})

	// Subcase A: 4-GPU gated dev pod + 4-GPU training job both queued -> both admitted onto 10.30.16.114.
	gatedDev4 := PodInfo{Namespace: "rise-training", Name: "dev4-pod", Phase: "Pending", GPUs: 4, SchedulingGated: true, Created: now.Add(-2 * time.Minute)}
	devWl := xswl("pod-dev4", 100, -2*time.Minute, 1, 4)
	devWl.OwnerPodNames = []string{"dev4-pod"}
	trainWl := xswl("job-train4", 100, -1*time.Minute, 1, 4)

	ds := Plan(xsCfg(), []WorkloadInfo{devWl, trainWl}, append(running3x8, gatedDev4), xsNodeInfos(), s, nil)
	if d := find(ds, "pod-dev4"); !d.Ready || xsPinned(d) != "10.30.16.114" {
		t.Fatalf("expected pod-dev4 ready on 10.30.16.114, got ready=%v pin=%q msg=%s", d.Ready, xsPinned(d), d.Message)
	}
	if d := find(ds, "job-train4"); !d.Ready || xsPinned(d) != "10.30.16.114" {
		t.Fatalf("expected job-train4 ready on 10.30.16.114, got ready=%v pin=%q msg=%s", d.Ready, xsPinned(d), d.Message)
	}

	// Subcase B: dev4 is now Running on 10.30.16.114 (idle 4 MiB FB, past ReservationGrace,
	// no kueue.x-k8s.io/workload label on Pod, linked via OwnerPodNames).
	// capByK8sAllocation lowers 10.30.16.114 physFree from 8 -> 4; Step 2 must see scheduled=1
	// (missing=0) so it does NOT double-deduct 4 GPUs. A new 4-GPU job must be admitted.
	runningDev4 := PodInfo{
		Namespace: "rise-training", Name: "dev4-pod", NodeName: "10.30.16.114", Phase: "Running", GPUs: 4,
		Created: now.Add(-30 * time.Minute), StartedAt: now.Add(-30 * time.Minute),
	}
	admittedDevWl := devWl
	admittedDevWl.Admitted = true
	admittedDevWl.Check = &CheckState{State: "Ready", PinnedNodes: map[string]string{"main": "10.30.16.114"}}

	ds2 := Plan(xsCfg(), []WorkloadInfo{admittedDevWl, trainWl}, append(running3x8, runningDev4), xsNodeInfos(), s, nil)
	if d := find(ds2, "job-train4"); !d.Ready || xsPinned(d) != "10.30.16.114" {
		t.Fatalf("expected job-train4 to use remaining 4 GPUs on 10.30.16.114 without double-deducting running dev4, got ready=%v pin=%q msg=%s", d.Ready, xsPinned(d), d.Message)
	}
}

func TestUnscheduledPodEdgeCases(t *testing.T) {
	// 10.30.16.111 and 10.30.17.70 are busy; 10.30.16.114 and 10.30.17.241 are both idle (8 GPUs each).
	s := xsSamples(map[string][]float64{
		"10.30.16.111": xsBusy(),
		"10.30.17.70":  xsBusy(),
	})

	// 1) Deleting unscheduled Pod must not reserve GPUs.
	deletingPod := PodInfo{Namespace: "rise-training", Name: "del-pod", Phase: "Pending", GPUs: 8, Deleting: true, Created: now.Add(-5 * time.Minute)}
	ds := Plan(xsCfg(), []WorkloadInfo{xswl("w1", 100, 0, 1, 8)}, []PodInfo{deletingPod}, xsNodeInfos(), s, nil)
	if d := find(ds, "w1"); !d.Ready {
		t.Fatalf("deleting unscheduled pod must not block w1: %s", d.Message)
	}

	// 2) Ready Workload pinned to 10.30.16.114 whose Pod is created (un-gated, NodeName="") must
	//    only reserve 10.30.16.114 via Step 2, NOT also add 8 to unpinnedPool (which would block 10.30.17.241).
	readyWl := xswl("w-ready", 100, -1*time.Minute, 1, 8)
	readyWl.Admitted = true
	readyWl.Check = &CheckState{State: "Ready", PinnedNodes: map[string]string{"main": "10.30.16.114"}}
	readyPod := PodInfo{Namespace: "rise-training", Name: "w-ready-0", WorkloadName: "w-ready", Phase: "Pending", GPUs: 8, Created: now.Add(-10 * time.Second)}
	ds2 := Plan(xsCfg(), []WorkloadInfo{readyWl, xswl("w2", 100, 0, 1, 8)}, []PodInfo{readyPod}, xsNodeInfos(), s, nil)
	if d := find(ds2, "w2"); !d.Ready || xsPinned(d) != "10.30.17.241" {
		t.Fatalf("pinned Ready workload's unscheduled pod must not double-count into unpinnedPool; expected w2 on 10.30.17.241, got ready=%v pin=%q msg=%s", d.Ready, xsPinned(d), d.Message)
	}

	// 3) Non-Kueue un-gated Pending GPU Pod pinned via NodeSelector reserves only that node, not other idle nodes.
	pinnedExtPod := PodInfo{
		Namespace: "phoenix-prod", Name: "infer-1", Phase: "Pending", GPUs: 8,
		NodeSelector: map[string]string{"kubernetes.io/hostname": "10.30.16.114"},
		Created:      now.Add(-30 * time.Second),
	}
	ds3 := Plan(xsCfg(), []WorkloadInfo{xswl("w3", 100, 0, 1, 8)}, []PodInfo{pinnedExtPod}, xsNodeInfos(), s, nil)
	if d := find(ds3, "w3"); !d.Ready || xsPinned(d) != "10.30.17.241" {
		t.Fatalf("node-pinned external pending pod must only reserve 10.30.16.114; expected w3 on 10.30.17.241, got ready=%v pin=%q msg=%s", d.Ready, xsPinned(d), d.Message)
	}

	// 4) Non-Kueue un-gated Pending GPU Pod WITHOUT nodeSelector still conservatively adds to unpinnedPool.
	unpinnedExtPod := PodInfo{Namespace: "phoenix-prod", Name: "infer-2", Phase: "Pending", GPUs: 8, Created: now.Add(-30 * time.Second)}
	sOneIdle := xsSamples(map[string][]float64{
		"10.30.16.111": xsBusy(),
		"10.30.17.70":  xsBusy(),
		"10.30.17.241": xsBusy(),
	})
	ds4 := Plan(xsCfg(), []WorkloadInfo{xswl("w4", 100, 0, 1, 8)}, []PodInfo{unpinnedExtPod}, xsNodeInfos(), sOneIdle, nil)
	if d := find(ds4, "w4"); d.Ready {
		t.Fatalf("unpinned non-Kueue pending GPU pod must conservatively block w4, got ready: %s", d.Message)
	}
}

func TestParseWorkloadOwnerPodNames(t *testing.T) {
	u := &unstructured.Unstructured{Object: map[string]interface{}{
		"metadata": map[string]interface{}{
			"namespace": "rise-training",
			"name":      "pod-rise-dev-123-abc",
			"ownerReferences": []interface{}{
				map[string]interface{}{"apiVersion": "v1", "kind": "Pod", "name": "rise-dev-123"},
				map[string]interface{}{"apiVersion": "batch/v1", "kind": "Job", "name": "ignored-job"},
			},
		},
	}}
	w := parseWorkload(u, "rise-physical-gpu-check", "kubernetes.io/hostname")
	if len(w.OwnerPodNames) != 1 || w.OwnerPodNames[0] != "rise-dev-123" {
		t.Fatalf("expected OwnerPodNames=[rise-dev-123], got %v", w.OwnerPodNames)
	}
}

func xsPinned(d Decision) string {
	for _, u := range d.PodSetUpdates {
		if v := u.NodeSelector["kubernetes.io/hostname"]; v != "" {
			return v
		}
	}
	return ""
}
