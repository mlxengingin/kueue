package main

import (
	"errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"strings"
	"testing"
	"time"
)

// Xinshan PRO5000 variants of the 资源空闲优先 scenarios: TKE qGPU (qgpu-core, 100 = 1 GPU),
// node.type=pro5000 affinity, hostname pinning, 512 MiB idle threshold, k8s allocation cap.

// xsWaiting marks a workload as queued behind: no quota reservation, no admission, no check yet.
func xsWaiting(w WorkloadInfo) WorkloadInfo {
	w.QuotaReserved = false
	w.AdmissionReserved = false
	w.Check = nil
	return w
}

func xsIdle() []float64 { return []float64{3, 4, 3, 4, 3, 4, 3, 4} }

// xsFourBusyOneHalf: 10.30.16.114 has 4 idle cards, the other three nodes are fully busy.
func xsFourBusyOneHalf() []GPUSample {
	half := []float64{26175, 26175, 26215, 26215, 3, 4, 3, 4}
	return xsSamples(map[string][]float64{
		"10.30.16.111": xsBusy(),
		"10.30.16.114": half,
		"10.30.17.241": xsBusy(),
		"10.30.17.70":  xsBusy(),
	})
}

func xsAllBusy() []GPUSample {
	return xsSamples(map[string][]float64{
		"10.30.16.111": xsBusy(), "10.30.16.114": xsBusy(), "10.30.17.241": xsBusy(), "10.30.17.70": xsBusy(),
	})
}

// qgpuWorkload builds a Workload parsed by the controller from qgpu-core requests,
// so the GPU demand goes through the Xinshan qgpu-core (100 = 1 GPU) conversion.
func qgpuWorkload(t *testing.T, name string, prio int64, createdOffset time.Duration, count int64, corePerPod string, reserved bool) WorkloadInfo {
	t.Helper()
	u := &unstructured.Unstructured{Object: map[string]interface{}{
		"metadata": map[string]interface{}{
			"name": name, "namespace": "rise-training",
			"creationTimestamp": now.Add(createdOffset).Format(time.RFC3339),
		},
		"spec": map[string]interface{}{
			"active":    true,
			"priority":  prio,
			"queueName": "rise-training",
			"podSets": []interface{}{map[string]interface{}{
				"name": "main", "count": count,
				"template": map[string]interface{}{"spec": map[string]interface{}{
					"affinity": map[string]interface{}{"nodeAffinity": map[string]interface{}{
						"requiredDuringSchedulingIgnoredDuringExecution": map[string]interface{}{
							"nodeSelectorTerms": []interface{}{map[string]interface{}{
								"matchExpressions": []interface{}{map[string]interface{}{
									"key": "node.type", "operator": "In", "values": []interface{}{"pro5000"},
								}},
							}},
						},
					}},
					"containers": []interface{}{map[string]interface{}{
						"name": "trainer",
						"resources": map[string]interface{}{
							"limits":   map[string]interface{}{qgpuCoreResource: corePerPod},
							"requests": map[string]interface{}{qgpuCoreResource: corePerPod},
						},
					}},
				}},
			}},
		},
	}}
	conds := []interface{}{}
	status := map[string]interface{}{}
	if reserved {
		conds = append(conds, map[string]interface{}{"type": "QuotaReserved", "status": "True"})
		status["admission"] = map[string]interface{}{"clusterQueue": "rise-training"}
		status["admissionChecks"] = []interface{}{map[string]interface{}{"name": "rise-physical-gpu-check", "state": "Pending"}}
	}
	status["conditions"] = conds
	u.Object["status"] = status
	return parseWorkload(u, "rise-physical-gpu-check", "kubernetes.io/hostname")
}

// 1. qgpu-core 800 (8 GPUs) holds quota while only 4 cards are idle, queued qgpu-core 400 (4 GPUs) fits: yield.
func TestXinshanIdleFirstEightYieldsToFourQGPU(t *testing.T) {
	big := qgpuWorkload(t, "eight", 5000, 0, 1, "800", true)
	small := qgpuWorkload(t, "four", 5000, time.Hour, 1, "400", false)
	if big.TotalGPUs() != 8 || small.TotalGPUs() != 4 {
		t.Fatalf("qgpu-core must convert to GPUs: big=%d small=%d", big.TotalGPUs(), small.TotalGPUs())
	}
	if small.QuotaReserved || big.Check == nil {
		t.Fatalf("fixture: big=%+v small reserved=%v", big.Check, small.QuotaReserved)
	}
	ds := Plan(xsCfg(), []WorkloadInfo{big, small}, nil, xsNodeInfos(), xsFourBusyOneHalf(), nil)
	d := find(ds, "eight")
	if d.Ready || !d.Retry || d.RequeueAfterSeconds != 30 {
		t.Fatalf("expected Retry/30s, got ready=%v retry=%v after=%d msg=%s", d.Ready, d.Retry, d.RequeueAfterSeconds, d.Message)
	}
	if !strings.Contains(d.Message, "资源空闲优先") || !strings.Contains(d.Message, "four") {
		t.Fatalf("message should explain yield: %s", d.Message)
	}
	if len(ds) != 1 {
		t.Fatalf("queued workload without reservation must not get a decision, got %d", len(ds))
	}
}

// 2. Lower-priority queued 4-GPU workload may still use the idle cards.
func TestXinshanIdleFirstLowerPriorityBehindCanUseIdle(t *testing.T) {
	big := xswl("eight", 5000, 0, 1, 8)
	small := xsWaiting(xswl("four-p1", 4000, -time.Hour, 1, 4))
	if d := find(Plan(xsCfg(), []WorkloadInfo{big, small}, nil, xsNodeInfos(), xsFourBusyOneHalf(), nil), "eight"); !d.Retry {
		t.Fatalf("expected Retry, got %+v", d)
	}
}

// 3. A fully idle node exists: the 8-GPU workload is admitted (pinned by hostname), no yield.
func TestXinshanIdleFirstEightAdmittedWhenNodeFree(t *testing.T) {
	big := xswl("eight", 5000, 0, 1, 8)
	small := xsWaiting(xswl("four", 5000, time.Hour, 1, 4))
	s := xsSamples(map[string][]float64{
		"10.30.16.111": xsBusy(),
		"10.30.17.241": xsIdle(),
		"10.30.16.114": {26175, 26175, 26215, 26215, 3, 4, 3, 4},
		"10.30.17.70":  xsBusy(),
	})
	d := find(Plan(xsCfg(), []WorkloadInfo{big, small}, nil, xsNodeInfos(), s, nil), "eight")
	if !d.Ready || d.Retry || xspinned(d) != "10.30.17.241" {
		t.Fatalf("expected Ready pinned to 10.30.17.241, got ready=%v retry=%v pin=%q msg=%s", d.Ready, d.Retry, xspinned(d), d.Message)
	}
}

// 4. No idle cards at all: stay Pending and keep the reservation.
func TestXinshanIdleFirstNoYieldWhenNothingFits(t *testing.T) {
	big := xswl("eight", 5000, 0, 1, 8)
	small := xsWaiting(xswl("four", 5000, time.Hour, 1, 4))
	d := find(Plan(xsCfg(), []WorkloadInfo{big, small}, nil, xsNodeInfos(), xsAllBusy(), nil), "eight")
	if d.Ready || d.Retry {
		t.Fatalf("expected Pending, got ready=%v retry=%v msg=%s", d.Ready, d.Retry, d.Message)
	}
}

// 5. 4 cards idle but the only queued workload needs 8 on one node: stay Pending.
func TestXinshanIdleFirstNoYieldWhenOnlyEightBehind(t *testing.T) {
	big := xswl("eight", 5000, 0, 1, 8)
	other := xsWaiting(xswl("eight-2", 5000, time.Hour, 1, 8))
	if d := find(Plan(xsCfg(), []WorkloadInfo{big, other}, nil, xsNodeInfos(), xsFourBusyOneHalf(), nil), "eight"); d.Retry {
		t.Fatalf("did not expect Retry: %s", d.Message)
	}
}

// 6. Queued 4-GPU workload pinned by hostname to a busy node cannot use 10.30.16.114's idle cards.
func TestXinshanIdleFirstRespectsHostnameSelector(t *testing.T) {
	big := xswl("eight", 5000, 0, 1, 8)
	small := xsWaiting(xswl("four-pinned", 5000, time.Hour, 1, 4))
	small.PodSets[0].NodeSelector = map[string]string{"kubernetes.io/hostname": "10.30.16.111"}
	if d := find(Plan(xsCfg(), []WorkloadInfo{big, small}, nil, xsNodeInfos(), xsFourBusyOneHalf(), nil), "eight"); d.Retry {
		t.Fatalf("did not expect Retry: %s", d.Message)
	}
	// Same workload pinned to the half-idle node can use them.
	small.PodSets[0].NodeSelector = map[string]string{"kubernetes.io/hostname": "10.30.16.114"}
	if d := find(Plan(xsCfg(), []WorkloadInfo{big, small}, nil, xsNodeInfos(), xsFourBusyOneHalf(), nil), "eight"); !d.Retry {
		t.Fatalf("expected Retry for workload pinned to the idle node: %s", d.Message)
	}
}

// 7. Queued workload still in backoff is ignored.
func TestXinshanIdleFirstIgnoresBackoffWorkload(t *testing.T) {
	big := xswl("eight", 5000, 0, 1, 8)
	small := xsWaiting(xswl("four", 5000, time.Hour, 1, 4))
	small.RequeueAt = now.Add(time.Minute)
	if d := find(Plan(xsCfg(), []WorkloadInfo{big, small}, nil, xsNodeInfos(), xsFourBusyOneHalf(), nil), "eight"); d.Retry {
		t.Fatalf("did not expect Retry: %s", d.Message)
	}
}

// 8. Prometheus failure: fail-closed, never yield.
func TestXinshanIdleFirstNoYieldOnPromError(t *testing.T) {
	big := xswl("eight", 5000, 0, 1, 8)
	small := xsWaiting(xswl("four", 5000, time.Hour, 1, 4))
	d := find(Plan(xsCfg(), []WorkloadInfo{big, small}, nil, xsNodeInfos(), xsFourBusyOneHalf(), errors.New("prometheus down")), "eight")
	if d.Retry || d.Ready {
		t.Fatalf("expected Pending on prom error, got ready=%v retry=%v", d.Ready, d.Retry)
	}
}

// Multi-node: a 2x8 workload holds quota; only one node is fully idle, so it cannot be placed.
// A queued single-node 8-GPU workload fits on that idle node: the 2x8 yields.
func TestXinshanIdleFirstMultiNodeYieldsToSingleNode(t *testing.T) {
	s := xsSamples(map[string][]float64{
		"10.30.16.111": xsBusy(),
		"10.30.16.114": {4, 4, 4, 4, 4, 4, 4, 57577},
		"10.30.17.241": {3, 3, 3, 3, 3, 3, 3, 26000},
	})
	big := xswl("two-by-eight", 5000, 0, 2, 8)
	single := xsWaiting(xswl("one-by-eight", 5000, time.Hour, 1, 8))
	if d := find(Plan(xsCfg(), []WorkloadInfo{big, single}, nil, xsNodeInfos(), s, nil), "two-by-eight"); !d.Retry {
		t.Fatalf("expected 2x8 to yield to single-node 8-GPU job, got ready=%v retry=%v msg=%s", d.Ready, d.Retry, d.Message)
	}
	// A queued 2x8 cannot be placed either (only one full node): no yield.
	other := xsWaiting(xswl("two-by-eight-2", 5000, time.Hour, 2, 8))
	if d := find(Plan(xsCfg(), []WorkloadInfo{big, other}, nil, xsNodeInfos(), s, nil), "two-by-eight"); d.Retry {
		t.Fatalf("did not expect Retry when queued 2x8 cannot be placed: %s", d.Message)
	}
}

// TKE qGPU cap: 10.30.16.114 has 6 physically idle cards (so a queued 4-GPU workload
// would fit by DCGM alone), but 3 of them are still held in Kubernetes by idle
// dev-machine Pods (qgpu-core 100 each): only 3 cards are really usable, so the
// queued 4-GPU workload cannot run and the 8-GPU workload must not yield.
func TestXinshanIdleFirstRespectsK8sAllocationCap(t *testing.T) {
	big := xswl("eight", 5000, 0, 1, 8)
	small := xsWaiting(xswl("four", 5000, time.Hour, 1, 4))
	s := xsSamples(map[string][]float64{
		"10.30.16.111": xsBusy(),
		"10.30.16.114": {26175, 26175, 3, 4, 3, 4, 3, 4},
		"10.30.17.241": xsBusy(),
		"10.30.17.70":  xsBusy(),
	})
	spec := qgpuPodSpec("100")
	var pods []PodInfo
	for i := 0; i < 3; i++ {
		pods = append(pods, PodInfo{Namespace: "rise-training", Name: "dev-" + string(rune('a'+i)), NodeName: "10.30.16.114",
			Phase: "Running", GPUs: podSpecGPUs(&spec), Created: now.Add(-2 * time.Hour), StartedAt: now.Add(-2 * time.Hour)})
	}
	if pods[0].GPUs != 1 {
		t.Fatalf("qgpu-core 100 dev pod should count as 1 GPU, got %d", pods[0].GPUs)
	}
	// The 2 physically busy cards are held by running training Pods as well.
	for i := 0; i < 2; i++ {
		pods = append(pods, PodInfo{Namespace: "rise-training", Name: "train-" + string(rune('a'+i)), NodeName: "10.30.16.114",
			Phase: "Running", GPUs: 1, Created: now.Add(-3 * time.Hour), StartedAt: now.Add(-3 * time.Hour)})
	}
	d := find(Plan(xsCfg(), []WorkloadInfo{big, small}, pods, xsNodeInfos(), s, nil), "eight")
	if d.Retry || d.Ready {
		t.Fatalf("idle cards held by qGPU dev Pods must not trigger a yield, got ready=%v retry=%v msg=%s", d.Ready, d.Retry, d.Message)
	}
	// Without the cap the same cards look free and the yield happens (documents the Xinshan difference).
	cfg := xsCfg()
	cfg.CapByK8sAllocation = false
	if d := find(Plan(cfg, []WorkloadInfo{big, small}, pods, xsNodeInfos(), s, nil), "eight"); !d.Retry {
		t.Fatalf("sanity: without k8s cap the physically idle cards trigger a yield: %s", d.Message)
	}
}

// Workloads of another ClusterQueue are not candidates.
func TestXinshanIdleFirstIgnoresOtherQueue(t *testing.T) {
	big := xswl("eight", 5000, 0, 1, 8)
	small := xsWaiting(xswl("four-other", 5000, time.Hour, 1, 4))
	small.ClusterQueue = "rise-inference"
	if d := find(Plan(xsCfg(), []WorkloadInfo{big, small}, nil, xsNodeInfos(), xsFourBusyOneHalf(), nil), "eight"); d.Retry {
		t.Fatalf("did not expect Retry for a candidate in another queue: %s", d.Message)
	}
}

// parseWorkload reads status.requeueState.requeueAt.
func TestParseWorkloadRequeueAt(t *testing.T) {
	u := wlUnstructured(t, "400")
	ra := now.Add(30 * time.Second)
	u.Object["status"] = map[string]interface{}{"requeueState": map[string]interface{}{"requeueAt": ra.Format(time.RFC3339)}}
	w := parseWorkload(u, "rise-physical-gpu-check", "kubernetes.io/hostname")
	if !w.RequeueAt.Equal(ra) {
		t.Fatalf("requeueAt: got %v want %v", w.RequeueAt, ra)
	}
	if w.PodSets[0].GPUsPerPod != 4 {
		t.Fatalf("qgpu-core 400 should be 4 GPUs, got %d", w.PodSets[0].GPUsPerPod)
	}
}
