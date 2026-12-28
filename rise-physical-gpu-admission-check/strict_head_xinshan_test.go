package main

import (
	"strings"
	"testing"
	"time"
)

// Xinshan PRO5000 (TKE qGPU, qgpu-core 100 = 1 GPU, k8s allocation cap) variants of the
// strict head-of-line (独占排头 / 禁止插队) scenarios ported from rise/hongkong-h800 d284362c5.

func xsStrict(w WorkloadInfo, approvedAt time.Time) WorkloadInfo {
	w.StrictHeadOfLine = true
	w.StrictHeadOfLineAt = approvedAt
	return w
}

// 1. Approved qgpu-core 800 (8 GPU) strict head holds quota while only 4 cards are idle and a
// queued qgpu-core 400 (4 GPU) would fit: it must NOT yield via Retry (unlike 资源空闲优先).
func TestXinshanStrictHeadQGPUDoesNotYield(t *testing.T) {
	big := xsStrict(qgpuWorkload(t, "eight-strict", 5000, 0, 1, "800", true), now.Add(-5*time.Minute))
	small := xsWaiting(qgpuWorkload(t, "four", 5000, time.Hour, 1, "400", false))
	if big.TotalGPUs() != 8 || small.TotalGPUs() != 4 {
		t.Fatalf("qgpu-core must convert to GPUs: big=%d small=%d", big.TotalGPUs(), small.TotalGPUs())
	}
	d := find(Plan(xsCfg(), []WorkloadInfo{big, small}, nil, xsNodeInfos(), xsFourBusyOneHalf(), nil), "eight-strict")
	if d.Ready || d.Retry {
		t.Fatalf("strict head must stay Pending without yielding, got ready=%v retry=%v msg=%s", d.Ready, d.Retry, d.Message)
	}
	if !strings.Contains(d.Message, "管理员已审批独占排头") || !strings.Contains(d.Message, "1×8 卡") {
		t.Fatalf("unexpected message: %s", d.Message)
	}
	// Sanity: the same 8-GPU workload without the approval yields to the queued 4-GPU workload.
	plain := qgpuWorkload(t, "eight-strict", 5000, 0, 1, "800", true)
	if d := find(Plan(xsCfg(), []WorkloadInfo{plain, small}, nil, xsNodeInfos(), xsFourBusyOneHalf(), nil), "eight-strict"); !d.Retry {
		t.Fatalf("sanity: without approval the 8-GPU workload should yield: %s", d.Message)
	}
}

// 2. A qgpu-core 400 (4 GPU) workload that already holds quota is blocked (Retry 15s) while the
// approved strict head waits, even though 4 cards are idle on 10.30.16.114.
func TestXinshanStrictHeadQGPUBlocksCuttingInLine(t *testing.T) {
	big := xsWaiting(xsStrict(qgpuWorkload(t, "eight-strict", 1000, 0, 1, "800", true), now.Add(-5*time.Minute)))
	small := qgpuWorkload(t, "four", 5000, time.Hour, 1, "400", true)
	ds := Plan(xsCfg(), []WorkloadInfo{big, small}, nil, xsNodeInfos(), xsFourBusyOneHalf(), nil)
	d := find(ds, "four")
	if d.Ready || !d.Retry || d.RequeueAfterSeconds != StrictHeadBlockedRequeueSeconds {
		t.Fatalf("expected 4-GPU workload blocked with Retry(%ds), got ready=%v retry=%v after=%d msg=%s",
			StrictHeadBlockedRequeueSeconds, d.Ready, d.Retry, d.RequeueAfterSeconds, d.Message)
	}
	if !strings.Contains(d.Message, "eight-strict") || !strings.Contains(d.Message, "暂不允许插队") {
		t.Fatalf("unexpected block message: %s", d.Message)
	}
}

// 3. TKE qGPU allocation cap: one node is physically fully idle, but idle dev-machine Pods
// (qgpu-core 100 each) still hold 2 of its cards in Kubernetes, so only 6 are usable and the
// strict head (8 GPU) must keep waiting; once the dev Pods are gone it is admitted.
func TestXinshanStrictHeadRespectsK8sAllocationCap(t *testing.T) {
	big := xsStrict(xswl("eight-strict", 5000, 0, 1, 8), now.Add(-5*time.Minute))
	s := xsSamples(map[string][]float64{
		"10.30.16.111": xsBusy(),
		"10.30.16.114": xsIdle(),
		"10.30.17.241": xsBusy(),
		"10.30.17.70":  xsBusy(),
	})
	spec := qgpuPodSpec("100")
	var pods []PodInfo
	for i := 0; i < 2; i++ {
		pods = append(pods, PodInfo{Namespace: "rise-training", Name: "dev-" + string(rune('a'+i)), NodeName: "10.30.16.114",
			Phase: "Running", GPUs: podSpecGPUs(&spec), Created: now.Add(-2 * time.Hour), StartedAt: now.Add(-2 * time.Hour)})
	}
	d := find(Plan(xsCfg(), []WorkloadInfo{big}, pods, xsNodeInfos(), s, nil), "eight-strict")
	if d.Ready || d.Retry {
		t.Fatalf("cards held by qGPU dev Pods must keep the strict head Pending, got ready=%v retry=%v msg=%s", d.Ready, d.Retry, d.Message)
	}
	cfg := xsCfg()
	cfg.CapByK8sAllocation = false
	if d := find(Plan(cfg, []WorkloadInfo{big}, pods, xsNodeInfos(), s, nil), "eight-strict"); !d.Ready {
		t.Fatalf("sanity: without k8s cap the physically idle node admits the strict head: %s", d.Message)
	}
	if d := find(Plan(xsCfg(), []WorkloadInfo{big}, nil, xsNodeInfos(), s, nil), "eight-strict"); !d.Ready || xspinned(d) != "10.30.16.114" {
		t.Fatalf("expected strict head Ready pinned to 10.30.16.114 once dev Pods are gone, got ready=%v pin=%q msg=%s", d.Ready, xspinned(d), d.Message)
	}
}
