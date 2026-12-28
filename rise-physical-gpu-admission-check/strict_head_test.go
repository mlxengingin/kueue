package main

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func strictWL(name string, prio int32, age time.Duration, nodes, gpus int, approvedAt time.Time) WorkloadInfo {
	w := wl(name, prio, age, nodes, gpus, nil)
	w.StrictHeadOfLine = true
	w.StrictHeadOfLineAt = approvedAt
	return w
}

// 1. 8-GPU approved strict-head-of-line Workload waits in Pending (NOT Retry) when only 4 GPUs are free,
// even when a 4-GPU normal workload is queued behind it.
func TestStrictHeadOfLineWaitsPendingNoYield(t *testing.T) {
	big := strictWL("eight-strict", 1000, 0, 1, 8, now.Add(-5*time.Minute))
	small := waiting(wl("four-normal", 5000, time.Hour, 1, 4, nil))

	decs := Plan(testCfg(), []WorkloadInfo{big, small}, nil, nodes(), fourBusyOneHalf(), nil)
	d := find(decs, "eight-strict")
	if d.Ready {
		t.Fatalf("expected Pending when only 4 GPUs are free, got Ready")
	}
	if d.Retry {
		t.Fatalf("strict-head-of-line workload must NOT yield via Retry, got message: %s", d.Message)
	}
	if !strings.Contains(d.Message, "管理员已审批独占排头") || !strings.Contains(d.Message, "1×8 卡") {
		t.Fatalf("unexpected message: %s", d.Message)
	}
}

// 2. A 4-GPU normal Workload returns Retry (blocked from cutting in line) even though 4 GPUs are physically free.
func TestStrictHeadOfLineBlocksNormalWorkloadFromCuttingInLine(t *testing.T) {
	big := waiting(strictWL("eight-strict", 1000, 0, 1, 8, now.Add(-5*time.Minute)))
	small := wl("four-normal", 5000, time.Hour, 1, 4, nil) // holds quota reservation

	decs := Plan(testCfg(), []WorkloadInfo{big, small}, nil, nodes(), fourBusyOneHalf(), nil)
	d := find(decs, "four-normal")
	if d.Ready {
		t.Fatalf("normal 4-GPU workload must be blocked while strict head is waiting, got Ready")
	}
	if !d.Retry || d.RequeueAfterSeconds != StrictHeadBlockedRequeueSeconds {
		t.Fatalf("expected Retry(%ds) for normal workload, got retry=%v requeue=%d msg=%s",
			StrictHeadBlockedRequeueSeconds, d.Retry, d.RequeueAfterSeconds, d.Message)
	}
	if !strings.Contains(d.Message, "eight-strict") || !strings.Contains(d.Message, "暂不允许插队") {
		t.Fatalf("unexpected block message: %s", d.Message)
	}
}

// 3. Once 8 GPUs become free, strict head becomes Ready; once it is Admitted=True, normal 4-GPU workload resumes normal admission.
func TestStrictHeadOfLineAdmitsWhenReadyThenNormalResumes(t *testing.T) {
	// dgx36, dgx37, dgx38 are busy; dgx39 has all 8 GPUs free; dgx38 has 4 GPUs free.
	mkSample := func(n string, idx int, used float64) GPUSample {
		return GPUSample{Node: n, UUID: fmt.Sprintf("GPU-%s-%d", n, idx), Index: fmt.Sprintf("%d", idx), UsedMB: used, Time: now}
	}
	var s []GPUSample
	for _, n := range []string{"kb3-a2-nv-dgx36", "kb3-a2-nv-dgx37"} {
		for i := 0; i < 8; i++ {
			s = append(s, mkSample(n, i, 40000))
		}
	}
	for i := 0; i < 8; i++ {
		used := 0.0
		if i < 4 {
			used = 40000
		}
		s = append(s, mkSample("kb3-a2-nv-dgx38", i, used))
	}
	for i := 0; i < 8; i++ {
		s = append(s, mkSample("kb3-a2-nv-dgx39", i, 0))
	}

	// Step A: strict head is still waiting (not Admitted) -> strict head gets Ready, normal stays blocked (Retry)
	big := strictWL("eight-strict", 1000, 0, 1, 8, now.Add(-5*time.Minute))
	small := wl("four-normal", 5000, time.Hour, 1, 4, nil)
	decs := Plan(testCfg(), []WorkloadInfo{big, small}, nil, nodes(), s, nil)
	dBig := find(decs, "eight-strict")
	if !dBig.Ready {
		t.Fatalf("expected strict head to become Ready when 8 GPUs are free, got: %s", dBig.Message)
	}
	dSmall := find(decs, "four-normal")
	if dSmall.Ready || !dSmall.Retry {
		t.Fatalf("expected normal workload to wait until strict head is Admitted, got ready=%v retry=%v", dSmall.Ready, dSmall.Retry)
	}

	// Step B: strict head is now Admitted=True -> normal 4-GPU workload resumes normal admission on dgx38
	bigAdmitted := big
	bigAdmitted.Admitted = true
	bigAdmitted.Check = &CheckState{
		State:       "Ready",
		PinnedNodes: map[string]string{"main": "kb3-a2-nv-dgx39"},
	}
	decs2 := Plan(testCfg(), []WorkloadInfo{bigAdmitted, small}, nil, nodes(), s, nil)
	dSmall2 := find(decs2, "four-normal")
	if !dSmall2.Ready {
		t.Fatalf("expected normal 4-GPU workload to be Ready after strict head is Admitted, got: %s", dSmall2.Message)
	}
}

// 4. Multiple approved workloads serialize by strict-head-of-line-at (earliest first).
func TestStrictHeadOfLineMultipleSerializeByApprovedAt(t *testing.T) {
	earlier := strictWL("strict-earlier", 1000, 0, 1, 8, now.Add(-10*time.Minute))
	later := strictWL("strict-later", 5000, time.Hour, 1, 4, now.Add(-2*time.Minute))

	decs := Plan(testCfg(), []WorkloadInfo{later, earlier}, nil, nodes(), fourBusyOneHalf(), nil)
	dEarlier := find(decs, "strict-earlier")
	if dEarlier.Ready || dEarlier.Retry {
		t.Fatalf("earlier strict head should stay Pending, got ready=%v retry=%v msg=%s", dEarlier.Ready, dEarlier.Retry, dEarlier.Message)
	}
	dLater := find(decs, "strict-later")
	if dLater.Ready || !dLater.Retry {
		t.Fatalf("later strict workload must be blocked by earlier strict head, got ready=%v retry=%v msg=%s", dLater.Ready, dLater.Retry, dLater.Message)
	}
	if !strings.Contains(dLater.Message, "strict-earlier") {
		t.Fatalf("expected block message to name strict-earlier, got: %s", dLater.Message)
	}
}

// 5. 0-GPU workloads are neither blocked nor act as strict head.
func TestStrictHeadOfLineIgnoresZeroGPUWorkloads(t *testing.T) {
	big := strictWL("eight-strict", 1000, 0, 1, 8, now.Add(-5*time.Minute))
	zero := wl("zero-gpu", 1000, 0, 1, 0, nil)

	decs := Plan(testCfg(), []WorkloadInfo{big, zero}, nil, nodes(), fourBusyOneHalf(), nil)
	dZero := find(decs, "zero-gpu")
	if !dZero.Ready {
		t.Fatalf("0-GPU workload should pass immediately even with strict head waiting, got: %s", dZero.Message)
	}
}

// 6. parseWorkload reads rise.phoenix/strict-head-of-line annotations.
func TestParseWorkloadStrictHeadAnnotations(t *testing.T) {
	ts := "2026-12-28T11:30:00Z"
	u := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"metadata": map[string]interface{}{
				"namespace": "rise-training",
				"name":      "job-test",
				"annotations": map[string]interface{}{
					StrictHeadOfLineAnnotation:   "true",
					StrictHeadOfLineAtAnnotation: ts,
				},
			},
		},
	}
	w := parseWorkload(u, "physical-idle-gpu", "gpu-node")
	if !w.StrictHeadOfLine {
		t.Fatalf("expected StrictHeadOfLine=true")
	}
	if w.StrictHeadOfLineAt.Format(time.RFC3339) != ts {
		t.Fatalf("expected StrictHeadOfLineAt=%s, got %s", ts, w.StrictHeadOfLineAt.Format(time.RFC3339))
	}
}
