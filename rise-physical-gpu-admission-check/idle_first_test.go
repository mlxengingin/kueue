package main

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func waiting(w WorkloadInfo) WorkloadInfo {
	w.QuotaReserved = false
	w.AdmissionReserved = false
	return w
}

func fourBusyOneHalf() []GPUSample {
	half := []float64{70000, 70000, 70000, 70000, 0, 0, 0, 0}
	return samples(map[string][]float64{
		"kb3-a2-nv-dgx36": busy(),
		"kb3-a2-nv-dgx37": busy(),
		"kb3-a2-nv-dgx38": half,
		"kb3-a2-nv-dgx39": busy(),
	})
}

// 8-GPU workload holds quota while only 4 GPUs are free on dgx38, and a 4-GPU
// workload queued behind it can fit: the 8-GPU workload yields (Retry + backoff).
func TestIdleFirstEightYieldsToFour(t *testing.T) {
	big := wl("eight", 5000, 0, 1, 8, nil)
	small := waiting(wl("four", 5000, time.Hour, 1, 4, nil))
	ds := Plan(testCfg(), []WorkloadInfo{big, small}, nil, nodes(), fourBusyOneHalf(), nil)
	d := find(ds, "eight")
	if d.Ready || !d.Retry {
		t.Fatalf("expected Retry, got ready=%v retry=%v msg=%s", d.Ready, d.Retry, d.Message)
	}
	if d.RequeueAfterSeconds != IdleFirstRequeueSeconds || IdleFirstRequeueSeconds <= 0 {
		t.Fatalf("expected backoff %d, got %d", IdleFirstRequeueSeconds, d.RequeueAfterSeconds)
	}
	if !strings.Contains(d.Message, "资源空闲优先") || !strings.Contains(d.Message, "four") {
		t.Fatalf("message should explain yield: %s", d.Message)
	}
	if len(ds) != 1 {
		t.Fatalf("waiting workload without reservation must not get a decision, got %d", len(ds))
	}
}

// Lower-priority 4-GPU workload behind a P0 8-GPU workload may still use idle GPUs
// (order is preserved by Kueue when quota is re-assigned).
func TestIdleFirstLowerPriorityBehindCanUseIdle(t *testing.T) {
	big := wl("eight", 5000, 0, 1, 8, nil)
	small := waiting(wl("four-p1", 4000, -time.Hour, 1, 4, nil))
	d := find(Plan(testCfg(), []WorkloadInfo{big, small}, nil, nodes(), fourBusyOneHalf(), nil), "eight")
	if !d.Retry {
		t.Fatalf("expected Retry, got %+v", d)
	}
}

// A full idle node exists: the 8-GPU workload is admitted immediately.
func TestIdleFirstEightAdmittedWhenNodeFree(t *testing.T) {
	big := wl("eight", 5000, 0, 1, 8, nil)
	small := waiting(wl("four", 5000, time.Hour, 1, 4, nil))
	free := samples(map[string][]float64{
		"kb3-a2-nv-dgx36": busy(),
		"kb3-a2-nv-dgx37": {0, 0, 0, 0, 0, 0, 0, 0},
		"kb3-a2-nv-dgx38": {70000, 70000, 70000, 70000, 0, 0, 0, 0},
		"kb3-a2-nv-dgx39": busy(),
	})
	d := find(Plan(testCfg(), []WorkloadInfo{big, small}, nil, nodes(), free, nil), "eight")
	if !d.Ready || d.Retry {
		t.Fatalf("expected Ready, got ready=%v retry=%v msg=%s", d.Ready, d.Retry, d.Message)
	}
}

// No queued workload can fit (0 free GPUs): stay Pending, keep reservation, no churn.
func TestIdleFirstNoYieldWhenNothingFits(t *testing.T) {
	big := wl("eight", 5000, 0, 1, 8, nil)
	small := waiting(wl("four", 5000, time.Hour, 1, 4, nil))
	none := samples(map[string][]float64{
		"kb3-a2-nv-dgx36": busy(), "kb3-a2-nv-dgx37": busy(), "kb3-a2-nv-dgx38": busy(), "kb3-a2-nv-dgx39": busy(),
	})
	d := find(Plan(testCfg(), []WorkloadInfo{big, small}, nil, nodes(), none, nil), "eight")
	if d.Ready || d.Retry {
		t.Fatalf("expected Pending, got ready=%v retry=%v msg=%s", d.Ready, d.Retry, d.Message)
	}
}

// 4 GPUs free but the only queued workload behind needs 8: nothing can use the idle GPUs, stay Pending.
func TestIdleFirstNoYieldWhenOnlyEightBehind(t *testing.T) {
	big := wl("eight", 5000, 0, 1, 8, nil)
	other := waiting(wl("eight-2", 5000, time.Hour, 1, 8, nil))
	d := find(Plan(testCfg(), []WorkloadInfo{big, other}, nil, nodes(), fourBusyOneHalf(), nil), "eight")
	if d.Retry {
		t.Fatalf("did not expect Retry: %s", d.Message)
	}
}

// A queued 4-GPU workload restricted to a busy node cannot use dgx38's idle GPUs.
func TestIdleFirstRespectsNodeSelector(t *testing.T) {
	big := wl("eight", 5000, 0, 1, 8, nil)
	small := waiting(wl("four-pinned", 5000, time.Hour, 1, 4, map[string]string{"gpu-node": "kb3-a2-nv-dgx36"}))
	d := find(Plan(testCfg(), []WorkloadInfo{big, small}, nil, nodes(), fourBusyOneHalf(), nil), "eight")
	if d.Retry {
		t.Fatalf("did not expect Retry: %s", d.Message)
	}
}

// Queued workload still in backoff is ignored.
func TestIdleFirstIgnoresBackoffWorkload(t *testing.T) {
	big := wl("eight", 5000, 0, 1, 8, nil)
	small := waiting(wl("four", 5000, time.Hour, 1, 4, nil))
	small.RequeueAt = now.Add(time.Minute)
	d := find(Plan(testCfg(), []WorkloadInfo{big, small}, nil, nodes(), fourBusyOneHalf(), nil), "eight")
	if d.Retry {
		t.Fatalf("did not expect Retry: %s", d.Message)
	}
}

// Prometheus failure: fail-closed, never yield.
func TestIdleFirstNoYieldOnPromError(t *testing.T) {
	big := wl("eight", 5000, 0, 1, 8, nil)
	small := waiting(wl("four", 5000, time.Hour, 1, 4, nil))
	d := find(Plan(testCfg(), []WorkloadInfo{big, small}, nil, nodes(), fourBusyOneHalf(), errors.New("prometheus down")), "eight")
	if d.Retry || d.Ready {
		t.Fatalf("expected Pending on prom error")
	}
}
