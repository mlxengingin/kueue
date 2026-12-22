package main

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

var now = time.Date(2026, 12, 21, 6, 0, 0, 0, time.UTC)

func testCfg() Config {
	return Config{CheckName: "rise-physical-gpu-check", NodeLabelKey: "gpu-node", FreeFBMiB: 1.0, ReservationGrace: 10 * time.Minute, MaxMetricAge: 5 * time.Minute, Now: now}
}

var nodeNames = []string{"kb3-a2-nv-dgx36", "kb3-a2-nv-dgx37", "kb3-a2-nv-dgx38", "kb3-a2-nv-dgx39"}

func nodes() []NodeInfo {
	var out []NodeInfo
	for _, n := range nodeNames {
		out = append(out, NodeInfo{Name: n, Labels: map[string]string{"gpu-node": n, "gpu": "h800", "kubernetes.io/hostname": n}, Ready: true})
	}
	out = append(out, NodeInfo{Name: "k8s-m-node1", Labels: map[string]string{"node": "control-plane"}, Ready: true,
		Taints: []Taint{{Key: "node-role.kubernetes.io/control-plane", Effect: "NoSchedule"}}})
	return out
}

// samples: used[node] is per-GPU framebuffer usage; default 8 GPUs.
func samples(used map[string][]float64) []GPUSample {
	var out []GPUSample
	for _, n := range nodeNames {
		u, ok := used[n]
		if !ok {
			u = []float64{0, 0, 0, 0, 0, 0, 0, 0}
		}
		for i, v := range u {
			out = append(out, GPUSample{Node: n, UUID: fmt.Sprintf("%s-%d", n, i), UsedMB: v, Time: now.Add(-30 * time.Second)})
		}
	}
	return out
}

func busy() []float64 { return []float64{70000, 70000, 70000, 70000, 70000, 70000, 70000, 70000} }

func wl(name string, prio int32, createdOffset time.Duration, count, gpus int, selector map[string]string) WorkloadInfo {
	return WorkloadInfo{
		Namespace: "rise-training", Name: name, Created: now.Add(createdOffset), Priority: prio,
		Active: true, QuotaReserved: true, AdmissionReserved: true, ClusterQueue: "rise-training",
		PodSets: []PodSetInfo{{Name: "main", Count: count, GPUsPerPod: gpus, NodeSelector: selector,
			AffinityTerms: [][]LabelRequirement{{{Key: "gpu", Operator: "In", Values: []string{"h800"}}}}}},
		Check: &CheckState{State: "Pending"},
	}
}

func find(ds []Decision, name string) Decision {
	for _, d := range ds {
		if d.Workload.Name == name {
			return d
		}
	}
	return Decision{}
}

func pinned(d Decision) string {
	for _, u := range d.PodSetUpdates {
		if v, ok := u.NodeSelector["gpu-node"]; ok {
			return v
		}
	}
	return ""
}

func TestNoFreeGPUStaysPendingWithReason(t *testing.T) {
	s := samples(map[string][]float64{"kb3-a2-nv-dgx36": busy(), "kb3-a2-nv-dgx37": busy(), "kb3-a2-nv-dgx38": busy(), "kb3-a2-nv-dgx39": busy()})
	ds := Plan(testCfg(), []WorkloadInfo{wl("a", 5000, 0, 1, 8, nil)}, nil, nodes(), s, nil)
	d := find(ds, "a")
	if d.Ready {
		t.Fatalf("expected pending, got ready: %s", d.Message)
	}
	want := "等待物理空闲 GPU：需 1×8 卡，当前各节点物理空闲 kb3-a2-nv-dgx36=0, kb3-a2-nv-dgx37=0, kb3-a2-nv-dgx38=0, kb3-a2-nv-dgx39=0"
	if d.Message != want {
		t.Fatalf("message mismatch:\n got %q\nwant %q", d.Message, want)
	}
}

func TestSingleNodePinnedToFreeNode(t *testing.T) {
	s := samples(map[string][]float64{"kb3-a2-nv-dgx36": busy(), "kb3-a2-nv-dgx37": busy(), "kb3-a2-nv-dgx39": busy()})
	ds := Plan(testCfg(), []WorkloadInfo{wl("a", 100, 0, 1, 8, nil)}, nil, nodes(), s, nil)
	d := find(ds, "a")
	if !d.Ready {
		t.Fatalf("expected ready, got: %s", d.Message)
	}
	if pinned(d) != "kb3-a2-nv-dgx38" {
		t.Fatalf("expected pin to dgx38, got %q (%+v)", pinned(d), d.PodSetUpdates)
	}
}

func TestPrefersFullyIdleNode(t *testing.T) {
	// dgx36 has 4 free GPUs (partially used by offline jobs), dgx39 is fully idle.
	partial := []float64{0, 0, 0, 0, 5000, 5000, 5000, 5000}
	s := samples(map[string][]float64{"kb3-a2-nv-dgx36": partial, "kb3-a2-nv-dgx37": busy(), "kb3-a2-nv-dgx38": busy()})
	ds := Plan(testCfg(), []WorkloadInfo{wl("a", 100, 0, 1, 4, nil)}, nil, nodes(), s, nil)
	d := find(ds, "a")
	if !d.Ready || pinned(d) != "kb3-a2-nv-dgx39" {
		t.Fatalf("expected ready pinned to fully idle dgx39, got ready=%v pin=%q msg=%s", d.Ready, pinned(d), d.Message)
	}
	// A 8-GPU job cannot fit on the partially free dgx36.
	ds = Plan(testCfg(), []WorkloadInfo{wl("b", 100, 0, 1, 8, nil)}, nil, nodes(), samples(map[string][]float64{"kb3-a2-nv-dgx36": partial, "kb3-a2-nv-dgx37": busy(), "kb3-a2-nv-dgx38": busy(), "kb3-a2-nv-dgx39": busy()}), nil)
	if find(ds, "b").Ready {
		t.Fatalf("8-GPU job must not fit on node with 4 free GPUs")
	}
}

func TestHighPriorityWinsOnlyFreeNodeInSameRound(t *testing.T) {
	s := samples(map[string][]float64{"kb3-a2-nv-dgx36": busy(), "kb3-a2-nv-dgx37": busy(), "kb3-a2-nv-dgx38": busy()})
	low := wl("low-p5", 100, -time.Hour, 1, 8, nil) // older but lower priority
	high := wl("high-p0", 5000, 0, 1, 8, nil)
	ds := Plan(testCfg(), []WorkloadInfo{low, high}, nil, nodes(), s, nil)
	if len(ds) != 2 || ds[0].Workload.Name != "high-p0" {
		t.Fatalf("expected high priority evaluated first, got %+v", ds)
	}
	if d := find(ds, "high-p0"); !d.Ready || pinned(d) != "kb3-a2-nv-dgx39" {
		t.Fatalf("P0 should get dgx39, got ready=%v pin=%q msg=%s", d.Ready, pinned(d), d.Message)
	}
	if d := find(ds, "low-p5"); d.Ready {
		t.Fatalf("P5 must stay pending, node already reserved by P0: %s", d.Message)
	}
	// Same priority: FIFO by creation time.
	a := wl("older", 100, -time.Hour, 1, 8, nil)
	b := wl("newer", 100, 0, 1, 8, nil)
	ds = Plan(testCfg(), []WorkloadInfo{b, a}, nil, nodes(), s, nil)
	if !find(ds, "older").Ready || find(ds, "newer").Ready {
		t.Fatalf("FIFO violated: older=%v newer=%v", find(ds, "older").Ready, find(ds, "newer").Ready)
	}
}

func TestSameRoundTwoEightGPUJobsDoNotShareNode(t *testing.T) {
	s := samples(map[string][]float64{"kb3-a2-nv-dgx36": busy(), "kb3-a2-nv-dgx37": busy()})
	ds := Plan(testCfg(), []WorkloadInfo{wl("a", 100, -time.Minute, 1, 8, nil), wl("b", 100, 0, 1, 8, nil), wl("c", 100, time.Minute, 1, 8, nil)}, nil, nodes(), s, nil)
	if pinned(find(ds, "a")) == pinned(find(ds, "b")) || !find(ds, "a").Ready || !find(ds, "b").Ready {
		t.Fatalf("a and b should get different nodes: %q %q", pinned(find(ds, "a")), pinned(find(ds, "b")))
	}
	if find(ds, "c").Ready {
		t.Fatalf("third 8-GPU job must stay pending")
	}
}

func TestRespectsUserSpecifiedNode(t *testing.T) {
	// dgx38 is free, but user pinned to dgx37 which is busy -> stay pending, never move elsewhere.
	s := samples(map[string][]float64{"kb3-a2-nv-dgx36": busy(), "kb3-a2-nv-dgx37": busy(), "kb3-a2-nv-dgx39": busy()})
	ds := Plan(testCfg(), []WorkloadInfo{wl("a", 100, 0, 1, 4, map[string]string{"gpu-node": "kb3-a2-nv-dgx37"})}, nil, nodes(), s, nil)
	d := find(ds, "a")
	if d.Ready {
		t.Fatalf("user-specified busy node must keep workload pending: %s", d.Message)
	}
	if !strings.Contains(d.Message, "kb3-a2-nv-dgx37=0") || strings.Contains(d.Message, "dgx38") {
		t.Fatalf("message should only mention the specified node: %s", d.Message)
	}
	// Specified node free -> ready, and no nodeSelector injection (existing key must not be modified).
	ds = Plan(testCfg(), []WorkloadInfo{wl("b", 100, 0, 1, 4, map[string]string{"gpu-node": "kb3-a2-nv-dgx38"})}, nil, nodes(), s, nil)
	d = find(ds, "b")
	if !d.Ready {
		t.Fatalf("expected ready on specified free node: %s", d.Message)
	}
	if len(d.PodSetUpdates) != 0 {
		t.Fatalf("must not inject nodeSelector when user already set gpu-node: %+v", d.PodSetUpdates)
	}
}

func TestZeroGPUWorkloadReady(t *testing.T) {
	s := samples(map[string][]float64{"kb3-a2-nv-dgx36": busy(), "kb3-a2-nv-dgx37": busy(), "kb3-a2-nv-dgx38": busy(), "kb3-a2-nv-dgx39": busy()})
	ds := Plan(testCfg(), []WorkloadInfo{wl("cpu", 100, 0, 1, 0, nil)}, nil, nodes(), s, errors.New("prometheus down"))
	if d := find(ds, "cpu"); !d.Ready {
		t.Fatalf("0-GPU workload should be ready even if prometheus fails: %s", d.Message)
	}
}

func TestPrometheusFailureFailClosed(t *testing.T) {
	ds := Plan(testCfg(), []WorkloadInfo{wl("a", 5000, 0, 1, 1, nil)}, nil, nodes(), nil, errors.New("connection refused"))
	d := find(ds, "a")
	if d.Ready || !strings.Contains(d.Message, "fail-closed") {
		t.Fatalf("expected fail-closed pending, got ready=%v msg=%s", d.Ready, d.Message)
	}
	// Empty metric result is also fail-closed.
	ds = Plan(testCfg(), []WorkloadInfo{wl("b", 5000, 0, 1, 1, nil)}, nil, nodes(), nil, nil)
	if d := find(ds, "b"); d.Ready {
		t.Fatalf("empty prometheus result must not admit GPU workload")
	}
}

func TestRecentlyReleasedWorkloadReservesNode(t *testing.T) {
	// Workload "prev" was marked Ready and pinned to dgx39, but its pods do not exist yet;
	// Prometheus still shows dgx39 fully free. A new workload must not get dgx39.
	prev := wl("prev", 100, -time.Minute, 1, 8, nil)
	prev.Check = &CheckState{State: "Ready", PinnedNodes: map[string]string{"main": "kb3-a2-nv-dgx39"}}
	prev.Admitted = true
	s := samples(map[string][]float64{"kb3-a2-nv-dgx36": busy(), "kb3-a2-nv-dgx37": busy(), "kb3-a2-nv-dgx38": busy()})
	ds := Plan(testCfg(), []WorkloadInfo{prev, wl("next", 100, 0, 1, 8, nil)}, nil, nodes(), s, nil)
	if d := find(ds, "next"); d.Ready {
		t.Fatalf("dgx39 is reserved by prev, next must stay pending: %s", d.Message)
	}
	// Once prev's pod is scheduled on dgx39 and has been running and visible for a while, the
	// reservation comes from Prometheus itself (busy), not double counted.
	pod := PodInfo{Namespace: "rise-training", Name: "prev-0", WorkloadName: "prev", NodeName: "kb3-a2-nv-dgx39", Phase: "Running", GPUs: 8,
		Created: now.Add(-time.Hour), StartedAt: now.Add(-time.Hour)}
	s2 := samples(map[string][]float64{"kb3-a2-nv-dgx36": busy(), "kb3-a2-nv-dgx37": busy(), "kb3-a2-nv-dgx39": busy()})
	ds = Plan(testCfg(), []WorkloadInfo{prev, wl("next", 100, 0, 1, 8, nil)}, []PodInfo{pod}, nodes(), s2, nil)
	if d := find(ds, "next"); !d.Ready || pinned(d) != "kb3-a2-nv-dgx38" {
		t.Fatalf("expected next on dgx38, got ready=%v pin=%q msg=%s", d.Ready, pinned(d), d.Message)
	}
}

func TestYoungScheduledPodReservesGPUs(t *testing.T) {
	// Non-Kueue GPU pod just scheduled on dgx38 (started 1 min ago), Prometheus not yet showing memory.
	pod := PodInfo{Namespace: "train", Name: "x", NodeName: "kb3-a2-nv-dgx38", Phase: "Running", GPUs: 8, Created: now.Add(-time.Minute), StartedAt: now.Add(-time.Minute)}
	s := samples(map[string][]float64{"kb3-a2-nv-dgx36": busy(), "kb3-a2-nv-dgx37": busy(), "kb3-a2-nv-dgx39": busy()})
	ds := Plan(testCfg(), []WorkloadInfo{wl("a", 100, 0, 1, 8, nil)}, []PodInfo{pod}, nodes(), s, nil)
	if d := find(ds, "a"); d.Ready {
		t.Fatalf("young pod on dgx38 should reserve it: %s", d.Message)
	}
}

func TestMultiNodeWorkload(t *testing.T) {
	s := samples(map[string][]float64{"kb3-a2-nv-dgx36": busy(), "kb3-a2-nv-dgx37": busy()})
	ds := Plan(testCfg(), []WorkloadInfo{wl("m", 100, 0, 2, 8, nil)}, nil, nodes(), s, nil)
	d := find(ds, "m")
	if !d.Ready || len(d.PodSetUpdates) != 0 {
		t.Fatalf("2-node job should be ready without pinning, got ready=%v updates=%+v msg=%s", d.Ready, d.PodSetUpdates, d.Message)
	}
	ds = Plan(testCfg(), []WorkloadInfo{wl("m3", 100, 0, 3, 8, nil)}, nil, nodes(), s, nil)
	if d := find(ds, "m3"); d.Ready || !strings.Contains(d.Message, "等待物理空闲 GPU") {
		t.Fatalf("3-node job should stay pending, got ready=%v msg=%s", d.Ready, d.Message)
	}
}

func TestIgnoresWorkloadsWithoutCheckOrNotReserved(t *testing.T) {
	a := wl("nocheck", 100, 0, 1, 1, nil)
	a.Check = nil
	b := wl("noquota", 100, 0, 1, 1, nil)
	b.QuotaReserved = false
	ds := Plan(testCfg(), []WorkloadInfo{a, b}, nil, nodes(), samples(nil), nil)
	if len(ds) != 0 {
		t.Fatalf("expected no decisions, got %d", len(ds))
	}
}

func TestPlanQueueRankOrdering(t *testing.T) {
	// Only 4 free GPUs on dgx36 (all other nodes busy), so only one 4-GPU workload can be admitted.
	samp := samples(map[string][]float64{
		"kb3-a2-nv-dgx36": {0, 0, 0, 0, 70000, 70000, 70000, 70000},
		"kb3-a2-nv-dgx37": busy(),
		"kb3-a2-nv-dgx38": busy(),
		"kb3-a2-nv-dgx39": busy(),
	})

	unrankedEarly := wl("unranked-early", 5000, 0, 1, 4, nil)
	rank2Mid := wl("rank2-mid", 5000, time.Minute, 1, 4, nil)
	rank2Mid.HasQueueRank = true
	rank2Mid.QueueRank = 2
	rank1Late := wl("rank1-late", 5000, 2*time.Minute, 1, 4, nil)
	rank1Late.HasQueueRank = true
	rank1Late.QueueRank = 1

	decisions := Plan(testCfg(), []WorkloadInfo{unrankedEarly, rank2Mid, rank1Late}, nil, nodes(), samp, nil)
	if len(decisions) != 3 {
		t.Fatalf("expected 3 decisions, got %d", len(decisions))
	}
	if decisions[0].Workload.Name != "rank1-late" || !decisions[0].Ready {
		t.Fatalf("expected rank1-late admitted first, got %+v", decisions[0])
	}
	if decisions[1].Workload.Name != "rank2-mid" || decisions[1].Ready {
		t.Fatalf("expected rank2-mid second and pending, got %+v", decisions[1])
	}
	if decisions[2].Workload.Name != "unranked-early" || decisions[2].Ready {
		t.Fatalf("expected unranked-early third and pending, got %+v", decisions[2])
	}

	// Higher priority still beats lower priority with rank 1.
	lowPrioRank1 := wl("low-prio-rank1", 1000, 0, 1, 4, nil)
	lowPrioRank1.HasQueueRank = true
	lowPrioRank1.QueueRank = 1
	highPrioUnranked := wl("high-prio-unranked", 5000, 5*time.Minute, 1, 4, nil)

	decisions2 := Plan(testCfg(), []WorkloadInfo{lowPrioRank1, highPrioUnranked}, nil, nodes(), samp, nil)
	if decisions2[0].Workload.Name != "high-prio-unranked" || !decisions2[0].Ready {
		t.Fatalf("expected high-prio-unranked to beat low-prio-rank1, got %+v", decisions2[0])
	}
}

func TestParseQueueRank(t *testing.T) {
	cases := []struct {
		val  string
		want int
		ok   bool
	}{
		{"1", 1, true},
		{" 42 ", 42, true},
		{"", 0, false},
		{"0", 0, false},
		{"-1", 0, false},
		{"abc", 0, false},
	}
	for _, tc := range cases {
		got, ok := parseQueueRank(map[string]string{QueueRankAnnotation: tc.val})
		if got != tc.want || ok != tc.ok {
			t.Fatalf("parseQueueRank(%q) = (%d, %v), want (%d, %v)", tc.val, got, ok, tc.want, tc.ok)
		}
	}
}
