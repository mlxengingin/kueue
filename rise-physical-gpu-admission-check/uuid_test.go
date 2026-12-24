package main

import (
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func uuidCfg() Config {
	c := testCfg()
	c.InjectGPUUUID = true
	return c
}

// indexed gives every sample its GPU index (DCGM "gpu" label).
func indexed(s []GPUSample) []GPUSample {
	for i := range s {
		parts := strings.Split(s[i].UUID, "-")
		s[i].Index = parts[len(parts)-1]
	}
	return s
}

func anno(d Decision) string {
	for _, u := range d.PodSetUpdates {
		if v, ok := u.Annotations[UseGPUUUIDAnnotation]; ok {
			return v
		}
	}
	return ""
}

func dgx38UUID(i int) string { return fmt.Sprintf("kb3-a2-nv-dgx38-%d", i) }

// dgx38: GPUs 0-3 busy (offline jobs), 4-7 free; other nodes busy.
func dgx38Half() []GPUSample {
	return indexed(samples(map[string][]float64{
		"kb3-a2-nv-dgx36": busy(), "kb3-a2-nv-dgx37": busy(), "kb3-a2-nv-dgx39": busy(),
		"kb3-a2-nv-dgx38": {70000, 70000, 70000, 70000, 0, 0, 0, 0},
	}))
}

func TestUUIDInjectedForSinglePodOnFreeCards(t *testing.T) {
	ds := Plan(uuidCfg(), []WorkloadInfo{wl("a", 100, 0, 1, 4, nil)}, nil, nodes(), dgx38Half(), nil)
	d := find(ds, "a")
	if !d.Ready || pinned(d) != "kb3-a2-nv-dgx38" {
		t.Fatalf("expected ready on dgx38, got ready=%v pin=%q msg=%s", d.Ready, pinned(d), d.Message)
	}
	want := strings.Join([]string{dgx38UUID(4), dgx38UUID(5), dgx38UUID(6), dgx38UUID(7)}, ",")
	if anno(d) != want {
		t.Fatalf("expected free UUIDs 4-7 %q, got %q", want, anno(d))
	}
	if !strings.Contains(d.Message, "GPU 序号 4,5,6,7") || !strings.Contains(d.Message, "kb3-a2-nv-dgx38") {
		t.Fatalf("message should record node and GPU indexes: %s", d.Message)
	}
}

func TestUUIDDisabledKeepsOldBehaviour(t *testing.T) {
	ds := Plan(testCfg(), []WorkloadInfo{wl("a", 100, 0, 1, 4, nil)}, nil, nodes(), dgx38Half(), nil)
	d := find(ds, "a")
	if !d.Ready || anno(d) != "" {
		t.Fatalf("disabled injection must not write annotation: %+v", d.PodSetUpdates)
	}
}

func TestUUIDSortedByGPUIndexNumerically(t *testing.T) {
	// Samples arrive out of order; indexes 10 would sort before 2 lexically.
	s := []GPUSample{}
	for _, i := range []int{7, 2, 10, 0, 5} {
		s = append(s, GPUSample{Node: "kb3-a2-nv-dgx38", UUID: dgx38UUID(i), Index: fmt.Sprint(i), UsedMB: 0, Time: now})
	}
	ds := Plan(uuidCfg(), []WorkloadInfo{wl("a", 100, 0, 1, 2, nil)}, nil, nodes(), s, nil)
	d := find(ds, "a")
	want := dgx38UUID(0) + "," + dgx38UUID(2)
	if !d.Ready || anno(d) != want {
		t.Fatalf("expected %q, got %q (%s)", want, anno(d), d.Message)
	}
}

func TestUUIDSameRoundNoOverlap(t *testing.T) {
	// dgx38 fully free: two 4-GPU jobs in the same round must get disjoint UUIDs.
	s := indexed(samples(map[string][]float64{"kb3-a2-nv-dgx36": busy(), "kb3-a2-nv-dgx37": busy(), "kb3-a2-nv-dgx39": busy()}))
	ds := Plan(uuidCfg(), []WorkloadInfo{wl("a", 100, -time.Minute, 1, 4, nil), wl("b", 100, 0, 1, 4, nil), wl("c", 100, time.Minute, 1, 1, nil)}, nil, nodes(), s, nil)
	a, b := anno(find(ds, "a")), anno(find(ds, "b"))
	if a != strings.Join([]string{dgx38UUID(0), dgx38UUID(1), dgx38UUID(2), dgx38UUID(3)}, ",") {
		t.Fatalf("a should get 0-3, got %q", a)
	}
	if b != strings.Join([]string{dgx38UUID(4), dgx38UUID(5), dgx38UUID(6), dgx38UUID(7)}, ",") {
		t.Fatalf("b should get 4-7, got %q", b)
	}
	if find(ds, "c").Ready {
		t.Fatalf("c must stay pending, all UUIDs reserved: %s", find(ds, "c").Message)
	}
}

func TestUUIDReleasedWorkloadReservesItsUUIDs(t *testing.T) {
	prev := wl("prev", 100, -time.Minute, 1, 4, nil)
	prev.Admitted = true
	prev.Check = &CheckState{State: "Ready", PinnedNodes: map[string]string{"main": "kb3-a2-nv-dgx38"},
		PinnedUUIDs: map[string]string{"main": strings.Join([]string{dgx38UUID(4), dgx38UUID(5), dgx38UUID(6), dgx38UUID(7)}, ",")}}
	// Prometheus still shows dgx38 4-7 free (pods not created yet).
	s := indexed(samples(map[string][]float64{"kb3-a2-nv-dgx36": busy(), "kb3-a2-nv-dgx37": busy(), "kb3-a2-nv-dgx39": busy()}))
	ds := Plan(uuidCfg(), []WorkloadInfo{prev, wl("next", 100, 0, 1, 4, nil)}, nil, nodes(), s, nil)
	d := find(ds, "next")
	if !d.Ready || pinned(d) != "kb3-a2-nv-dgx38" {
		t.Fatalf("next should fit on dgx38 0-3, got ready=%v pin=%q msg=%s", d.Ready, pinned(d), d.Message)
	}
	if want := strings.Join([]string{dgx38UUID(0), dgx38UUID(1), dgx38UUID(2), dgx38UUID(3)}, ","); anno(d) != want {
		t.Fatalf("expected %q, got %q", want, anno(d))
	}

	// prev scheduled recently (young) and Prometheus not yet showing its memory: still reserved by UUID.
	pod := PodInfo{Namespace: "rise-training", Name: "prev-0", WorkloadName: "prev", NodeName: "kb3-a2-nv-dgx38", Phase: "Running", GPUs: 4,
		Created: now.Add(-time.Minute), StartedAt: now.Add(-time.Minute)}
	ds = Plan(uuidCfg(), []WorkloadInfo{prev, wl("next", 100, 0, 1, 4, nil)}, []PodInfo{pod}, nodes(), s, nil)
	d = find(ds, "next")
	if !d.Ready || anno(d) != strings.Join([]string{dgx38UUID(0), dgx38UUID(1), dgx38UUID(2), dgx38UUID(3)}, ",") {
		t.Fatalf("young scheduled prev must keep its UUIDs reserved without double counting: ready=%v anno=%q msg=%s", d.Ready, anno(d), d.Message)
	}
}

func TestUUIDYoungUnknownPodKeepsNodeLevelDeduction(t *testing.T) {
	// Non-Kueue GPU pod (no UUID info) just scheduled on dgx38 with 4 GPUs; Prometheus shows 4-7 free.
	pod := PodInfo{Namespace: "train", Name: "x", NodeName: "kb3-a2-nv-dgx38", Phase: "Running", GPUs: 4, Created: now.Add(-time.Minute), StartedAt: now.Add(-time.Minute)}
	ds := Plan(uuidCfg(), []WorkloadInfo{wl("a", 100, 0, 1, 4, nil)}, []PodInfo{pod}, nodes(), dgx38Half(), nil)
	if d := find(ds, "a"); d.Ready {
		t.Fatalf("young unknown pod must conservatively block dgx38: %s anno=%s", d.Message, anno(d))
	}
	// dgx38 with 6 free GPUs and a young unknown 4-GPU pod: 6-4=2 remain, a 2-GPU job fits.
	s6 := indexed(samples(map[string][]float64{"kb3-a2-nv-dgx36": busy(), "kb3-a2-nv-dgx37": busy(), "kb3-a2-nv-dgx39": busy(),
		"kb3-a2-nv-dgx38": {70000, 70000, 0, 0, 0, 0, 0, 0}}))
	ds = Plan(uuidCfg(), []WorkloadInfo{wl("b", 100, 0, 1, 2, nil)}, []PodInfo{pod}, nodes(), s6, nil)
	if d := find(ds, "b"); !d.Ready || len(splitUUIDs(anno(d))) != 2 {
		t.Fatalf("2-GPU job should still fit: ready=%v anno=%q msg=%s", d.Ready, anno(d), d.Message)
	}
}

func TestUUIDTemplateAnnotationNotOverwritten(t *testing.T) {
	w := wl("a", 100, 0, 1, 4, nil)
	w.PodSets[0].HasUseGPUUUIDAnnotation = true
	ds := Plan(uuidCfg(), []WorkloadInfo{w}, nil, nodes(), dgx38Half(), nil)
	d := find(ds, "a")
	if !d.Ready || anno(d) != "" || pinned(d) != "kb3-a2-nv-dgx38" {
		t.Fatalf("must not overwrite template annotation: ready=%v updates=%+v", d.Ready, d.PodSetUpdates)
	}
}

func TestUUIDUserNodeSelectorStillGetsAnnotation(t *testing.T) {
	ds := Plan(uuidCfg(), []WorkloadInfo{wl("a", 100, 0, 1, 4, map[string]string{"gpu-node": "kb3-a2-nv-dgx38"})}, nil, nodes(), dgx38Half(), nil)
	d := find(ds, "a")
	if !d.Ready || pinned(d) != "" || len(splitUUIDs(anno(d))) != 4 {
		t.Fatalf("user nodeSelector must be kept and annotation added: %+v", d.PodSetUpdates)
	}
}

func TestUUIDMultiPodPodSetUnchanged(t *testing.T) {
	s := indexed(samples(map[string][]float64{"kb3-a2-nv-dgx36": busy(), "kb3-a2-nv-dgx37": busy()}))
	ds := Plan(uuidCfg(), []WorkloadInfo{wl("m", 100, 0, 2, 8, nil)}, nil, nodes(), s, nil)
	d := find(ds, "m")
	if !d.Ready || len(d.PodSetUpdates) != 0 {
		t.Fatalf("multi-pod PodSet must keep existing behaviour: ready=%v updates=%+v", d.Ready, d.PodSetUpdates)
	}
}

func TestUUIDSamplesWithoutUUIDNotInjected(t *testing.T) {
	s := dgx38Half()
	for i := range s {
		s[i].UUID = ""
	}
	ds := Plan(uuidCfg(), []WorkloadInfo{wl("a", 100, 0, 1, 4, nil)}, nil, nodes(), s, nil)
	if d := find(ds, "a"); d.Ready {
		t.Fatalf("without UUIDs nothing can be injected precisely, must stay pending: %s", d.Message)
	}
}

func TestParseWorkloadUUIDFields(t *testing.T) {
	u := &unstructured.Unstructured{Object: map[string]interface{}{
		"metadata": map[string]interface{}{"name": "w", "namespace": "rise-training"},
		"spec": map[string]interface{}{"podSets": []interface{}{map[string]interface{}{
			"name": "main", "count": int64(1),
			"template": map[string]interface{}{
				"metadata": map[string]interface{}{"annotations": map[string]interface{}{UseGPUUUIDAnnotation: "GPU-x"}},
				"spec":     map[string]interface{}{"containers": []interface{}{map[string]interface{}{"resources": map[string]interface{}{"limits": map[string]interface{}{"nvidia.com/gpu": "2"}}}}},
			},
		}}},
		"status": map[string]interface{}{"admissionChecks": []interface{}{map[string]interface{}{
			"name": "rise-physical-gpu-check", "state": "Ready",
			"podSetUpdates": []interface{}{map[string]interface{}{"name": "main",
				"nodeSelector": map[string]interface{}{"gpu-node": "kb3-a2-nv-dgx38"},
				"annotations":  map[string]interface{}{UseGPUUUIDAnnotation: "GPU-a,GPU-b"}}},
		}}},
	}}
	w := parseWorkload(u, "rise-physical-gpu-check", "gpu-node")
	if !w.PodSets[0].HasUseGPUUUIDAnnotation {
		t.Fatalf("template annotation not detected")
	}
	if w.Check == nil || w.Check.PinnedUUIDs["main"] != "GPU-a,GPU-b" || w.Check.PinnedNodes["main"] != "kb3-a2-nv-dgx38" {
		t.Fatalf("podSetUpdates not parsed: %+v", w.Check)
	}
	p := parsePod(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{UseGPUUUIDAnnotation: "GPU-a, GPU-b"}}})
	if strings.Join(p.UseGPUUUIDs, "|") != "GPU-a|GPU-b" {
		t.Fatalf("pod annotation not parsed: %v", p.UseGPUUUIDs)
	}
}
