package main

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

// ---------- Input model (decoupled from Kubernetes objects for testability) ----------

// NodeInfo describes a Kubernetes node relevant for GPU placement.
type NodeInfo struct {
	Name          string
	Labels        map[string]string
	Ready         bool
	Unschedulable bool
	Taints        []Taint
}

type Taint struct {
	Key    string
	Value  string
	Effect string
}

type Toleration struct {
	Key      string
	Operator string
	Value    string
	Effect   string
}

type LabelRequirement struct {
	Key      string
	Operator string
	Values   []string
}

// PodSetInfo is the GPU-relevant subset of a Kueue Workload PodSet.
type PodSetInfo struct {
	Name         string
	Count        int
	GPUsPerPod   int
	NodeSelector map[string]string
	// Required node affinity terms (OR of terms, AND of expressions). Empty means no restriction.
	AffinityTerms [][]LabelRequirement
	Tolerations   []Toleration
}

// CheckState is this controller's admission check entry on a Workload.
type CheckState struct {
	State         string
	Message       string
	PinnedNodes   map[string]string // podSet name -> pinned gpu-node value
	HasNodeSelect map[string]bool
}

type WorkloadInfo struct {
	Namespace         string
	Name              string
	UID               string
	Created           time.Time
	Priority          int32
	Active            bool
	Finished          bool
	QuotaReserved     bool
	Admitted          bool
	AdmissionReserved bool
	ClusterQueue      string
	PodSets           []PodSetInfo
	Check             *CheckState // nil when the workload does not reference our check
}

func (w WorkloadInfo) Key() string { return w.Namespace + "/" + w.Name }

func (w WorkloadInfo) TotalGPUs() int {
	t := 0
	for _, ps := range w.PodSets {
		t += ps.Count * ps.GPUsPerPod
	}
	return t
}

// PodInfo is the GPU-relevant subset of a Pod.
type PodInfo struct {
	Namespace    string
	Name         string
	UID          string
	WorkloadName string // kueue.x-k8s.io/workload label, if any
	NodeName     string
	Phase        string
	GPUs         int
	Created      time.Time
	StartedAt    time.Time // when the pod became Running (zero if unknown)
	FinishedAt   time.Time
	Deleting     bool
}

// GPUSample is one DCGM_FI_DEV_FB_USED series.
type GPUSample struct {
	Node   string
	UUID   string
	UsedMB float64
	Time   time.Time
}

type Config struct {
	CheckName        string
	NodeLabelKey     string
	FreeFBMiB        float64
	ReservationGrace time.Duration
	MaxMetricAge     time.Duration
	ManagedQueues    map[string]bool // empty => all cluster queues
	Now              time.Time
}

// ---------- Output model ----------

type Decision struct {
	Workload      WorkloadInfo
	Ready         bool
	Message       string
	PodSetUpdates []PodSetUpdate
}

type PodSetUpdate struct {
	Name         string            `json:"name"`
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
}

type nodeState struct {
	info     NodeInfo
	label    string // value of gpu-node label (falls back to node name)
	total    int
	physFree int
	reserved int
}

func (n *nodeState) effective() int {
	e := n.physFree - n.reserved
	if e < 0 {
		return 0
	}
	return e
}

func (n *nodeState) fullyIdle() bool { return n.total > 0 && n.physFree == n.total && n.reserved == 0 }

// Plan computes decisions for all workloads whose check is Pending.
// promErr != nil triggers fail-closed: GPU workloads stay Pending.
func Plan(cfg Config, workloads []WorkloadInfo, pods []PodInfo, nodes []NodeInfo, samples []GPUSample, promErr error) []Decision {
	ns := buildNodes(cfg, nodes, samples)

	// Workload index by namespace/name.
	wlByKey := map[string]*WorkloadInfo{}
	for i := range workloads {
		wlByKey[workloads[i].Key()] = &workloads[i]
	}

	// 1) Reservations from GPU pods not yet visible in Prometheus.
	podsByWorkload := map[string][]PodInfo{}
	unpinnedPool := 0
	for _, p := range pods {
		if p.WorkloadName != "" {
			k := p.Namespace + "/" + p.WorkloadName
			podsByWorkload[k] = append(podsByWorkload[k], p)
		}
		if p.GPUs <= 0 || !podActive(p) {
			continue
		}
		if p.NodeName == "" {
			unpinnedPool += p.GPUs
			continue
		}
		if podReserves(cfg, p) {
			if n, ok := ns[p.NodeName]; ok {
				n.reserved += p.GPUs
			}
		}
	}

	// 2) Reservations from workloads already released by this check whose pods are
	//    not all scheduled yet (between Ready and Pod creation / binding).
	for i := range workloads {
		w := &workloads[i]
		if w.Check == nil || w.Check.State != "Ready" || !w.Active || w.Finished {
			continue
		}
		if !w.AdmissionReserved && !w.Admitted {
			continue // quota reservation lost; Kueue will reset the check
		}
		for _, ps := range w.PodSets {
			if ps.GPUsPerPod <= 0 {
				continue
			}
			scheduled := 0
			for _, p := range podsByWorkload[w.Key()] {
				if p.NodeName != "" && podActive(p) {
					scheduled++
				}
			}
			missing := ps.Count - scheduled
			if missing <= 0 {
				continue
			}
			gpus := missing * ps.GPUsPerPod
			if pin, ok := w.Check.PinnedNodes[ps.Name]; ok && pin != "" {
				if n := nodeByLabel(ns, cfg, pin); n != nil {
					n.reserved += gpus
					continue
				}
			}
			if v, ok := ps.NodeSelector[cfg.NodeLabelKey]; ok && v != "" {
				if n := nodeByLabel(ns, cfg, v); n != nil {
					n.reserved += gpus
					continue
				}
			}
			unpinnedPool += gpus
		}
	}

	// 3) Pending workloads, ordered by priority desc, creation asc, name asc.
	var pending []*WorkloadInfo
	for i := range workloads {
		w := &workloads[i]
		if w.Check == nil || !w.Active || w.Finished || !w.QuotaReserved || w.Admitted {
			continue
		}
		if w.Check.State != "Pending" && w.Check.State != "" {
			continue
		}
		if len(cfg.ManagedQueues) > 0 && !cfg.ManagedQueues[w.ClusterQueue] {
			continue
		}
		pending = append(pending, w)
	}
	sort.SliceStable(pending, func(i, j int) bool {
		a, b := pending[i], pending[j]
		if a.Priority != b.Priority {
			return a.Priority > b.Priority
		}
		if !a.Created.Equal(b.Created) {
			return a.Created.Before(b.Created)
		}
		return a.Key() < b.Key()
	})

	snapshot := snapshotNodes(ns)
	var decisions []Decision
	for _, w := range pending {
		d := Decision{Workload: *w}
		if w.TotalGPUs() == 0 {
			d.Ready = true
			d.Message = "任务不申请 GPU，物理空闲卡检查直接通过"
			decisions = append(decisions, d)
			continue
		}
		if promErr != nil {
			d.Message = fmt.Sprintf("Prometheus 查询失败，暂不放行（fail-closed）：%v", promErr)
			decisions = append(decisions, d)
			continue
		}
		if len(ns) == 0 {
			d.Message = "Prometheus 未返回任何 GPU 指标（DCGM_FI_DEV_FB_USED），暂不放行（fail-closed）"
			decisions = append(decisions, d)
			continue
		}
		ok, msg, updates, reserves := evaluate(cfg, w, ns, unpinnedPool)
		d.Ready, d.Message, d.PodSetUpdates = ok, msg, updates
		if ok {
			for node, g := range reserves {
				ns[node].reserved += g
			}
		}
		decisions = append(decisions, d)
	}
	_ = snapshot
	return decisions
}

func podActive(p PodInfo) bool {
	if p.Phase == "Succeeded" || p.Phase == "Failed" {
		return false
	}
	return true
}

// podReserves: a scheduled GPU pod whose memory usage may not yet be visible in Prometheus.
func podReserves(cfg Config, p PodInfo) bool {
	if p.Phase != "Running" {
		return true
	}
	start := p.StartedAt
	if start.IsZero() {
		start = p.Created
	}
	return cfg.Now.Sub(start) < cfg.ReservationGrace
}

func buildNodes(cfg Config, nodes []NodeInfo, samples []GPUSample) map[string]*nodeState {
	byName := map[string]NodeInfo{}
	for _, n := range nodes {
		byName[n.Name] = n
	}
	out := map[string]*nodeState{}
	seen := map[string]bool{}
	for _, s := range samples {
		if s.Node == "" {
			continue
		}
		if cfg.MaxMetricAge > 0 && !s.Time.IsZero() && cfg.Now.Sub(s.Time) > cfg.MaxMetricAge {
			continue
		}
		id := s.Node + "/" + s.UUID
		if seen[id] {
			continue
		}
		seen[id] = true
		n, ok := out[s.Node]
		if !ok {
			info, known := byName[s.Node]
			if !known {
				info = NodeInfo{Name: s.Node, Labels: map[string]string{}, Ready: true}
			}
			label := info.Labels[cfg.NodeLabelKey]
			if label == "" {
				label = s.Node
			}
			n = &nodeState{info: info, label: label}
			out[s.Node] = n
		}
		n.total++
		if s.UsedMB < cfg.FreeFBMiB {
			n.physFree++
		}
	}
	return out
}

func nodeByLabel(ns map[string]*nodeState, cfg Config, label string) *nodeState {
	for _, n := range ns {
		if n.label == label || n.info.Name == label {
			return n
		}
	}
	return nil
}

func snapshotNodes(ns map[string]*nodeState) string {
	keys := sortedNodeNames(ns)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%d", ns[k].label, ns[k].effective()))
	}
	return strings.Join(parts, ", ")
}

func sortedNodeNames(ns map[string]*nodeState) []string {
	keys := make([]string, 0, len(ns))
	for k := range ns {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func evaluate(cfg Config, w *WorkloadInfo, ns map[string]*nodeState, unpinnedPool int) (bool, string, []PodSetUpdate, map[string]int) {
	reserves := map[string]int{}
	var updates []PodSetUpdate
	var msgs []string
	// local copy of reservations to roll back if the workload cannot be admitted
	local := map[string]int{}
	pool := unpinnedPool

	eff := func(n *nodeState) int {
		e := n.physFree - n.reserved - local[n.info.Name] - pool
		if e < 0 {
			return 0
		}
		return e
	}

	for _, ps := range w.PodSets {
		if ps.GPUsPerPod <= 0 || ps.Count <= 0 {
			continue
		}
		cands := candidates(cfg, ps, ns)
		if ps.Count == 1 {
			var best *nodeState
			for _, n := range cands {
				if eff(n) < ps.GPUsPerPod {
					continue
				}
				if best == nil || better(n, best, local) {
					best = n
				}
			}
			if best == nil {
				msgs = append(msgs, fmt.Sprintf("等待物理空闲 GPU：需 %d×%d 卡，当前各节点物理空闲 %s%s",
					ps.Count, ps.GPUsPerPod, describeCandidates(cands, eff), poolNote(pool)))
				continue
			}
			local[best.info.Name] += ps.GPUsPerPod
			if _, exists := ps.NodeSelector[cfg.NodeLabelKey]; !exists {
				updates = append(updates, PodSetUpdate{Name: ps.Name, NodeSelector: map[string]string{cfg.NodeLabelKey: best.label}})
				msgs = append(msgs, fmt.Sprintf("物理空闲 GPU 满足：%d×%d 卡，已绑定节点 %s", ps.Count, ps.GPUsPerPod, best.label))
			} else {
				msgs = append(msgs, fmt.Sprintf("物理空闲 GPU 满足：%d×%d 卡，指定节点 %s 空闲", ps.Count, ps.GPUsPerPod, best.label))
			}
			continue
		}
		// Multi-node PodSet: need >= Count nodes each with >= GPUsPerPod effective free GPUs.
		var fit []*nodeState
		for _, n := range cands {
			if eff(n) >= ps.GPUsPerPod {
				fit = append(fit, n)
			}
		}
		sort.SliceStable(fit, func(i, j int) bool { return better(fit[i], fit[j], local) })
		if len(fit) < ps.Count {
			msgs = append(msgs, fmt.Sprintf("等待物理空闲 GPU：需 %d×%d 卡（每节点 %d 卡），当前满足的节点 %d 台，各节点物理空闲 %s%s",
				ps.Count, ps.GPUsPerPod, ps.GPUsPerPod, len(fit), describeCandidates(cands, eff), poolNote(pool)))
			continue
		}
		for _, n := range fit[:ps.Count] {
			local[n.info.Name] += ps.GPUsPerPod
		}
		msgs = append(msgs, fmt.Sprintf("物理空闲 GPU 满足：%d×%d 卡", ps.Count, ps.GPUsPerPod))
	}
	if len(msgs) == 0 {
		return true, "任务不申请 GPU，物理空闲卡检查直接通过", nil, nil
	}
	for _, m := range msgs {
		if strings.HasPrefix(m, "等待物理空闲") {
			return false, strings.Join(msgs, "；"), nil, nil
		}
	}
	for k, v := range local {
		reserves[k] = v
	}
	return true, strings.Join(msgs, "；"), updates, reserves
}

func poolNote(pool int) string {
	if pool > 0 {
		return fmt.Sprintf("（另有 %d 卡已放行但尚未调度）", pool)
	}
	return ""
}

func better(a, b *nodeState, local map[string]int) bool {
	ai := a.total > 0 && a.physFree == a.total && a.reserved+local[a.info.Name] == 0
	bi := b.total > 0 && b.physFree == b.total && b.reserved+local[b.info.Name] == 0
	if ai != bi {
		return ai
	}
	ae := a.physFree - a.reserved - local[a.info.Name]
	be := b.physFree - b.reserved - local[b.info.Name]
	if ae != be {
		return ae > be
	}
	return a.info.Name < b.info.Name
}

func describeCandidates(cands []*nodeState, eff func(*nodeState) int) string {
	if len(cands) == 0 {
		return "无匹配节点"
	}
	sort.Slice(cands, func(i, j int) bool { return cands[i].label < cands[j].label })
	parts := make([]string, 0, len(cands))
	for _, n := range cands {
		parts = append(parts, fmt.Sprintf("%s=%d", n.label, eff(n)))
	}
	return strings.Join(parts, ", ")
}

func candidates(cfg Config, ps PodSetInfo, ns map[string]*nodeState) []*nodeState {
	var out []*nodeState
	for _, name := range sortedNodeNames(ns) {
		n := ns[name]
		if !n.info.Ready || n.info.Unschedulable {
			continue
		}
		if !toleratesTaints(ps.Tolerations, n.info.Taints) {
			continue
		}
		if !matchesSelector(n.info, ps.NodeSelector) {
			continue
		}
		if !matchesAffinity(n.info, ps.AffinityTerms) {
			continue
		}
		out = append(out, n)
	}
	return out
}

func matchesSelector(n NodeInfo, sel map[string]string) bool {
	for k, v := range sel {
		if k == "kubernetes.io/hostname" && v == n.Name {
			continue
		}
		if nv, ok := n.Labels[k]; !ok || nv != v {
			return false
		}
	}
	return true
}

func matchesAffinity(n NodeInfo, terms [][]LabelRequirement) bool {
	if len(terms) == 0 {
		return true
	}
	for _, term := range terms {
		ok := true
		for _, r := range term {
			if !matchesRequirement(n, r) {
				ok = false
				break
			}
		}
		if ok && len(term) > 0 {
			return true
		}
	}
	return false
}

func labelValue(n NodeInfo, key string) (string, bool) {
	if key == "metadata.name" {
		return n.Name, true
	}
	v, ok := n.Labels[key]
	return v, ok
}

func matchesRequirement(n NodeInfo, r LabelRequirement) bool {
	v, ok := labelValue(n, r.Key)
	switch r.Operator {
	case "In":
		return ok && contains(r.Values, v)
	case "NotIn":
		return !ok || !contains(r.Values, v)
	case "Exists":
		return ok
	case "DoesNotExist":
		return !ok
	case "Gt", "Lt":
		return ok // numeric comparisons are rare for GPU placement; treat as exists
	}
	return false
}

func contains(xs []string, v string) bool {
	for _, x := range xs {
		if x == v {
			return true
		}
	}
	return false
}

func toleratesTaints(tols []Toleration, taints []Taint) bool {
	for _, t := range taints {
		if t.Effect != "NoSchedule" && t.Effect != "NoExecute" {
			continue
		}
		ok := false
		for _, tol := range tols {
			if tol.Effect != "" && tol.Effect != t.Effect {
				continue
			}
			op := tol.Operator
			if op == "" {
				op = "Equal"
			}
			if op == "Exists" {
				if tol.Key == "" || tol.Key == t.Key {
					ok = true
					break
				}
				continue
			}
			if tol.Key == t.Key && tol.Value == t.Value {
				ok = true
				break
			}
		}
		if !ok {
			return false
		}
	}
	return true
}
