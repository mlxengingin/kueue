package main

import (
	"fmt"
	"sort"
	"strconv"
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
	// AllocatableGPUs is the node's allocatable GPU count according to Kubernetes
	// (nvidia.com/gpu or tke.cloud.tencent.com/qgpu-core / 100).
	AllocatableGPUs   int
	HasGPUAllocatable bool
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
	// HasUseGPUUUIDAnnotation is true when the PodSet template already sets nvidia.com/use-gpuuuid
	// (podSetUpdates must never overwrite an existing key).
	HasUseGPUUUIDAnnotation bool
}

// CheckState is this controller's admission check entry on a Workload.
type CheckState struct {
	State         string
	Message       string
	PinnedNodes   map[string]string // podSet name -> pinned gpu-node value
	HasNodeSelect map[string]bool
	PinnedUUIDs   map[string]string // podSet name -> nvidia.com/use-gpuuuid written by this check
}

const QueueRankAnnotation = "kueue.x-k8s.io/queue-rank"

const (
	// StrictHeadOfLineAnnotation marks a Workload approved by a RISE administrator
	// to wait at the strict head of the queue without yielding quota or allowing
	// smaller workloads to cut in line (独占排头 / 禁止插队).
	StrictHeadOfLineAnnotation   = "rise.phoenix/strict-head-of-line"
	StrictHeadOfLineAtAnnotation = "rise.phoenix/strict-head-of-line-at"
)

// StrictHeadBlockedRequeueSeconds is the backoff applied to non-head workloads
// when an approved strict-head-of-line workload is waiting for physical GPUs.
const StrictHeadBlockedRequeueSeconds int32 = 15

func parseStrictHeadOfLine(annotations map[string]string) (bool, time.Time) {
	if !strings.EqualFold(strings.TrimSpace(annotations[StrictHeadOfLineAnnotation]), "true") {
		return false, time.Time{}
	}
	raw := strings.TrimSpace(annotations[StrictHeadOfLineAtAnnotation])
	if raw == "" {
		return true, time.Time{}
	}
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return true, t
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return true, t
	}
	return true, time.Time{}
}

func strictHeadBefore(a, b *WorkloadInfo) bool {
	aHasAt := !a.StrictHeadOfLineAt.IsZero()
	bHasAt := !b.StrictHeadOfLineAt.IsZero()
	if aHasAt != bHasAt {
		return aHasAt
	}
	if aHasAt && !a.StrictHeadOfLineAt.Equal(b.StrictHeadOfLineAt) {
		return a.StrictHeadOfLineAt.Before(b.StrictHeadOfLineAt)
	}
	if !a.Created.Equal(b.Created) {
		return a.Created.Before(b.Created)
	}
	return a.Key() < b.Key()
}

func activeStrictHeadForQueue(workloads []WorkloadInfo, queue string) *WorkloadInfo {
	var head *WorkloadInfo
	probe := &WorkloadInfo{ClusterQueue: queue}
	for i := range workloads {
		w := &workloads[i]
		if !w.StrictHeadOfLine || !w.Active || w.Finished || w.Admitted {
			continue
		}
		if w.TotalGPUs() <= 0 {
			continue
		}
		if !sameQueue(probe, w) {
			continue
		}
		if head == nil || strictHeadBefore(w, head) {
			head = w
		}
	}
	return head
}

func formatGPUDemand(w *WorkloadInfo) string {
	var parts []string
	for _, ps := range w.PodSets {
		if ps.Count > 0 && ps.GPUsPerPod > 0 {
			parts = append(parts, fmt.Sprintf("%d×%d 卡", ps.Count, ps.GPUsPerPod))
		}
	}
	if len(parts) == 0 {
		return fmt.Sprintf("%d 卡", w.TotalGPUs())
	}
	return strings.Join(parts, "+")
}

func parseQueueRank(annotations map[string]string) (int, bool) {
	raw := strings.TrimSpace(annotations[QueueRankAnnotation])
	if raw == "" {
		return 0, false
	}
	rank, err := strconv.Atoi(raw)
	if err != nil || rank <= 0 {
		return 0, false
	}
	return rank, true
}

type WorkloadInfo struct {
	Namespace          string
	Name               string
	UID                string
	Created            time.Time
	Priority           int32
	HasQueueRank       bool
	QueueRank          int
	StrictHeadOfLine   bool
	StrictHeadOfLineAt time.Time
	Active             bool
	Finished           bool
	QuotaReserved      bool
	Admitted           bool
	AdmissionReserved  bool
	ClusterQueue       string
	// RequeueAt is status.requeueState.requeueAt (backoff); zero when unset.
	RequeueAt     time.Time
	OwnerPodNames []string // Pod names from metadata.ownerReferences (e.g. Kueue Pod/Deployment workloads)
	PodSets       []PodSetInfo
	Check         *CheckState // nil when the workload does not reference our check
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
	Namespace       string
	Name            string
	UID             string
	WorkloadName    string // kueue.x-k8s.io/workload label, if any
	NodeName        string
	Phase           string
	GPUs            int
	Created         time.Time
	StartedAt       time.Time // when the pod became Running (zero if unknown)
	UseGPUUUIDs     []string  // nvidia.com/use-gpuuuid annotation of the Pod, if any
	FinishedAt      time.Time
	Deleting        bool
	SchedulingGated bool              // len(spec.schedulingGates) > 0 (e.g. Kueue admission gate)
	NodeSelector    map[string]string // spec.nodeSelector, if any
}

// GPUSample is one DCGM_FI_DEV_FB_USED series.
type GPUSample struct {
	Node   string
	UUID   string
	Index  string // GPU index on the node (DCGM "gpu" label), used only for ordering/messages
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
	// InjectGPUUUID: for single-Pod GPU PodSets, also write annotation
	// nvidia.com/use-gpuuuid=<physically free GPU UUIDs> into podSetUpdates (consumed by HAMi).
	InjectGPUUUID bool
	// CapByK8sAllocation: a GPU that is physically idle (low framebuffer usage) but already
	// allocated to a Pod by Kubernetes (e.g. an idle TKE qGPU dev machine) cannot be given to
	// another Pod. When enabled, a node's free GPUs are capped by
	// allocatable GPUs - GPUs requested by active Pods on that node.
	CapByK8sAllocation bool
}

// UseGPUUUIDAnnotation is the HAMi annotation listing the GPU UUIDs a Pod may use.
const UseGPUUUIDAnnotation = "nvidia.com/use-gpuuuid"

// ---------- Output model ----------

type Decision struct {
	Workload      WorkloadInfo
	Ready         bool
	Message       string
	PodSetUpdates []PodSetUpdate
	// Retry asks Kueue to release this workload's quota reservation (AdmissionCheck
	// state Retry) and reconsider it after RequeueAfterSeconds, so that queued
	// workloads behind it that physically fit the idle GPUs can be admitted
	// (资源空闲优先). Kueue resets the check to Pending after the eviction.
	Retry               bool
	RequeueAfterSeconds int32
}

// IdleFirstRequeueSeconds is the backoff applied to a quota-reserving workload that
// cannot physically fit while another queued workload can use the idle GPUs.
const IdleFirstRequeueSeconds int32 = 30

type PodSetUpdate struct {
	Name         string            `json:"name"`
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
	Annotations  map[string]string `json:"annotations,omitempty"`
}

// gpuDev is one physical GPU of a node.
type gpuDev struct {
	uuid  string
	index string
	idx   int
	free  bool // physically free according to Prometheus
}

type nodeState struct {
	info     NodeInfo
	label    string // value of gpu-node label (falls back to node name)
	total    int
	physFree int
	reserved int
	devs     []gpuDev
	k8sAlloc int
	k8sKnown bool
	k8sUsed  int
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
	if cfg.CapByK8sAllocation {
		capByK8sAllocation(ns, pods)
	}

	// Workload index by namespace/name and owning Pod (for Kueue Pod/Deployment workloads).
	wlByKey := map[string]*WorkloadInfo{}
	ownerPodToWl := map[string]string{}
	for i := range workloads {
		w := &workloads[i]
		wlByKey[w.Key()] = w
		for _, podName := range w.OwnerPodNames {
			if podName != "" {
				ownerPodToWl[w.Namespace+"/"+podName] = w.Key()
			}
		}
	}
	workloadHandledByReleaseLoop := func(wl *WorkloadInfo) bool {
		return wl != nil && wl.Check != nil && wl.Check.State == "Ready" &&
			wl.Active && !wl.Finished && (wl.AdmissionReserved || wl.Admitted)
	}

	// 1) Reservations from GPU pods not yet visible in Prometheus.
	uuidReserved := map[string]bool{}
	uuidReservedNodes := map[string]map[string]bool{} // workload key -> nodes whose GPUs are UUID-reserved
	uuidOwner := map[string]string{}                  // UUID -> node name
	for _, n := range ns {
		for _, d := range n.devs {
			if d.uuid != "" {
				uuidOwner[d.uuid] = n.info.Name
			}
		}
	}
	reserveUUIDs := func(w *WorkloadInfo, list []string) {
		for _, u := range list {
			if uuidReserved[u] {
				continue
			}
			uuidReserved[u] = true
			if node, ok := uuidOwner[u]; ok {
				if uuidReservedNodes[w.Key()] == nil {
					uuidReservedNodes[w.Key()] = map[string]bool{}
				}
				uuidReservedNodes[w.Key()][node] = true
			}
		}
	}
	podsByWorkload := map[string][]PodInfo{}
	unpinnedPool := 0
	for _, p := range pods {
		wlKey := ""
		if p.WorkloadName != "" {
			wlKey = p.Namespace + "/" + p.WorkloadName
		} else if k, ok := ownerPodToWl[p.Namespace+"/"+p.Name]; ok {
			wlKey = k
		}
		if wlKey != "" {
			podsByWorkload[wlKey] = append(podsByWorkload[wlKey], p)
		}
		if p.GPUs <= 0 || !podActive(p) {
			continue
		}
		if p.NodeName == "" {
			// Pods blocked by schedulingGates (e.g. Kueue's kueue.x-k8s.io/admission on
			// Deployment/Pod dev-machines) or already being deleted cannot be scheduled yet
			// and must not reserve GPUs in unpinnedPool (which would self-deadlock).
			if p.SchedulingGated || p.Deleting {
				continue
			}
			if wlKey != "" {
				if wl := wlByKey[wlKey]; wl != nil {
					if len(p.UseGPUUUIDs) > 0 && wl.Check != nil {
						reserveUUIDs(wl, p.UseGPUUUIDs)
						continue
					}
					if workloadHandledByReleaseLoop(wl) {
						// Step 2 already accounts for this Ready workload's unscheduled pods
						// (pinned to its chosen node when known, or unpinnedPool otherwise).
						continue
					}
					if wl.Finished || !wl.Active || (!wl.Admitted && (wl.Check == nil || wl.Check.State != "Ready")) {
						continue
					}
				}
			}
			if v := p.NodeSelector[cfg.NodeLabelKey]; v != "" {
				if n := nodeByLabel(ns, cfg, v); n != nil {
					n.reserved += p.GPUs
					continue
				}
			}
			unpinnedPool += p.GPUs
			continue
		}
		if podReserves(cfg, p) {
			// A young scheduled Pod whose workload was released with specific UUIDs on this
			// node: reserve exactly those UUIDs instead of a node-level count.
			if wlKey != "" {
				k := wlKey
				if uuidReservedNodes[k][p.NodeName] {
					continue
				}
				if wl := wlByKey[k]; cfg.InjectGPUUUID && wl != nil && wl.Check != nil && wl.Check.State == "Ready" {
					var lst []string
					for _, v := range wl.Check.PinnedUUIDs {
						for _, u := range splitUUIDs(v) {
							if uuidOwner[u] == p.NodeName {
								lst = append(lst, u)
							}
						}
					}
					if len(lst) > 0 {
						reserveUUIDs(wl, lst)
						continue
					}
				}
			}
			if n, ok := ns[p.NodeName]; ok {
				n.reserved += p.GPUs
			}
		}
	}

	// 2) Reservations from workloads already released by this check whose pods are
	//    not all scheduled yet (between Ready and Pod creation / binding).
	//    When the release wrote nvidia.com/use-gpuuuid, the reservation is tracked per UUID
	//    (uuidReserved) instead of as a node-level count, so it is not double counted.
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
			if cfg.InjectGPUUUID && ps.Count == 1 {
				if v := w.Check.PinnedUUIDs[ps.Name]; v != "" {
					reserveUUIDs(w, splitUUIDs(v))
					continue
				}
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
		if a.StrictHeadOfLine != b.StrictHeadOfLine {
			return a.StrictHeadOfLine
		}
		if a.StrictHeadOfLine && b.StrictHeadOfLine {
			return strictHeadBefore(a, b)
		}
		if a.Priority != b.Priority {
			return a.Priority > b.Priority
		}
		if a.HasQueueRank != b.HasQueueRank {
			return a.HasQueueRank
		}
		if a.HasQueueRank && a.QueueRank != b.QueueRank {
			return a.QueueRank < b.QueueRank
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
		headStrict := activeStrictHeadForQueue(workloads, w.ClusterQueue)
		if headStrict != nil && w.Key() != headStrict.Key() {
			d.Ready = false
			d.Retry = true
			d.RequeueAfterSeconds = StrictHeadBlockedRequeueSeconds
			d.Message = fmt.Sprintf("存在管理员审批通过的独占排头任务（%s）正在等待资源，暂不允许插队", headStrict.Name)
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
		ok, msg, updates, reserves := evaluate(cfg, w, ns, unpinnedPool, uuidReserved)
		d.Ready, d.Message, d.PodSetUpdates = ok, msg, updates
		if ok {
			for node, g := range reserves {
				ns[node].reserved += g
			}
		} else if headStrict != nil && w.Key() == headStrict.Key() {
			d.Message = fmt.Sprintf("管理员已审批独占排头，正在等待物理空闲 GPU 凑齐（需 %s），已禁止其他任务插队；%s", formatGPUDemand(w), msg)
		}
		decisions = append(decisions, d)
	}
	_ = snapshot
	applyIdleFirstYield(cfg, workloads, ns, unpinnedPool, uuidReserved, decisions, promErr)
	return decisions
}

func sameQueue(a, b *WorkloadInfo) bool {
	return a.ClusterQueue == "" || b.ClusterQueue == "" || a.ClusterQueue == b.ClusterQueue
}

// applyIdleFirstYield implements 资源空闲优先: a workload that holds a quota
// reservation but cannot physically fit on any node right now must not block
// queued workloads that CAN use the currently idle physical GPUs. Such a
// workload yields its reservation via AdmissionCheck Retry with a backoff, and
// Kueue (BestEffortFIFO) then reserves quota for the next workload in
// priority + queue-rank + FIFO order that fits the quota; the physical check
// admits it if it physically fits.
//
// A workload yields only when some other queued (not quota-reserved, not
// admitted) GPU workload can physically fit now. If no
// queued workload can use the idle GPUs, it stays Pending and keeps its
// reservation (no churn). Once the reservation is released, Kueue re-assigns
// quota strictly in priority + queue-rank + FIFO order.
//
// GPU counts are already normalized to whole GPUs by the controller (nvidia.com/gpu,
// or TKE qgpu-core / 100), and when CapByK8sAllocation is enabled ns already reflects
// GPUs held by Kubernetes (e.g. idle TKE qGPU dev machines), so the fit check of the
// queued workloads uses the same Xinshan-specific view as the admission decision.
func applyIdleFirstYield(cfg Config, workloads []WorkloadInfo, ns map[string]*nodeState, unpinnedPool int, uuidReserved map[string]bool, decisions []Decision, promErr error) {
	if promErr != nil || len(ns) == 0 {
		return
	}
	for i := range decisions {
		d := &decisions[i]
		w := &d.Workload
		if d.Ready || d.Retry || w.TotalGPUs() == 0 || w.StrictHeadOfLine {
			continue
		}
		if activeStrictHeadForQueue(workloads, w.ClusterQueue) != nil {
			continue
		}
		var fitNames []string
		for j := range workloads {
			o := &workloads[j]
			if o.Key() == w.Key() || !o.Active || o.Finished || o.Admitted || o.QuotaReserved {
				continue
			}
			if o.TotalGPUs() == 0 || !sameQueue(w, o) {
				continue
			}
			if !o.RequeueAt.IsZero() && o.RequeueAt.After(cfg.Now) {
				continue // still in backoff, cannot be admitted now
			}
			if workloadFitsNow(cfg, o, ns, unpinnedPool, uuidReserved) {
				fitNames = append(fitNames, o.Name)
			}
		}
		if len(fitNames) == 0 {
			continue
		}
		sort.Strings(fitNames)
		d.Retry = true
		d.RequeueAfterSeconds = IdleFirstRequeueSeconds
		d.Message = fmt.Sprintf("%s；资源空闲优先：暂让出配额 %d 秒，排队中可放入当前空闲卡的任务 %s 按优先级和顺序优先准入",
			d.Message, IdleFirstRequeueSeconds, strings.Join(fitNames, ","))
	}
}

// workloadFitsNow reports whether w could be placed on the currently effective
// free physical GPUs, without mutating shared reservation state.
func workloadFitsNow(cfg Config, w *WorkloadInfo, ns map[string]*nodeState, unpinnedPool int, uuidReserved map[string]bool) bool {
	uuids := make(map[string]bool, len(uuidReserved))
	for k, v := range uuidReserved {
		uuids[k] = v
	}
	ok, _, _, _ := evaluate(cfg, w, ns, unpinnedPool, uuids)
	return ok
}

// capByK8sAllocation lowers each node's physically free GPU count to the number of GPUs
// that Kubernetes still has unallocated on that node.
func capByK8sAllocation(ns map[string]*nodeState, pods []PodInfo) {
	for _, p := range pods {
		if p.GPUs <= 0 || p.NodeName == "" || !podActive(p) {
			continue
		}
		if n, ok := ns[p.NodeName]; ok {
			n.k8sUsed += p.GPUs
		}
	}
	for _, n := range ns {
		if !n.k8sKnown {
			continue
		}
		free := n.k8sAlloc - n.k8sUsed
		if free < 0 {
			free = 0
		}
		if free < n.physFree {
			n.physFree = free
		}
	}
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
			n = &nodeState{info: info, label: label, k8sAlloc: info.AllocatableGPUs, k8sKnown: info.HasGPUAllocatable}
			out[s.Node] = n
		}
		n.total++
		free := s.UsedMB < cfg.FreeFBMiB
		if free {
			n.physFree++
		}
		idx := -1
		if s.Index != "" {
			if v, err := strconv.Atoi(s.Index); err == nil {
				idx = v
			}
		}
		n.devs = append(n.devs, gpuDev{uuid: s.UUID, index: s.Index, idx: idx, free: free})
	}
	for _, n := range out {
		sort.SliceStable(n.devs, func(i, j int) bool {
			a, b := n.devs[i], n.devs[j]
			if (a.idx < 0) != (b.idx < 0) {
				return b.idx < 0
			}
			if a.idx != b.idx {
				return a.idx < b.idx
			}
			return a.uuid < b.uuid
		})
	}
	return out
}

// availableUUIDs returns the physically free GPUs of the node (sorted by GPU index)
// that have a UUID and are not UUID-reserved.
func (n *nodeState) availableUUIDs(reserved map[string]bool) []gpuDev {
	var out []gpuDev
	for _, d := range n.devs {
		if d.free && d.uuid != "" && !reserved[d.uuid] {
			out = append(out, d)
		}
	}
	return out
}

func (n *nodeState) availableUUIDs2(reserved func(string) bool) []gpuDev {
	var out []gpuDev
	for _, d := range n.devs {
		if d.free && d.uuid != "" && !reserved(d.uuid) {
			out = append(out, d)
		}
	}
	return out
}

func splitUUIDs(v string) []string {
	var out []string
	for _, u := range strings.Split(v, ",") {
		if u = strings.TrimSpace(u); u != "" {
			out = append(out, u)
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

func evaluate(cfg Config, w *WorkloadInfo, ns map[string]*nodeState, unpinnedPool int, uuidReserved map[string]bool) (bool, string, []PodSetUpdate, map[string]int) {
	reserves := map[string]int{}
	var updates []PodSetUpdate
	var msgs []string
	// local copy of reservations to roll back if the workload cannot be admitted
	local := map[string]int{}
	pool := unpinnedPool
	// localUUIDs: UUIDs picked earlier while evaluating this workload (rolled back if not admitted).
	localUUIDs := map[string]bool{}
	isReservedUUID := func(u string) bool { return uuidReserved[u] || localUUIDs[u] }
	// uuidHeld counts UUID-reserved GPUs of the node that Prometheus still reports as free.
	uuidHeld := func(n *nodeState) int {
		c := 0
		for _, d := range n.devs {
			if d.free && d.uuid != "" && isReservedUUID(d.uuid) {
				c++
			}
		}
		return c
	}

	eff := func(n *nodeState) int {
		e := n.physFree - n.reserved - local[n.info.Name] - pool - uuidHeld(n)
		if e < 0 {
			return 0
		}
		return e
	}
	// effUUID: how many specific free UUIDs can still be handed out on the node. The node-level
	// conservative deduction (recently started K8s GPU Pods without UUID info, unpinned pool)
	// is kept and subtracted as well.
	effUUID := func(n *nodeState) int {
		e := len(n.availableUUIDs2(isReservedUUID)) - n.reserved - local[n.info.Name] - pool
		if c := eff(n); c < e {
			e = c
		}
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
			inject := cfg.InjectGPUUUID && !ps.HasUseGPUUUIDAnnotation
			fit := eff
			if inject {
				fit = effUUID
			}
			var best *nodeState
			for _, n := range cands {
				if fit(n) < ps.GPUsPerPod {
					continue
				}
				if best == nil || better(n, best, local) {
					best = n
				}
			}
			if best == nil {
				msgs = append(msgs, fmt.Sprintf("等待物理空闲 GPU：需 %d×%d 卡，当前各节点物理空闲 %s%s",
					ps.Count, ps.GPUsPerPod, describeCandidates(cands, fit), poolNote(pool)))
				continue
			}
			upd := PodSetUpdate{Name: ps.Name}
			_, hasSel := ps.NodeSelector[cfg.NodeLabelKey]
			if !hasSel {
				upd.NodeSelector = map[string]string{cfg.NodeLabelKey: best.label}
			}
			gpuNote := ""
			if inject {
				avail := best.availableUUIDs2(isReservedUUID)
				if len(avail) < ps.GPUsPerPod {
					msgs = append(msgs, fmt.Sprintf("等待物理空闲 GPU：需 %d×%d 卡，当前各节点物理空闲 %s%s",
						ps.Count, ps.GPUsPerPod, describeCandidates(cands, fit), poolNote(pool)))
					continue
				}
				sel := avail[:ps.GPUsPerPod]
				uuids := make([]string, 0, len(sel))
				idxs := make([]string, 0, len(sel))
				for _, d := range sel {
					uuids = append(uuids, d.uuid)
					localUUIDs[d.uuid] = true
					if d.index != "" {
						idxs = append(idxs, d.index)
					} else {
						idxs = append(idxs, d.uuid)
					}
				}
				upd.Annotations = map[string]string{UseGPUUUIDAnnotation: strings.Join(uuids, ",")}
				gpuNote = fmt.Sprintf("，GPU 序号 %s", strings.Join(idxs, ","))
			} else {
				local[best.info.Name] += ps.GPUsPerPod
			}
			if upd.NodeSelector != nil || upd.Annotations != nil {
				updates = append(updates, upd)
			}
			if !hasSel {
				msgs = append(msgs, fmt.Sprintf("物理空闲 GPU 满足：%d×%d 卡，已绑定节点 %s%s", ps.Count, ps.GPUsPerPod, best.label, gpuNote))
			} else {
				msgs = append(msgs, fmt.Sprintf("物理空闲 GPU 满足：%d×%d 卡，指定节点 %s 空闲%s", ps.Count, ps.GPUsPerPod, best.label, gpuNote))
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
	for u := range localUUIDs {
		uuidReserved[u] = true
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
