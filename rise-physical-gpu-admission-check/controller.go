package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

const workloadLabel = "kueue.x-k8s.io/workload"

var workloadGVR = schema.GroupVersionResource{Group: "kueue.x-k8s.io", Version: "v1beta2", Resource: "workloads"}

type Controller struct {
	cfg            Config
	controllerName string
	namespace      string
	dyn            dynamic.Interface
	kube           kubernetes.Interface
	prom           *PromClient
}

type roundStats struct {
	pending int
	ready   int
	promOK  bool
	promErr error
	listErr error
}

func conditionTrue(obj map[string]interface{}, condType string) bool {
	conds, _, _ := unstructured.NestedSlice(obj, "status", "conditions")
	for _, c := range conds {
		m, ok := c.(map[string]interface{})
		if !ok {
			continue
		}
		if m["type"] == condType {
			return m["status"] == "True"
		}
	}
	return false
}

// GPUResources lists the extended resources that stand for GPUs, in priority order.
// nvidia.com/gpu counts whole GPUs; Tencent TKE qGPU (tke.cloud.tencent.com/qgpu-core)
// counts 100 units per GPU. Configurable with --gpu-resources.
type GPUResource struct {
	Name        corev1.ResourceName
	UnitsPerGPU int64 // milli-units of the resource that equal one GPU
}

const qgpuCoreResource = "tke.cloud.tencent.com/qgpu-core"

var gpuResources = []GPUResource{
	{Name: corev1.ResourceName("nvidia.com/gpu"), UnitsPerGPU: 1000},
	{Name: corev1.ResourceName(qgpuCoreResource), UnitsPerGPU: 100 * 1000},
}

// parseGPUResources parses "name[=unitsPerGPU],...". Without "=units", nvidia.com/gpu
// defaults to 1 and every other resource to 100 units per GPU.
func parseGPUResources(spec string) ([]GPUResource, error) {
	var out []GPUResource
	for _, part := range strings.Split(spec, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		name, units := part, int64(100)
		if part == "nvidia.com/gpu" {
			units = 1
		}
		if i := strings.Index(part, "="); i >= 0 {
			name = strings.TrimSpace(part[:i])
			v, err := strconv.ParseInt(strings.TrimSpace(part[i+1:]), 10, 64)
			if err != nil || v <= 0 {
				return nil, fmt.Errorf("invalid units per GPU in %q", part)
			}
			units = v
		}
		if name == "" {
			return nil, fmt.Errorf("empty GPU resource name in %q", part)
		}
		out = append(out, GPUResource{Name: corev1.ResourceName(name), UnitsPerGPU: units * 1000})
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no GPU resources configured")
	}
	return out, nil
}

// gpuOf returns the number of GPUs represented by a resource list, rounding
// fractional GPUs up (a 50-qgpu-core share still occupies a GPU).
func gpuOf(rl corev1.ResourceList) int {
	for _, gr := range gpuResources {
		q, ok := rl[gr.Name]
		if !ok {
			continue
		}
		m := q.MilliValue()
		if m <= 0 {
			continue
		}
		return int((m + gr.UnitsPerGPU - 1) / gr.UnitsPerGPU)
	}
	return 0
}

func podSpecGPUs(spec *corev1.PodSpec) int {
	total := 0
	for _, c := range spec.Containers {
		g := gpuOf(c.Resources.Limits)
		if g == 0 {
			g = gpuOf(c.Resources.Requests)
		}
		total += g
	}
	initMax := 0
	for _, c := range spec.InitContainers {
		g := gpuOf(c.Resources.Limits)
		if g == 0 {
			g = gpuOf(c.Resources.Requests)
		}
		if g > initMax {
			initMax = g
		}
	}
	if initMax > total {
		return initMax
	}
	return total
}

func convertRequirements(reqs []corev1.NodeSelectorRequirement) []LabelRequirement {
	out := make([]LabelRequirement, 0, len(reqs))
	for _, r := range reqs {
		out = append(out, LabelRequirement{Key: r.Key, Operator: string(r.Operator), Values: r.Values})
	}
	return out
}

func parseWorkload(u *unstructured.Unstructured, checkName, labelKey string) WorkloadInfo {
	rank, hasRank := parseQueueRank(u.GetAnnotations())
	strictHead, strictHeadAt := parseStrictHeadOfLine(u.GetAnnotations())
	w := WorkloadInfo{
		Namespace:          u.GetNamespace(),
		Name:               u.GetName(),
		UID:                string(u.GetUID()),
		Created:            u.GetCreationTimestamp().Time,
		HasQueueRank:       hasRank,
		QueueRank:          rank,
		StrictHeadOfLine:   strictHead,
		StrictHeadOfLineAt: strictHeadAt,
	}
	for _, ref := range u.GetOwnerReferences() {
		if ref.Kind == "Pod" && ref.Name != "" {
			w.OwnerPodNames = append(w.OwnerPodNames, ref.Name)
		}
	}
	obj := u.Object
	if active, found, _ := unstructured.NestedBool(obj, "spec", "active"); found {
		w.Active = active
	} else {
		w.Active = true
	}
	if p, found, _ := unstructured.NestedInt64(obj, "spec", "priority"); found {
		w.Priority = int32(p)
	}
	w.Finished = conditionTrue(obj, "Finished")
	w.QuotaReserved = conditionTrue(obj, "QuotaReserved")
	w.Admitted = conditionTrue(obj, "Admitted")
	w.ClusterQueue, _, _ = unstructured.NestedString(obj, "status", "admission", "clusterQueue")
	if w.ClusterQueue == "" {
		w.ClusterQueue, _, _ = unstructured.NestedString(obj, "spec", "queueName")
	}
	if ra, found, _ := unstructured.NestedString(obj, "status", "requeueState", "requeueAt"); found && ra != "" {
		if t, err := time.Parse(time.RFC3339, ra); err == nil {
			w.RequeueAt = t
		}
	}
	_, hasAdm, _ := unstructured.NestedMap(obj, "status", "admission")
	w.AdmissionReserved = hasAdm

	podSets, _, _ := unstructured.NestedSlice(obj, "spec", "podSets")
	for _, raw := range podSets {
		ps, ok := raw.(map[string]interface{})
		if !ok {
			continue
		}
		info := PodSetInfo{Count: 1}
		info.Name, _, _ = unstructured.NestedString(ps, "name")
		if c, found, _ := unstructured.NestedInt64(ps, "count"); found {
			info.Count = int(c)
		}
		if annos, _, _ := unstructured.NestedStringMap(ps, "template", "metadata", "annotations"); annos != nil {
			if _, ok := annos[UseGPUUUIDAnnotation]; ok {
				info.HasUseGPUUUIDAnnotation = true
			}
		}
		specMap, _, _ := unstructured.NestedMap(ps, "template", "spec")
		if specMap != nil {
			var spec corev1.PodSpec
			if b, err := json.Marshal(specMap); err == nil {
				_ = json.Unmarshal(b, &spec)
			}
			info.GPUsPerPod = podSpecGPUs(&spec)
			info.NodeSelector = spec.NodeSelector
			if spec.Affinity != nil && spec.Affinity.NodeAffinity != nil && spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil {
				for _, t := range spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
					reqs := convertRequirements(t.MatchExpressions)
					for _, f := range t.MatchFields {
						reqs = append(reqs, LabelRequirement{Key: f.Key, Operator: string(f.Operator), Values: f.Values})
					}
					info.AffinityTerms = append(info.AffinityTerms, reqs)
				}
			}
			for _, t := range spec.Tolerations {
				info.Tolerations = append(info.Tolerations, Toleration{Key: t.Key, Operator: string(t.Operator), Value: t.Value, Effect: string(t.Effect)})
			}
		}
		w.PodSets = append(w.PodSets, info)
	}

	checks, _, _ := unstructured.NestedSlice(obj, "status", "admissionChecks")
	for _, raw := range checks {
		m, ok := raw.(map[string]interface{})
		if !ok {
			continue
		}
		if name, _ := m["name"].(string); name != checkName {
			continue
		}
		cs := &CheckState{PinnedNodes: map[string]string{}, HasNodeSelect: map[string]bool{}, PinnedUUIDs: map[string]string{}}
		cs.State, _ = m["state"].(string)
		cs.Message, _ = m["message"].(string)
		if ups, ok := m["podSetUpdates"].([]interface{}); ok {
			for _, ur := range ups {
				um, ok := ur.(map[string]interface{})
				if !ok {
					continue
				}
				psName, _ := um["name"].(string)
				if sel, ok := um["nodeSelector"].(map[string]interface{}); ok {
					if v, ok := sel[labelKey].(string); ok {
						cs.PinnedNodes[psName] = v
					}
				}
				if ann, ok := um["annotations"].(map[string]interface{}); ok {
					if v, ok := ann[UseGPUUUIDAnnotation].(string); ok && v != "" {
						cs.PinnedUUIDs[psName] = v
					}
				}
			}
		}
		w.Check = cs
	}
	return w
}

func parsePod(p *corev1.Pod) PodInfo {
	pi := PodInfo{
		Namespace:       p.Namespace,
		Name:            p.Name,
		UID:             string(p.UID),
		WorkloadName:    p.Labels[workloadLabel],
		NodeName:        p.Spec.NodeName,
		Phase:           string(p.Status.Phase),
		GPUs:            podSpecGPUs(&p.Spec),
		Created:         p.CreationTimestamp.Time,
		Deleting:        p.DeletionTimestamp != nil,
		SchedulingGated: len(p.Spec.SchedulingGates) > 0,
		NodeSelector:    p.Spec.NodeSelector,
	}
	if pi.WorkloadName == "" {
		pi.WorkloadName = p.Annotations[workloadLabel]
	}
	pi.UseGPUUUIDs = splitUUIDs(p.Annotations[UseGPUUUIDAnnotation])
	if p.Status.StartTime != nil {
		pi.StartedAt = p.Status.StartTime.Time
	}
	for _, cs := range p.Status.ContainerStatuses {
		if cs.State.Terminated != nil && cs.State.Terminated.FinishedAt.After(pi.FinishedAt) {
			pi.FinishedAt = cs.State.Terminated.FinishedAt.Time
		}
	}
	return pi
}

func parseNode(n *corev1.Node) NodeInfo {
	ni := NodeInfo{Name: n.Name, Labels: n.Labels, Unschedulable: n.Spec.Unschedulable}
	for _, gr := range gpuResources {
		if q, ok := n.Status.Allocatable[gr.Name]; ok && q.MilliValue() > 0 {
			ni.AllocatableGPUs = int(q.MilliValue() / gr.UnitsPerGPU)
			ni.HasGPUAllocatable = true
			break
		}
	}
	if ni.Labels == nil {
		ni.Labels = map[string]string{}
	}
	for _, c := range n.Status.Conditions {
		if c.Type == corev1.NodeReady {
			ni.Ready = c.Status == corev1.ConditionTrue
		}
	}
	for _, t := range n.Spec.Taints {
		ni.Taints = append(ni.Taints, Taint{Key: t.Key, Value: t.Value, Effect: string(t.Effect)})
	}
	return ni
}

func (c *Controller) listWorkloads(ctx context.Context) ([]WorkloadInfo, map[string]*unstructured.Unstructured, error) {
	var list *unstructured.UnstructuredList
	var err error
	if c.namespace != "" {
		list, err = c.dyn.Resource(workloadGVR).Namespace(c.namespace).List(ctx, metav1.ListOptions{})
	} else {
		list, err = c.dyn.Resource(workloadGVR).List(ctx, metav1.ListOptions{})
	}
	if err != nil {
		return nil, nil, err
	}
	out := make([]WorkloadInfo, 0, len(list.Items))
	raw := map[string]*unstructured.Unstructured{}
	for i := range list.Items {
		u := &list.Items[i]
		w := parseWorkload(u, c.cfg.CheckName, c.cfg.NodeLabelKey)
		out = append(out, w)
		raw[w.Key()] = u
	}
	return out, raw, nil
}

// patchCheck updates this controller's admission check entry via JSON patch on the status subresource.
func (c *Controller) patchCheck(ctx context.Context, u *unstructured.Unstructured, d Decision) error {
	checks, _, _ := unstructured.NestedSlice(u.Object, "status", "admissionChecks")
	idx := -1
	var cur map[string]interface{}
	for i, raw := range checks {
		m, ok := raw.(map[string]interface{})
		if ok && m["name"] == c.cfg.CheckName {
			idx, cur = i, m
			break
		}
	}
	if idx < 0 {
		return nil
	}
	state := "Pending"
	if d.Ready {
		state = "Ready"
	} else if d.Retry {
		state = "Retry"
	}
	curState, _ := cur["state"].(string)
	curMsg, _ := cur["message"].(string)
	if curState == "Retry" && state != "Ready" {
		// Kueue has not processed the Retry yet (it evicts the workload and resets
		// the check to Pending). Do not overwrite it back to Pending.
		return nil
	}
	if curState == state && curMsg == d.Message {
		return nil
	}
	entry := map[string]interface{}{
		"name":    c.cfg.CheckName,
		"state":   state,
		"message": d.Message,
	}
	if state == "Retry" {
		entry["requeueAfterSeconds"] = int64(d.RequeueAfterSeconds)
	}
	ltt, _ := cur["lastTransitionTime"].(string)
	if curState != state || ltt == "" {
		ltt = time.Now().UTC().Format(time.RFC3339)
	}
	entry["lastTransitionTime"] = ltt
	if d.Ready && len(d.PodSetUpdates) > 0 {
		entry["podSetUpdates"] = d.PodSetUpdates
	} else if d.Ready {
		// keep existing updates if any
		if ups, ok := cur["podSetUpdates"]; ok {
			entry["podSetUpdates"] = ups
		}
	}
	if rc, ok := cur["retryCount"]; ok {
		entry["retryCount"] = rc
	}
	patch := []map[string]interface{}{
		{"op": "test", "path": "/status/admissionChecks/" + strconv.Itoa(idx) + "/name", "value": c.cfg.CheckName},
		{"op": "replace", "path": "/status/admissionChecks/" + strconv.Itoa(idx), "value": entry},
	}
	b, err := json.Marshal(patch)
	if err != nil {
		return err
	}
	_, err = c.dyn.Resource(workloadGVR).Namespace(u.GetNamespace()).Patch(ctx, u.GetName(), types.JSONPatchType, b, metav1.PatchOptions{}, "status")
	if apierrors.IsConflict(err) || apierrors.IsInvalid(err) {
		return fmt.Errorf("patch conflict/invalid (will retry next round): %w", err)
	}
	return err
}

func (c *Controller) RunOnce(ctx context.Context) roundStats {
	st := roundStats{}
	cfg := c.cfg
	cfg.Now = time.Now()

	// Keep the AdmissionCheck Active even if Prometheus is temporarily unavailable.
	if err := c.ensureAdmissionCheckActive(ctx); err != nil {
		log.Printf("ensure admissionCheck %s Active failed: %v", c.cfg.CheckName, err)
	}

	workloads, raw, err := c.listWorkloads(ctx)
	if err != nil {
		st.listErr = err
		log.Printf("list workloads failed: %v", err)
		return st
	}
	podList, err := c.kube.CoreV1().Pods("").List(ctx, metav1.ListOptions{})
	if err != nil {
		st.listErr = err
		log.Printf("list pods failed: %v", err)
		return st
	}
	nodeList, err := c.kube.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		st.listErr = err
		log.Printf("list nodes failed: %v", err)
		return st
	}
	samples, promErr := c.prom.QueryGPUMemory(ctx)
	st.promErr = promErr
	st.promOK = promErr == nil
	if promErr != nil {
		log.Printf("prometheus query failed (fail-closed): %v", promErr)
	}
	pods := make([]PodInfo, 0, len(podList.Items))
	for i := range podList.Items {
		pods = append(pods, parsePod(&podList.Items[i]))
	}
	nodes := make([]NodeInfo, 0, len(nodeList.Items))
	for i := range nodeList.Items {
		nodes = append(nodes, parseNode(&nodeList.Items[i]))
	}
	if promErr == nil {
		log.Printf("prometheus ok: %s", summarizeFreeGPUs(cfg, nodes, pods, samples))
	}
	decisions := Plan(cfg, workloads, pods, nodes, samples, promErr)
	st.pending = len(decisions)
	for _, d := range decisions {
		if d.Ready {
			st.ready++
		}
		u := raw[d.Workload.Key()]
		if u == nil {
			continue
		}
		prev := d.Workload.Check
		if err := c.patchCheck(ctx, u, d); err != nil {
			log.Printf("workload %s: update admission check failed: %v", d.Workload.Key(), err)
			continue
		}
		if prev == nil || prev.Message != d.Message || (prev.State == "Ready") != d.Ready || (d.Retry && prev.State != "Retry") {
			state := "Pending"
			if d.Ready {
				state = "Ready"
			} else if d.Retry {
				state = "Retry"
			}
			log.Printf("workload %s priority=%d gpus=%d -> %s: %s", d.Workload.Key(), d.Workload.Priority, d.Workload.TotalGPUs(), state, d.Message)
		}
	}
	return st
}

// summarizeFreeGPUs renders per-node physically free GPU counts for logs.
func summarizeFreeGPUs(cfg Config, nodes []NodeInfo, pods []PodInfo, samples []GPUSample) string {
	ns := buildNodes(cfg, nodes, samples)
	if cfg.CapByK8sAllocation {
		capByK8sAllocation(ns, pods)
	}
	parts := make([]string, 0, len(ns))
	for _, k := range sortedNodeNames(ns) {
		n := ns[k]
		parts = append(parts, fmt.Sprintf("%s=%d/%d", n.label, n.physFree, n.total))
	}
	return fmt.Sprintf("%d GPU samples, physically free GPUs (free/total): %s", len(samples), strings.Join(parts, ", "))
}
