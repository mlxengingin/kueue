package main

import (
	"context"
	"fmt"
	"log"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var admissionCheckGVR = schema.GroupVersionResource{Group: "kueue.x-k8s.io", Version: "v1beta2", Resource: "admissionchecks"}

const (
	admissionCheckActiveCondition = "Active"
	admissionCheckActiveMessage   = "RISE physical-GPU AdmissionCheck controller is active"
	defaultControllerName         = "rise.phoenix/physical-gpu"
)

// admissionCheckActivePatch returns the status conditions to write when the
// AdmissionCheck is not yet Active=True for its current generation, and whether
// an update is needed. Existing conditions other than Active are preserved.
func admissionCheckActivePatch(ac *unstructured.Unstructured, controllerName string, now time.Time) ([]interface{}, bool, error) {
	if cn, _, _ := unstructured.NestedString(ac.Object, "spec", "controllerName"); controllerName != "" && cn != controllerName {
		return nil, false, fmt.Errorf("admissionCheck %s is handled by controllerName %q, not %q", ac.GetName(), cn, controllerName)
	}
	conds, _, _ := unstructured.NestedSlice(ac.Object, "status", "conditions")
	gen := ac.GetGeneration()
	for _, c := range conds {
		m, ok := c.(map[string]interface{})
		if !ok || m["type"] != admissionCheckActiveCondition {
			continue
		}
		og, _ := toInt64(m["observedGeneration"])
		if m["status"] == "True" && og == gen {
			return conds, false, nil
		}
	}
	out := make([]interface{}, 0, len(conds)+1)
	replaced := false
	ts := now.UTC().Format(time.RFC3339)
	for _, c := range conds {
		m, ok := c.(map[string]interface{})
		if ok && m["type"] == admissionCheckActiveCondition {
			ltt := ts
			if m["status"] == "True" {
				if s, ok := m["lastTransitionTime"].(string); ok && s != "" {
					ltt = s
				}
			}
			out = append(out, activeCondition(gen, ltt))
			replaced = true
			continue
		}
		out = append(out, c)
	}
	if !replaced {
		out = append(out, activeCondition(gen, ts))
	}
	return out, true, nil
}

func activeCondition(gen int64, ltt string) map[string]interface{} {
	return map[string]interface{}{
		"type":               admissionCheckActiveCondition,
		"status":             "True",
		"reason":             "Active",
		"message":            admissionCheckActiveMessage,
		"observedGeneration": gen,
		"lastTransitionTime": ltt,
	}
}

func toInt64(v interface{}) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case float64:
		return int64(x), true
	case int:
		return int64(x), true
	}
	return 0, false
}

// ensureAdmissionCheckActive keeps the AdmissionCheck Active=True regardless of
// Prometheus health, so the ClusterQueue does not become Inactive.
func (c *Controller) ensureAdmissionCheckActive(ctx context.Context) error {
	ac, err := c.dyn.Resource(admissionCheckGVR).Get(ctx, c.cfg.CheckName, metav1.GetOptions{})
	if err != nil {
		return err
	}
	conds, changed, err := admissionCheckActivePatch(ac, c.controllerName, time.Now())
	if err != nil || !changed {
		return err
	}
	updated := ac.DeepCopy()
	if err := unstructured.SetNestedSlice(updated.Object, conds, "status", "conditions"); err != nil {
		return err
	}
	_, err = c.dyn.Resource(admissionCheckGVR).UpdateStatus(ctx, updated, metav1.UpdateOptions{})
	if apierrors.IsNotFound(err) || apierrors.IsMethodNotSupported(err) {
		_, err = c.dyn.Resource(admissionCheckGVR).Update(ctx, updated, metav1.UpdateOptions{}, "status")
	}
	if err == nil {
		log.Printf("admissionCheck %s: set Active=True (observedGeneration=%d)", c.cfg.CheckName, ac.GetGeneration())
	}
	return err
}
