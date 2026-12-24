package main

import (
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func acObj(controller string, gen int64, conds []interface{}) *unstructured.Unstructured {
	o := map[string]interface{}{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "AdmissionCheck",
		"metadata":   map[string]interface{}{"name": "rise-physical-gpu-check", "generation": gen},
		"spec":       map[string]interface{}{"controllerName": controller},
	}
	if conds != nil {
		o["status"] = map[string]interface{}{"conditions": conds}
	}
	return &unstructured.Unstructured{Object: o}
}

func TestAdmissionCheckActivePatch(t *testing.T) {
	now := time.Date(2026, 12, 21, 7, 0, 0, 0, time.UTC)
	cases := []struct {
		name        string
		ac          *unstructured.Unstructured
		wantChanged bool
		wantErr     bool
	}{
		{"no status yet", acObj(defaultControllerName, 1, nil), true, false},
		{"already active same generation", acObj(defaultControllerName, 1, []interface{}{map[string]interface{}{"type": "Active", "status": "True", "observedGeneration": int64(1)}}), false, false},
		{"active but stale generation", acObj(defaultControllerName, 2, []interface{}{map[string]interface{}{"type": "Active", "status": "True", "observedGeneration": int64(1)}}), true, false},
		{"active false", acObj(defaultControllerName, 1, []interface{}{map[string]interface{}{"type": "Active", "status": "False", "observedGeneration": int64(1)}}), true, false},
		{"other controller", acObj("kueue.x-k8s.io/provisioning-request", 1, nil), false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			conds, changed, err := admissionCheckActivePatch(tc.ac, defaultControllerName, now)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err=%v wantErr=%v", err, tc.wantErr)
			}
			if changed != tc.wantChanged {
				t.Fatalf("changed=%v want %v", changed, tc.wantChanged)
			}
			if !changed {
				return
			}
			var active map[string]interface{}
			for _, c := range conds {
				m := c.(map[string]interface{})
				if m["type"] == "Active" {
					active = m
				}
			}
			if active == nil || active["status"] != "True" || active["reason"] != "Active" || active["message"] != admissionCheckActiveMessage {
				t.Fatalf("bad active condition: %+v", active)
			}
			if og, _ := toInt64(active["observedGeneration"]); og != tc.ac.GetGeneration() {
				t.Fatalf("observedGeneration=%v want %d", active["observedGeneration"], tc.ac.GetGeneration())
			}
			if active["lastTransitionTime"] == "" || active["lastTransitionTime"] == nil {
				t.Fatalf("missing lastTransitionTime")
			}
		})
	}
}

func TestAdmissionCheckActivePatchPreservesOtherConditions(t *testing.T) {
	ac := acObj(defaultControllerName, 1, []interface{}{map[string]interface{}{"type": "Other", "status": "True"}})
	conds, changed, err := admissionCheckActivePatch(ac, defaultControllerName, time.Now())
	if err != nil || !changed || len(conds) != 2 {
		t.Fatalf("changed=%v err=%v conds=%+v", changed, err, conds)
	}
}

func TestSummarizeFreeGPUs(t *testing.T) {
	s := summarizeFreeGPUs(testCfg(), nodes(), nil, samples(map[string][]float64{"kb3-a2-nv-dgx37": busy()}))
	want := "32 GPU samples, physically free GPUs (free/total): kb3-a2-nv-dgx36=8/8, kb3-a2-nv-dgx37=0/8, kb3-a2-nv-dgx38=8/8, kb3-a2-nv-dgx39=8/8"
	if s != want {
		t.Fatalf("got %q want %q", s, want)
	}
}
