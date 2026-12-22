/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package queue

import (
	"context"
	"testing"
	"time"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/workload"
)

func makeRankedWorkload(name string, uid string, prio int32, created time.Time, rank string) *kueue.Workload {
	wl := &kueue.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			Namespace:         "default",
			UID:               types.UID(uid),
			CreationTimestamp: metav1.NewTime(created),
		},
		Spec: kueue.WorkloadSpec{
			Priority: &prio,
		},
	}
	if rank != "" {
		wl.Annotations = map[string]string{constants.QueueRankAnnotation: rank}
	}
	return wl
}

func TestBaseCompareFuncQueueRank(t *testing.T) {
	base := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	log := logr.Discard()
	cmpFn := baseCompareFunc(log, workload.Ordering{}, func(workload.Reference) bool { return false })

	// Ranked beats unranked within same priority even when created later.
	unrankedEarly := workload.NewInfo(log, makeRankedWorkload("unranked", "u1", 5000, base, ""))
	rankedLate := workload.NewInfo(log, makeRankedWorkload("ranked", "u2", 5000, base.Add(time.Minute), "1"))
	if got := cmpFn(rankedLate, unrankedEarly); got >= 0 {
		t.Fatalf("expected rankedLate < unrankedEarly, got %d", got)
	}
	if got := cmpFn(unrankedEarly, rankedLate); got <= 0 {
		t.Fatalf("expected unrankedEarly > rankedLate, got %d", got)
	}

	// Smaller rank beats larger rank even when created later.
	rank2Early := workload.NewInfo(log, makeRankedWorkload("rank2", "u3", 5000, base, "2"))
	rank1Late := workload.NewInfo(log, makeRankedWorkload("rank1", "u4", 5000, base.Add(2*time.Minute), "1"))
	if got := cmpFn(rank1Late, rank2Early); got >= 0 {
		t.Fatalf("expected rank1Late < rank2Early, got %d", got)
	}

	// Higher priority still beats lower priority with rank 1.
	highPrioUnranked := workload.NewInfo(log, makeRankedWorkload("high", "u5", 6000, base.Add(5*time.Minute), ""))
	if got := cmpFn(highPrioUnranked, rank1Late); got >= 0 {
		t.Fatalf("expected highPrioUnranked < rank1Late, got %d", got)
	}

	// Non-positive or invalid ranks are treated as unranked and fall back to timestamp.
	invalidEarly := workload.NewInfo(log, makeRankedWorkload("invalid", "u6", 5000, base, "0"))
	negLate := workload.NewInfo(log, makeRankedWorkload("neg", "u7", 5000, base.Add(time.Minute), "-3"))
	badLate := workload.NewInfo(log, makeRankedWorkload("bad", "u8", 5000, base.Add(2*time.Minute), "abc"))
	if got := cmpFn(rankedLate, invalidEarly); got >= 0 {
		t.Fatalf("expected rankedLate < invalidEarly, got %d", got)
	}
	if got := cmpFn(invalidEarly, negLate); got >= 0 {
		t.Fatalf("expected invalidEarly < negLate by timestamp, got %d", got)
	}
	if got := cmpFn(negLate, badLate); got >= 0 {
		t.Fatalf("expected negLate < badLate by timestamp, got %d", got)
	}
}

func TestClusterQueuePushOrUpdateQueueRank(t *testing.T) {
	ctx := context.Background()
	log := logr.Discard()
	base := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	cq, err := newClusterQueue(ctx, &kueue.ClusterQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "main"},
		Spec: kueue.ClusterQueueSpec{
			QueueingStrategy: kueue.StrictFIFO,
		},
	}, nil, workload.Ordering{}, nil, nil)
	if err != nil {
		t.Fatalf("newClusterQueue failed: %v", err)
	}

	w1 := makeRankedWorkload("wl-1", "u1", 5000, base, "")
	w2 := makeRankedWorkload("wl-2", "u2", 5000, base.Add(time.Minute), "")
	cq.PushOrUpdate(workload.NewInfo(log, w1))
	cq.PushOrUpdate(workload.NewInfo(log, w2))

	if head := cq.Pop(); head == nil || head.Obj.Name != "wl-1" {
		t.Fatalf("expected wl-1 first before ranking, got %v", head)
	}
	cq.PushOrUpdate(workload.NewInfo(log, w1))

	// Give wl-2 rank=1 via PushOrUpdate; wl-2 should overtake wl-1.
	w2Ranked := w2.DeepCopy()
	w2Ranked.Annotations = map[string]string{constants.QueueRankAnnotation: "1"}
	cq.PushOrUpdate(workload.NewInfo(log, w2Ranked))

	if head := cq.Pop(); head == nil || head.Obj.Name != "wl-2" {
		t.Fatalf("expected wl-2 first after ranking, got %v", head)
	}

	// Also verify an inadmissible workload re-enters the active heap when its rank changes.
	w3 := makeRankedWorkload("wl-3", "u3", 5000, base.Add(2*time.Minute), "")
	cq.RequeueIfNotPresent(ctx, workload.NewInfo(log, w3), RequeueReasonNamespaceMismatch, QuotaReservedReasonGeneric)
	if cq.workloads.GetInadmissible(workload.Key(w3)) == nil {
		t.Fatalf("expected wl-3 to be in inadmissible")
	}
	w3Ranked := w3.DeepCopy()
	w3Ranked.Annotations = map[string]string{constants.QueueRankAnnotation: "1"}
	cq.PushOrUpdate(workload.NewInfo(log, w3Ranked))
	if cq.workloads.GetInadmissible(workload.Key(w3)) != nil {
		t.Fatalf("expected wl-3 to move out of inadmissible on rank change")
	}
	if head := cq.Pop(); head == nil || head.Obj.Name != "wl-3" {
		t.Fatalf("expected wl-3 at head after rank change, got %v", head)
	}
}
