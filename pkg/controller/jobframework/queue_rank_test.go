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

package jobframework

import (
	"context"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/controller/constants"
)

func TestNewWorkloadCopiesQueueRankAnnotation(t *testing.T) {
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "job-1",
			Namespace:   "default",
			Annotations: map[string]string{constants.QueueRankAnnotation: "2"},
		},
	}
	wl := NewWorkload("wl-1", job, nil, sets.New[string](), sets.New[string]())
	if got := wl.Annotations[constants.QueueRankAnnotation]; got != "2" {
		t.Fatalf("expected queue-rank annotation %q, got %q", "2", got)
	}
}

func TestUpdateQueueRankAnnotation(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := kueue.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := batchv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	wl := &kueue.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "wl-1",
			Namespace: "default",
		},
		Status: kueue.WorkloadStatus{
			Conditions: []metav1.Condition{
				{Type: kueue.WorkloadQuotaReserved, Status: metav1.ConditionTrue},
				{Type: kueue.WorkloadAdmitted, Status: metav1.ConditionFalse},
			},
		},
	}
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "job-1",
			Namespace:   "default",
			Annotations: map[string]string{constants.QueueRankAnnotation: "1"},
		},
	}
	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(wl).Build()
	ctx := context.Background()

	// Sync add onto a quota-reserved but unadmitted workload.
	if err := UpdateQueueRankAnnotation(ctx, cl, job, wl); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var got kueue.Workload
	if err := cl.Get(ctx, client.ObjectKeyFromObject(wl), &got); err != nil {
		t.Fatal(err)
	}
	if got.Annotations[constants.QueueRankAnnotation] != "1" {
		t.Fatalf("expected annotation 1, got %q", got.Annotations[constants.QueueRankAnnotation])
	}

	// Sync update.
	job.Annotations[constants.QueueRankAnnotation] = "3"
	if err := UpdateQueueRankAnnotation(ctx, cl, job, &got); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := cl.Get(ctx, client.ObjectKeyFromObject(wl), &got); err != nil {
		t.Fatal(err)
	}
	if got.Annotations[constants.QueueRankAnnotation] != "3" {
		t.Fatalf("expected annotation 3, got %q", got.Annotations[constants.QueueRankAnnotation])
	}

	// Sync delete.
	delete(job.Annotations, constants.QueueRankAnnotation)
	if err := UpdateQueueRankAnnotation(ctx, cl, job, &got); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := cl.Get(ctx, client.ObjectKeyFromObject(wl), &got); err != nil {
		t.Fatal(err)
	}
	if _, ok := got.Annotations[constants.QueueRankAnnotation]; ok {
		t.Fatalf("expected annotation to be deleted, still present: %v", got.Annotations)
	}

	// Admitted workload must not be modified.
	admittedWl := &kueue.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "wl-admitted",
			Namespace: "default",
		},
		Status: kueue.WorkloadStatus{
			Conditions: []metav1.Condition{
				{Type: kueue.WorkloadAdmitted, Status: metav1.ConditionTrue},
			},
		},
	}
	if err := cl.Create(ctx, admittedWl); err != nil {
		t.Fatal(err)
	}
	job.Annotations = map[string]string{constants.QueueRankAnnotation: "1"}
	if err := UpdateQueueRankAnnotation(ctx, cl, job, admittedWl); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var gotAdmitted kueue.Workload
	if err := cl.Get(ctx, client.ObjectKeyFromObject(admittedWl), &gotAdmitted); err != nil {
		t.Fatal(err)
	}
	if _, ok := gotAdmitted.Annotations[constants.QueueRankAnnotation]; ok {
		t.Fatalf("expected admitted workload annotation to remain unset")
	}
}
