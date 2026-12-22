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
	"strings"

	"sigs.k8s.io/controller-runtime/pkg/client"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/controller/constants"
	clientutil "sigs.k8s.io/kueue/pkg/util/client"
	"sigs.k8s.io/kueue/pkg/workload"
)

// PropagateQueueRankAnnotation syncs constants.QueueRankAnnotation from obj to wl.
// Returns true if wl.Annotations was modified.
func PropagateQueueRankAnnotation(obj client.Object, wl *kueue.Workload) bool {
	val := strings.TrimSpace(obj.GetAnnotations()[constants.QueueRankAnnotation])
	cur, exists := wl.Annotations[constants.QueueRankAnnotation]
	if val == "" {
		if !exists {
			return false
		}
		delete(wl.Annotations, constants.QueueRankAnnotation)
		return true
	}
	if exists && cur == val {
		return false
	}
	if wl.Annotations == nil {
		wl.Annotations = make(map[string]string, 1)
	}
	wl.Annotations[constants.QueueRankAnnotation] = val
	return true
}

// UpdateQueueRankAnnotation propagates constants.QueueRankAnnotation from obj to any
// non-admitted, non-finished, non-deleting Workload in wls.
func UpdateQueueRankAnnotation(ctx context.Context, c client.Client, obj client.Object, wls ...*kueue.Workload) error {
	for _, wl := range wls {
		if wl == nil || workload.IsAdmitted(wl) || workload.IsFinished(wl) || !wl.DeletionTimestamp.IsZero() {
			continue
		}
		if err := clientutil.Patch(ctx, c, wl, func() (bool, error) {
			return PropagateQueueRankAnnotation(obj, wl), nil
		}); err != nil {
			return err
		}
	}
	return nil
}
