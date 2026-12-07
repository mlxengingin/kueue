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

package scheduler

import (
	"testing"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/scheduler/assignment"
	"sigs.k8s.io/kueue/pkg/scheduler/flavorassigner"
	"sigs.k8s.io/kueue/pkg/scheduler/preemption"
	"sigs.k8s.io/kueue/pkg/scheduler/preemption/policy"
	"sigs.k8s.io/kueue/pkg/workload"
)

func TestPlanFullyEvicts(t *testing.T) {
	preemptAsgn := &flavorassigner.Assignment{
		PodSets: []flavorassigner.PodSetAssignment{{Name: "main"}},
	}
	preemptAsgn.SetRepresentativeMode(flavorassigner.Preempt)

	fitAsgn := &flavorassigner.Assignment{
		PodSets: []flavorassigner.PodSetAssignment{{Name: "main"}},
	}
	fitAsgn.SetRepresentativeMode(flavorassigner.Fit)

	wlInfo := &workload.Info{Obj: &kueue.Workload{}}
	retained := int32(2)

	cases := map[string]struct {
		plan assignment.Plan
		want bool
	}{
		"nil assignment": {
			plan: assignment.Plan{},
			want: false,
		},
		"fit without preemption": {
			plan: assignment.Plan{Assignment: fitAsgn},
			want: false,
		},
		"preempt with only partial-preemption targets": {
			plan: assignment.Plan{
				Assignment: preemptAsgn,
				PreemptionTargets: []*preemption.Target{{
					WorkloadInfo: wlInfo,
					PartialPreemption: &policy.PartialPreemptionTarget{
						PodSet:        "main",
						RetainedCount: retained,
						ReducedInfo:   wlInfo,
					},
				}},
			},
			want: false,
		},
		"preempt with a full-eviction target": {
			plan: assignment.Plan{
				Assignment: preemptAsgn,
				PreemptionTargets: []*preemption.Target{{
					WorkloadInfo: wlInfo,
				}},
			},
			want: true,
		},
		"preempt with mixed partial and full targets": {
			plan: assignment.Plan{
				Assignment: preemptAsgn,
				PreemptionTargets: []*preemption.Target{
					{
						WorkloadInfo: wlInfo,
						PartialPreemption: &policy.PartialPreemptionTarget{
							PodSet:        "main",
							RetainedCount: retained,
							ReducedInfo:   wlInfo,
						},
					},
					{WorkloadInfo: wlInfo},
				},
			},
			want: true,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := planFullyEvicts(tc.plan); got != tc.want {
				t.Fatalf("planFullyEvicts() = %v, want %v", got, tc.want)
			}
		})
	}
}

