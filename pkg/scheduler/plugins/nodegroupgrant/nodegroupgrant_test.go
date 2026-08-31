/*
Copyright 2026 The Volcano Authors.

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

package nodegroupgrant

import (
	"strings"
	"testing"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"volcano.sh/apis/pkg/apis/scheduling"
	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/framework"
)

type staticGrantReader struct {
	results map[string]GrantResult
	nodes   map[string]map[string]struct{}
}

func (r staticGrantReader) NodeAllowed(demandRef, nodeName string) GrantResult {
	result, found := r.results[demandRef]
	if !found {
		return GrantResult{Reason: ReasonGrantNotFound, Message: "No NodeGroupGrant found"}
	}
	_, result.Allowed = r.nodes[demandRef][nodeName]
	return result
}

func TestPredicate(t *testing.T) {
	task := &api.TaskInfo{
		Namespace: "default",
		Name:      "test-pod",
		Job:       "job-a",
		Pod:       &v1.Pod{},
	}
	node := &api.NodeInfo{Name: "node-1"}
	ssn := &framework.Session{Jobs: map[api.JobID]*api.JobInfo{
		"job-a": newTestJob("job-a", "demand-a"),
	}}

	tests := []struct {
		name       string
		reader     GrantReader
		wantReason string
	}{
		{
			name: "allowed node",
			reader: staticGrantReader{
				results: map[string]GrantResult{"demand-a": {Available: true, Reason: ReasonGrantAvailable, Message: "available"}},
				nodes:   map[string]map[string]struct{}{"demand-a": {"node-1": {}}},
			},
		},
		{
			name: "cache not ready",
			reader: staticGrantReader{results: map[string]GrantResult{
				"demand-a": {Reason: ReasonGrantCacheNotReady, Message: "NodeGroupGrant cache is not ready"},
			}},
			wantReason: "NodeGroupGrant cache is not ready",
		},
		{
			name: "node not granted",
			reader: staticGrantReader{
				results: map[string]GrantResult{"demand-a": {Available: true, Reason: ReasonGrantAvailable, Message: "available"}},
				nodes:   map[string]map[string]struct{}{"demand-a": {"node-2": {}}},
			},
			wantReason: "node node-1 " + reasonNodeNotAllowed + " for demand demand-a",
		},
		{
			name: "heartbeat expired",
			reader: staticGrantReader{results: map[string]GrantResult{
				"demand-a": {Reason: ReasonHeartbeatExpired, Message: "NodeGroupGrant grant-a expired at 2026-08-21T10:05:00Z"},
			}},
			wantReason: "NodeGroupGrant grant-a expired at 2026-08-21T10:05:00Z",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			plugin := &nodeGroupGrantPlugin{reader: test.reader}
			err := plugin.predicateFn(ssn)(task, node)
			if test.wantReason == "" {
				if err != nil {
					t.Fatalf("expected node to pass, got %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), test.wantReason) {
				t.Fatalf("expected error containing %q, got %v", test.wantReason, err)
			}
			fitErr, ok := err.(*api.FitError)
			if !ok || len(fitErr.Status) != 1 || fitErr.Status[0].Plugin != PluginName {
				t.Fatalf("expected fit error attributed to %s, got %#v", PluginName, err)
			}
		})
	}
}

func TestDemandRefForTask(t *testing.T) {
	task := &api.TaskInfo{
		Job: "job-a",
		Pod: &v1.Pod{ObjectMeta: metav1.ObjectMeta{
			Labels:      map[string]string{DemandRefKey: "pod-label"},
			Annotations: map[string]string{DemandRefKey: "pod-annotation"},
		}},
	}
	ssn := &framework.Session{Jobs: map[api.JobID]*api.JobInfo{
		"job-a": newTestJob("job-a", "podgroup-label"),
	}}

	if got := demandRefForTask(ssn, task); got != "podgroup-label" {
		t.Fatalf("demandRefForTask() = %q, want PodGroup label value", got)
	}
	delete(ssn.Jobs["job-a"].PodGroup.Labels, DemandRefKey)
	if got := demandRefForTask(ssn, task); got != "" {
		t.Fatalf("demandRefForTask() = %q, want PodGroup label to be required", got)
	}
}

func TestPredicateRejectsTaskWithoutDemandRef(t *testing.T) {
	plugin := &nodeGroupGrantPlugin{reader: staticGrantReader{}}
	err := plugin.predicateFn(&framework.Session{Jobs: map[api.JobID]*api.JobInfo{}})(
		&api.TaskInfo{Namespace: "default", Name: "test-pod"},
		&api.NodeInfo{Name: "node-1"},
	)
	if err == nil || !strings.Contains(err.Error(), messageDemandRefMissing) {
		t.Fatalf("expected missing demandRef error, got %v", err)
	}
}

func TestResultForJob(t *testing.T) {
	plugin := &nodeGroupGrantPlugin{reader: staticGrantReader{results: map[string]GrantResult{
		"demand-a": {Available: true, Reason: ReasonGrantAvailable, Message: "grant available"},
	}}}

	result := plugin.resultForJob(newTestJob("job-a", ""))
	if result.Available || result.Reason != ReasonDemandRefMissing || result.Message != messageDemandRefMissing {
		t.Fatalf("unexpected missing demandRef result: %#v", result)
	}
	result = plugin.resultForJob(newTestJob("job-a", "demand-a"))
	if !result.Available || result.Reason != ReasonGrantAvailable {
		t.Fatalf("unexpected available result: %#v", result)
	}
}

func TestNodeGroupGrantConditionChanged(t *testing.T) {
	podGroup := &api.PodGroup{PodGroup: scheduling.PodGroup{Status: scheduling.PodGroupStatus{
		Conditions: []scheduling.PodGroupCondition{{
			Type:   PodGroupConditionType,
			Status: v1.ConditionFalse,
			Reason: ReasonHeartbeatExpired,
		}},
	}}}

	if nodeGroupGrantConditionChanged(podGroup, v1.ConditionFalse, ReasonHeartbeatExpired) {
		t.Fatal("expected unchanged status and reason to suppress condition update and event")
	}
	if !nodeGroupGrantConditionChanged(podGroup, v1.ConditionTrue, ReasonGrantAvailable) {
		t.Fatal("expected recovery to trigger condition update and event")
	}
	if !nodeGroupGrantConditionChanged(podGroup, v1.ConditionFalse, ReasonGrantInactive) {
		t.Fatal("expected reason change to trigger condition update and event")
	}
}

func newTestJob(id api.JobID, demandRef string) *api.JobInfo {
	labels := map[string]string{}
	if demandRef != "" {
		labels[DemandRefKey] = demandRef
	}
	return &api.JobInfo{
		UID: id,
		PodGroup: &api.PodGroup{PodGroup: scheduling.PodGroup{ObjectMeta: metav1.ObjectMeta{
			Labels: labels,
		}}},
	}
}
