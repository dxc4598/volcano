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
	ready bool
	nodes map[string]map[string]struct{}
}

func (r staticGrantReader) NodeAllowed(demandRef, nodeName string) (bool, bool) {
	_, allowed := r.nodes[demandRef][nodeName]
	return r.ready, allowed
}

func TestPredicate(t *testing.T) {
	task := &api.TaskInfo{
		Namespace: "default",
		Name:      "test-pod",
		Pod: &v1.Pod{ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{DemandRefKey: "demand-a"},
		}},
	}
	node := &api.NodeInfo{Name: "node-1"}
	ssn := &framework.Session{Jobs: map[api.JobID]*api.JobInfo{}}

	tests := []struct {
		name       string
		reader     GrantReader
		wantReason string
	}{
		{
			name: "allowed node",
			reader: staticGrantReader{ready: true, nodes: map[string]map[string]struct{}{
				"demand-a": {"node-1": {}},
			}},
		},
		{
			name:       "cache not ready",
			reader:     staticGrantReader{ready: false, nodes: map[string]map[string]struct{}{}},
			wantReason: reasonNotReady,
		},
		{
			name: "node not granted",
			reader: staticGrantReader{ready: true, nodes: map[string]map[string]struct{}{
				"demand-a": {"node-2": {}},
			}},
			wantReason: reasonNotAllowed,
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
		"job-a": {
			PodGroup: &api.PodGroup{PodGroup: scheduling.PodGroup{ObjectMeta: metav1.ObjectMeta{
				Labels:      map[string]string{DemandRefKey: "podgroup-label"},
				Annotations: map[string]string{DemandRefKey: "podgroup-annotation"},
			}}},
		},
	}}

	if got := demandRefForTask(ssn, task); got != "podgroup-label" {
		t.Fatalf("demandRefForTask() = %q, want PodGroup label value", got)
	}
	delete(ssn.Jobs["job-a"].PodGroup.Labels, DemandRefKey)
	if got := demandRefForTask(ssn, task); got != "podgroup-annotation" {
		t.Fatalf("demandRefForTask() = %q, want PodGroup annotation value", got)
	}
	delete(ssn.Jobs, "job-a")
	if got := demandRefForTask(ssn, task); got != "pod-label" {
		t.Fatalf("demandRefForTask() = %q, want Pod label value", got)
	}
	delete(task.Pod.Labels, DemandRefKey)
	if got := demandRefForTask(ssn, task); got != "pod-annotation" {
		t.Fatalf("demandRefForTask() = %q, want Pod annotation value", got)
	}
}

func TestPredicateRejectsTaskWithoutDemandRef(t *testing.T) {
	plugin := &nodeGroupGrantPlugin{reader: staticGrantReader{ready: true}}
	err := plugin.predicateFn(&framework.Session{Jobs: map[api.JobID]*api.JobInfo{}})(
		&api.TaskInfo{Namespace: "default", Name: "test-pod"},
		&api.NodeInfo{Name: "node-1"},
	)
	if err == nil || !strings.Contains(err.Error(), reasonNoDemand) {
		t.Fatalf("expected missing demandRef error, got %v", err)
	}
}
