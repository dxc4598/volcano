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
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestManagerFailsClosed(t *testing.T) {
	manager := newManager(nil, DefaultSchedulerName)

	if ready, allowed := manager.NodeAllowed("demand-a", "node-1"); ready || allowed {
		t.Fatalf("expected unsynchronized manager to fail closed, got ready=%t allowed=%t", ready, allowed)
	}

	markManagerReady(manager)
	if ready, allowed := manager.NodeAllowed("demand-a", "node-1"); !ready || allowed {
		t.Fatalf("expected synchronized manager with no grants to reject node, got ready=%t allowed=%t", ready, allowed)
	}
}

func TestManagerMaintainsGrantsByDemand(t *testing.T) {
	manager := newManager(nil, DefaultSchedulerName)
	now := time.Date(2026, time.August, 21, 10, 0, 0, 0, time.UTC)
	manager.now = func() time.Time { return now }
	markManagerReady(manager)

	grantA := newGrant("grant-a", DefaultSchedulerName, "demand-a", "Active", now, "node-1", "node-2", "")
	grantA2 := newGrant("grant-a-2", DefaultSchedulerName, "demand-a", "Active", now, "node-4")
	grantB := newGrant("grant-b", DefaultSchedulerName, "demand-b", "Active", now, "node-2", "node-3")
	otherScheduler := newGrant("grant-other", "other-scheduler", "demand-a", "Active", now, "node-5")
	inactive := newGrant("grant-inactive", DefaultSchedulerName, "demand-a", "Draining", now, "node-6")
	missingLabel := newGrant("grant-missing-label", DefaultSchedulerName, "demand-a", "Active", now, "node-8")
	missingLabel.SetLabels(nil)
	if err := unstructured.SetNestedField(missingLabel.Object, "demand-a", "spec", "demandRef"); err != nil {
		t.Fatal(err)
	}
	invalidTimestamp := newGrant("grant-invalid-timestamp", DefaultSchedulerName, "demand-a", "Active", now, "node-9")
	if err := unstructured.SetNestedField(invalidTimestamp.Object, "not-a-timestamp", "spec", "timestamp"); err != nil {
		t.Fatal(err)
	}
	manager.addOrUpdate(grantA)
	manager.addOrUpdate(grantA2)
	manager.addOrUpdate(grantB)
	manager.addOrUpdate(otherScheduler)
	manager.addOrUpdate(inactive)
	manager.addOrUpdate(missingLabel)
	manager.addOrUpdate(invalidTimestamp)

	assertAllowed(t, manager, "demand-a", "node-1", true)
	assertAllowed(t, manager, "demand-a", "node-2", true)
	assertAllowed(t, manager, "demand-a", "node-3", false)
	assertAllowed(t, manager, "demand-a", "node-4", true)
	assertAllowed(t, manager, "demand-a", "node-5", false)
	assertAllowed(t, manager, "demand-a", "node-6", false)
	assertAllowed(t, manager, "demand-a", "node-8", false)
	assertAllowed(t, manager, "demand-a", "node-9", false)
	assertAllowed(t, manager, "demand-b", "node-1", false)
	assertAllowed(t, manager, "demand-b", "node-2", true)
	assertAllowed(t, manager, "demand-b", "node-3", true)

	manager.addOrUpdate(newGrant("grant-a", DefaultSchedulerName, "demand-a", "Active", now, "node-7"))
	assertAllowed(t, manager, "demand-a", "node-1", false)
	assertAllowed(t, manager, "demand-a", "node-2", false)
	assertAllowed(t, manager, "demand-a", "node-4", true)
	assertAllowed(t, manager, "demand-a", "node-7", true)

	manager.delete(grantA2)
	assertAllowed(t, manager, "demand-a", "node-4", false)
	assertAllowed(t, manager, "demand-a", "node-7", true)
}

func TestManagerExpiresGrantFromTimestamp(t *testing.T) {
	manager := newManager(nil, DefaultSchedulerName)
	heartbeat := time.Date(2026, time.August, 21, 10, 0, 0, 0, time.UTC)
	now := heartbeat.Add(GrantHeartbeatTTL)
	manager.now = func() time.Time { return now }
	markManagerReady(manager)
	manager.addOrUpdate(newGrant("grant-a", DefaultSchedulerName, "demand-a", "Active", heartbeat, "node-1"))

	assertAllowed(t, manager, "demand-a", "node-1", true)
	now = now.Add(time.Nanosecond)
	assertAllowed(t, manager, "demand-a", "node-1", false)
}

func markManagerReady(manager *Manager) {
	manager.mu.Lock()
	defer manager.mu.Unlock()
	manager.ready = true
	manager.publishLocked()
}

func assertAllowed(t *testing.T, manager *Manager, demandRef, nodeName string, want bool) {
	t.Helper()
	ready, got := manager.NodeAllowed(demandRef, nodeName)
	if !ready || got != want {
		t.Errorf("NodeAllowed(%q, %q) = ready:%t allowed:%t, want ready:true allowed:%t", demandRef, nodeName, ready, got, want)
	}
}

func newGrant(name, schedulerName, demandRef, phase string, timestamp time.Time, nodeNames ...string) *unstructured.Unstructured {
	nodes := make([]interface{}, 0, len(nodeNames))
	for _, nodeName := range nodeNames {
		nodes = append(nodes, map[string]interface{}{"name": nodeName})
	}
	return &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "scheduling.platform.example.io/v1alpha1",
			"kind":       "NodeGroupGrant",
			"metadata": map[string]interface{}{
				"name": name,
				"labels": map[string]interface{}{
					DemandRefKey: demandRef,
				},
			},
			"spec": map[string]interface{}{
				"schedulerName": schedulerName,
				"timestamp":     timestamp.Format(time.RFC3339Nano),
				"nodes":         nodes,
			},
			"status": map[string]interface{}{
				"phase": phase,
			},
		},
	}
}
