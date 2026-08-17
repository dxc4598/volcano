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

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestManagerFailsClosed(t *testing.T) {
	manager := newManager(nil, DefaultSchedulerName)

	if ready, allowed := manager.NodeAllowed("node-1"); ready || allowed {
		t.Fatalf("expected unsynchronized manager to fail closed, got ready=%t allowed=%t", ready, allowed)
	}

	markManagerReady(manager)
	if ready, allowed := manager.NodeAllowed("node-1"); !ready || allowed {
		t.Fatalf("expected synchronized manager with no grants to reject node, got ready=%t allowed=%t", ready, allowed)
	}
}

func TestManagerMaintainsMatchingGrantUnion(t *testing.T) {
	manager := newManager(nil, DefaultSchedulerName)
	markManagerReady(manager)

	grantA := newGrant("grant-a", DefaultSchedulerName, "node-1", "node-2", "")
	grantB := newGrant("grant-b", DefaultSchedulerName, "node-2", "node-3")
	otherScheduler := newGrant("grant-other", "other-scheduler", "node-4")
	manager.addOrUpdate(grantA)
	manager.addOrUpdate(grantB)
	manager.addOrUpdate(otherScheduler)

	assertAllowed(t, manager, "node-1", true)
	assertAllowed(t, manager, "node-2", true)
	assertAllowed(t, manager, "node-3", true)
	assertAllowed(t, manager, "node-4", false)

	manager.addOrUpdate(newGrant("grant-a", DefaultSchedulerName, "node-5"))
	assertAllowed(t, manager, "node-1", false)
	assertAllowed(t, manager, "node-2", true)
	assertAllowed(t, manager, "node-5", true)

	manager.delete(grantB)
	assertAllowed(t, manager, "node-2", false)
	assertAllowed(t, manager, "node-3", false)
	assertAllowed(t, manager, "node-5", true)
}

func markManagerReady(manager *Manager) {
	manager.mu.Lock()
	defer manager.mu.Unlock()
	manager.ready = true
	manager.publishLocked()
}

func assertAllowed(t *testing.T, manager *Manager, nodeName string, want bool) {
	t.Helper()
	ready, got := manager.NodeAllowed(nodeName)
	if !ready || got != want {
		t.Errorf("NodeAllowed(%q) = ready:%t allowed:%t, want ready:true allowed:%t", nodeName, ready, got, want)
	}
}

func newGrant(name, schedulerName string, nodeNames ...string) *unstructured.Unstructured {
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
			},
			"spec": map[string]interface{}{
				"schedulerName": schedulerName,
				"nodes":         nodes,
			},
		},
	}
}
