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

	if result := manager.NodeAllowed("demand-a", "node-1"); result.Available || result.Allowed || result.Reason != ReasonGrantCacheNotReady {
		t.Fatalf("expected cache-not-ready result, got %#v", result)
	}

	markManagerReady(manager)
	if result := manager.NodeAllowed("demand-a", "node-1"); result.Available || result.Allowed || result.Reason != ReasonGrantNotFound {
		t.Fatalf("expected not-found result, got %#v", result)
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
	result := manager.NodeAllowed("demand-a", "")
	if !result.Available || result.Reason != ReasonGrantAvailable || result.Message != "2 active NodeGroupGrants for demand demand-a contain 3 unique nodes: grant-a, grant-a-2" {
		t.Fatalf("unexpected demand-a availability result: %#v", result)
	}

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
	result := manager.NodeAllowed("demand-a", "node-1")
	if result.Available || result.Allowed || result.Reason != ReasonHeartbeatExpired {
		t.Fatalf("expected expired result, got %#v", result)
	}
	wantMessage := "NodeGroupGrant grant-a for demand demand-a expired at 2026-08-21T10:05:00Z; waiting for the platform controller to refresh it"
	if result.Message != wantMessage {
		t.Fatalf("expired message = %q, want %q", result.Message, wantMessage)
	}
}

func TestManagerReturnsUnusableGrantReasons(t *testing.T) {
	now := time.Date(2026, time.August, 21, 10, 0, 0, 0, time.UTC)
	tests := []struct {
		name        string
		grant       *unstructured.Unstructured
		wantReason  string
		wantMessage string
	}{
		{
			name:        "inactive",
			grant:       newGrant("grant-inactive", DefaultSchedulerName, "demand-a", "Draining", now, "node-1"),
			wantReason:  ReasonGrantInactive,
			wantMessage: "NodeGroupGrant grant-inactive is not active, current phase is Draining",
		},
		{
			name:        "empty",
			grant:       newGrant("grant-empty", DefaultSchedulerName, "demand-a", "Active", now),
			wantReason:  ReasonGrantEmpty,
			wantMessage: "NodeGroupGrant grant-empty contains no nodes",
		},
	}

	invalidTimestamp := newGrant("grant-invalid", DefaultSchedulerName, "demand-a", "Active", now, "node-1")
	if err := unstructured.SetNestedField(invalidTimestamp.Object, "not-a-timestamp", "spec", "timestamp"); err != nil {
		t.Fatal(err)
	}
	missingTimestamp := newGrant("grant-missing-timestamp", DefaultSchedulerName, "demand-a", "Active", now, "node-1")
	unstructured.RemoveNestedField(missingTimestamp.Object, "spec", "timestamp")
	tests = append(tests, struct {
		name        string
		grant       *unstructured.Unstructured
		wantReason  string
		wantMessage string
	}{
		name:        "invalid timestamp",
		grant:       invalidTimestamp,
		wantReason:  ReasonInvalidTimestamp,
		wantMessage: "NodeGroupGrant grant-invalid has an invalid timestamp",
	}, struct {
		name        string
		grant       *unstructured.Unstructured
		wantReason  string
		wantMessage string
	}{
		name:        "missing timestamp",
		grant:       missingTimestamp,
		wantReason:  ReasonInvalidTimestamp,
		wantMessage: "NodeGroupGrant grant-missing-timestamp has an invalid timestamp",
	})

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			manager := newManager(nil, DefaultSchedulerName)
			manager.now = func() time.Time { return now }
			markManagerReady(manager)
			manager.addOrUpdate(test.grant)

			result := manager.NodeAllowed("demand-a", "node-1")
			if result.Available || result.Allowed || result.Reason != test.wantReason || result.Message != test.wantMessage {
				t.Fatalf("unexpected result: %#v", result)
			}
		})
	}
}

func TestManagerIgnoresGrantWithoutMatchingMetadata(t *testing.T) {
	now := time.Date(2026, time.August, 21, 10, 0, 0, 0, time.UTC)
	manager := newManager(nil, DefaultSchedulerName)
	manager.now = func() time.Time { return now }
	markManagerReady(manager)

	otherScheduler := newGrant("grant-other", "other-scheduler", "demand-a", "Active", now, "node-1")
	missingLabel := newGrant("grant-missing-label", DefaultSchedulerName, "demand-a", "Active", now, "node-1")
	missingLabel.SetLabels(nil)
	if err := unstructured.SetNestedField(missingLabel.Object, "demand-a", "spec", "demandRef"); err != nil {
		t.Fatal(err)
	}
	manager.addOrUpdate(otherScheduler)
	manager.addOrUpdate(missingLabel)

	result := manager.NodeAllowed("demand-a", "node-1")
	if result.Reason != ReasonGrantNotFound {
		t.Fatalf("expected grants with wrong scheduler or missing label to be ignored, got %#v", result)
	}
}

func markManagerReady(manager *Manager) {
	manager.mu.Lock()
	defer manager.mu.Unlock()
	manager.ready = true
	manager.publishLocked()
}

func assertAllowed(t *testing.T, manager *Manager, demandRef, nodeName string, want bool) {
	t.Helper()
	result := manager.NodeAllowed(demandRef, nodeName)
	if !result.Available || result.Allowed != want || result.Reason != ReasonGrantAvailable {
		t.Errorf("NodeAllowed(%q, %q) = %#v, want available:true allowed:%t", demandRef, nodeName, result, want)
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
