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
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	dynamicinformer "k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
)

const (
	DefaultSchedulerName = "volcano"
	DemandRefKey         = "scheduling.platform.example.io/demandRef"
	GrantHeartbeatTTL    = 5 * time.Minute

	ReasonDemandRefMissing   = "NodeGroupDemandRefMissing"
	ReasonGrantNotFound      = "NodeGroupGrantNotFound"
	ReasonGrantInactive      = "NodeGroupGrantInactive"
	ReasonHeartbeatExpired   = "NodeGroupGrantHeartbeatExpired"
	ReasonInvalidTimestamp   = "NodeGroupGrantInvalidTimestamp"
	ReasonGrantEmpty         = "NodeGroupGrantEmpty"
	ReasonGrantCacheNotReady = "NodeGroupGrantCacheNotReady"
	ReasonGrantAvailable     = "NodeGroupGrantAvailable"
)

// NodeGroupGrantGVR identifies the cluster-scoped NodeGroupGrant resource.
var NodeGroupGrantGVR = schema.GroupVersionResource{
	Group:    "scheduling.platform.example.io",
	Version:  "v1alpha1",
	Resource: "nodegroupgrants",
}

type grantSnapshot struct {
	ready          bool
	grantsByDemand map[string][]grantInfo
}

type grantInfo struct {
	demandRef      string
	name           string
	phase          string
	timestampValid bool
	expiresAt      time.Time
	nodes          map[string]struct{}
}

// GrantResult describes both PodGroup-level grant availability and the
// node-specific predicate decision. Reason values are stable API identifiers;
// Message is intended for users and events.
type GrantResult struct {
	Available bool
	Allowed   bool
	Reason    string
	Message   string
}

// Manager watches NodeGroupGrant resources and publishes immutable grant
// snapshots indexed by the NodeGroupDemand name in the demandRef label.
type Manager struct {
	schedulerName string
	informer      cache.SharedIndexInformer
	now           func() time.Time

	mu       sync.Mutex
	ready    bool
	grants   map[string]grantInfo
	snapshot atomic.Pointer[grantSnapshot]
}

// NewManager creates a NodeGroupGrant manager backed by a dynamic informer.
func NewManager(client dynamic.Interface, schedulerName string) (*Manager, error) {
	factory := dynamicinformer.NewFilteredDynamicSharedInformerFactory(
		client,
		0,
		metav1.NamespaceAll,
		nil,
	)
	informer := factory.ForResource(NodeGroupGrantGVR).Informer()
	manager := newManager(informer, schedulerName)

	if _, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: manager.addOrUpdate,
		UpdateFunc: func(_, newObj interface{}) {
			manager.addOrUpdate(newObj)
		},
		DeleteFunc: manager.delete,
	}); err != nil {
		return nil, fmt.Errorf("register NodeGroupGrant informer handlers: %w", err)
	}

	return manager, nil
}

func newManager(informer cache.SharedIndexInformer, schedulerName string) *Manager {
	manager := &Manager{
		schedulerName: schedulerName,
		informer:      informer,
		now:           time.Now,
		grants:        make(map[string]grantInfo),
	}
	manager.snapshot.Store(&grantSnapshot{grantsByDemand: map[string][]grantInfo{}})
	return manager
}

// Run starts the informer. Until its initial list has synchronized, the
// manager remains not ready so the predicate fails closed.
func (m *Manager) Run(stopCh <-chan struct{}) {
	go m.informer.Run(stopCh)
	if !cache.WaitForCacheSync(stopCh, m.informer.HasSynced) {
		klog.Error("Failed to sync NodeGroupGrant informer cache")
		return
	}

	m.mu.Lock()
	m.ready = true
	m.publishLocked()
	demandCount := len(m.snapshot.Load().grantsByDemand)
	grantCount := len(m.grants)
	m.mu.Unlock()

	klog.Infof("NodeGroupGrant informer cache synced: scheduler=%s, grants=%d, demands=%d",
		m.schedulerName, grantCount, demandCount)
}

// NodeAllowed returns a structured grant evaluation for demandRef. When
// nodeName is empty, Allowed is not meaningful and the result can be used for
// PodGroup-level feedback.
func (m *Manager) NodeAllowed(demandRef, nodeName string) GrantResult {
	snapshot := m.snapshot.Load()
	if snapshot == nil || !snapshot.ready {
		return GrantResult{
			Reason:  ReasonGrantCacheNotReady,
			Message: "NodeGroupGrant cache is not ready",
		}
	}

	grants := snapshot.grantsByDemand[demandRef]
	if len(grants) == 0 {
		return GrantResult{
			Reason:  ReasonGrantNotFound,
			Message: fmt.Sprintf("No NodeGroupGrant found for demand %q", demandRef),
		}
	}

	allowedNodes := make(map[string]struct{})
	availableGrants := make([]string, 0, len(grants))
	now := m.now()
	for _, grant := range grants {
		if grant.phase != "Active" || !grant.timestampValid || now.After(grant.expiresAt) || len(grant.nodes) == 0 {
			continue
		}
		availableGrants = append(availableGrants, grant.name)
		for name := range grant.nodes {
			allowedNodes[name] = struct{}{}
		}
	}

	if len(availableGrants) > 0 {
		_, allowed := allowedNodes[nodeName]
		return GrantResult{
			Available: true,
			Allowed:   allowed,
			Reason:    ReasonGrantAvailable,
			Message:   availableMessage(demandRef, availableGrants, len(allowedNodes)),
		}
	}

	// grants is sorted by name when the snapshot is published. Choosing the
	// first entry keeps diagnostics stable if several unusable grants exist.
	return unavailableGrantResult(grants[0], now)
}

func availableMessage(demandRef string, grantNames []string, nodeCount int) string {
	if len(grantNames) == 1 {
		return fmt.Sprintf("NodeGroupGrant %s is active and contains %d nodes", grantNames[0], nodeCount)
	}
	return fmt.Sprintf("%d active NodeGroupGrants for demand %s contain %d unique nodes: %s",
		len(grantNames), demandRef, nodeCount, strings.Join(grantNames, ", "))
}

func unavailableGrantResult(grant grantInfo, now time.Time) GrantResult {
	if grant.phase != "Active" {
		phase := grant.phase
		if phase == "" {
			phase = "Unknown"
		}
		return GrantResult{
			Reason:  ReasonGrantInactive,
			Message: fmt.Sprintf("NodeGroupGrant %s is not active, current phase is %s", grant.name, phase),
		}
	}
	if !grant.timestampValid {
		return GrantResult{
			Reason:  ReasonInvalidTimestamp,
			Message: fmt.Sprintf("NodeGroupGrant %s has an invalid timestamp", grant.name),
		}
	}
	if now.After(grant.expiresAt) {
		return GrantResult{
			Reason: ReasonHeartbeatExpired,
			Message: fmt.Sprintf(
				"NodeGroupGrant %s for demand %s expired at %s; waiting for the platform controller to refresh it",
				grant.name, grant.demandRef, grant.expiresAt.UTC().Format(time.RFC3339)),
		}
	}
	return GrantResult{
		Reason:  ReasonGrantEmpty,
		Message: fmt.Sprintf("NodeGroupGrant %s contains no nodes", grant.name),
	}
}

func (m *Manager) addOrUpdate(obj interface{}) {
	grant, ok := obj.(*unstructured.Unstructured)
	if !ok {
		klog.Errorf("Ignoring unexpected NodeGroupGrant object type %T", obj)
		return
	}

	key, err := cache.MetaNamespaceKeyFunc(grant)
	if err != nil {
		klog.Errorf("Failed to get key for NodeGroupGrant: %v", err)
		return
	}

	schedulerName, found, err := unstructured.NestedString(grant.Object, "spec", "schedulerName")
	if err != nil {
		klog.Errorf("NodeGroupGrant %s has invalid spec.schedulerName: %v", key, err)
	}
	if err != nil || !found || schedulerName != m.schedulerName {
		m.removeGrant(key)
		return
	}
	demandRef := grant.GetLabels()[DemandRefKey]
	if demandRef == "" {
		klog.V(3).Infof("Ignoring NodeGroupGrant %s without label %s", key, DemandRefKey)
		m.removeGrant(key)
		return
	}
	phase, found, err := unstructured.NestedString(grant.Object, "status", "phase")
	if err != nil {
		klog.Errorf("NodeGroupGrant %s has invalid status.phase: %v", key, err)
	}
	if err != nil || !found {
		phase = ""
	}
	timestamp, found, err := unstructured.NestedString(grant.Object, "spec", "timestamp")
	if err != nil {
		klog.Errorf("NodeGroupGrant %s has invalid spec.timestamp: %v", key, err)
	}
	timestampValid := err == nil && found
	heartbeat := time.Time{}
	if timestampValid {
		heartbeat, err = time.Parse(time.RFC3339, timestamp)
		timestampValid = err == nil
	}
	if found && err != nil {
		klog.Errorf("NodeGroupGrant %s has malformed spec.timestamp %q: %v", key, timestamp, err)
	}
	expiresAt := time.Time{}
	if timestampValid {
		expiresAt = heartbeat.Add(GrantHeartbeatTTL)
	}

	nodes := make(map[string]struct{})
	items, found, err := unstructured.NestedSlice(grant.Object, "spec", "nodes")
	if err != nil {
		klog.Errorf("NodeGroupGrant %s has invalid spec.nodes: %v", key, err)
	} else if found {
		for _, item := range items {
			node, ok := item.(map[string]interface{})
			if !ok {
				continue
			}
			name, ok := node["name"].(string)
			if ok && name != "" {
				nodes[name] = struct{}{}
			}
		}
	}

	m.mu.Lock()
	m.grants[key] = grantInfo{
		demandRef:      demandRef,
		name:           grant.GetName(),
		phase:          phase,
		timestampValid: timestampValid,
		expiresAt:      expiresAt,
		nodes:          nodes,
	}
	m.publishLocked()
	m.mu.Unlock()

	expiresAtMessage := "<invalid>"
	if timestampValid {
		expiresAtMessage = expiresAt.Format(time.RFC3339)
	}
	klog.V(3).Infof("Applied NodeGroupGrant %s: scheduler=%s, demandRef=%s, phase=%s, timestampValid=%t, nodes=%d, expiresAt=%s",
		key, schedulerName, demandRef, phase, timestampValid, len(nodes), expiresAtMessage)
}

func (m *Manager) delete(obj interface{}) {
	key, err := cache.DeletionHandlingMetaNamespaceKeyFunc(obj)
	if err != nil {
		klog.Errorf("Failed to get key for deleted NodeGroupGrant: %v", err)
		return
	}
	m.removeGrant(key)
}

func (m *Manager) removeGrant(key string) {
	m.mu.Lock()
	if _, found := m.grants[key]; found {
		delete(m.grants, key)
		m.publishLocked()
	}
	m.mu.Unlock()
}

func (m *Manager) publishLocked() {
	grantsByDemand := make(map[string][]grantInfo)
	for _, grant := range m.grants {
		grantsByDemand[grant.demandRef] = append(grantsByDemand[grant.demandRef], grant)
	}
	for demandRef := range grantsByDemand {
		sort.Slice(grantsByDemand[demandRef], func(i, j int) bool {
			return grantsByDemand[demandRef][i].name < grantsByDemand[demandRef][j].name
		})
	}
	m.snapshot.Store(&grantSnapshot{ready: m.ready, grantsByDemand: grantsByDemand})
}
