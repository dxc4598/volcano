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
	"sync"
	"sync/atomic"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	dynamicinformer "k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
)

const DefaultSchedulerName = "volcano"

// NodeGroupGrantGVR identifies the cluster-scoped NodeGroupGrant resource.
var NodeGroupGrantGVR = schema.GroupVersionResource{
	Group:    "scheduling.platform.example.io",
	Version:  "v1alpha1",
	Resource: "nodegroupgrants",
}

type grantSnapshot struct {
	ready bool
	nodes map[string]struct{}
}

// Manager watches NodeGroupGrant resources and publishes an immutable union of
// node names from grants assigned to this scheduler.
type Manager struct {
	schedulerName string
	informer      cache.SharedIndexInformer

	mu       sync.Mutex
	ready    bool
	grants   map[string]map[string]struct{}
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
		grants:        make(map[string]map[string]struct{}),
	}
	manager.snapshot.Store(&grantSnapshot{nodes: map[string]struct{}{}})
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
	nodeCount := len(m.snapshot.Load().nodes)
	grantCount := len(m.grants)
	m.mu.Unlock()

	klog.Infof("NodeGroupGrant informer cache synced: scheduler=%s, grants=%d, allowedNodes=%d",
		m.schedulerName, grantCount, nodeCount)
}

// NodeAllowed returns whether the informer is ready and whether nodeName is
// present in the union of all matching NodeGroupGrant objects.
func (m *Manager) NodeAllowed(nodeName string) (ready, allowed bool) {
	snapshot := m.snapshot.Load()
	if snapshot == nil || !snapshot.ready {
		return false, false
	}
	_, allowed = snapshot.nodes[nodeName]
	return true, allowed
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
	m.grants[key] = nodes
	m.publishLocked()
	m.mu.Unlock()

	klog.V(3).Infof("Applied NodeGroupGrant %s: scheduler=%s, nodes=%d", key, schedulerName, len(nodes))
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
	nodes := make(map[string]struct{})
	for _, grantNodes := range m.grants {
		for nodeName := range grantNodes {
			nodes[nodeName] = struct{}{}
		}
	}
	m.snapshot.Store(&grantSnapshot{ready: m.ready, nodes: nodes})
}
