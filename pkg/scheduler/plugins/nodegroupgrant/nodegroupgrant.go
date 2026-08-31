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

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"volcano.sh/apis/pkg/apis/scheduling"
	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/framework"
)

const (
	PluginName              = "nodegroupgrant"
	PodGroupConditionType   = scheduling.PodGroupConditionType("NodeGroupGrantReady")
	reasonNodeNotAllowed    = "node is not listed in an active NodeGroupGrant for the referenced demand"
	messageDemandRefMissing = "PodGroup must set label " + DemandRefKey
)

// GrantReader provides the current NodeGroupGrant allow-list snapshot.
type GrantReader interface {
	NodeAllowed(demandRef, nodeName string) GrantResult
}

type unavailableReader struct{}

func (unavailableReader) NodeAllowed(string, string) GrantResult {
	return GrantResult{Reason: ReasonGrantCacheNotReady, Message: "NodeGroupGrant cache is not ready"}
}

var (
	defaultReaderMu sync.RWMutex
	defaultReader   GrantReader = unavailableReader{}
)

// SetDefaultReader connects scheduler lifecycle management to plugin instances.
func SetDefaultReader(reader GrantReader) {
	defaultReaderMu.Lock()
	defer defaultReaderMu.Unlock()
	if reader == nil {
		defaultReader = unavailableReader{}
		return
	}
	defaultReader = reader
}

type nodeGroupGrantPlugin struct {
	reader GrantReader
}

// New returns the built-in NodeGroupGrant predicate plugin.
func New(framework.Arguments) framework.Plugin {
	defaultReaderMu.RLock()
	reader := defaultReader
	defaultReaderMu.RUnlock()
	return &nodeGroupGrantPlugin{reader: reader}
}

func (p *nodeGroupGrantPlugin) Name() string {
	return PluginName
}

func (p *nodeGroupGrantPlugin) OnSessionOpen(ssn *framework.Session) {
	ssn.AddPredicateFn(p.Name(), p.predicateFn(ssn))
}

func (p *nodeGroupGrantPlugin) OnSessionClose(ssn *framework.Session) {
	for _, job := range ssn.Jobs {
		if job.PodGroup == nil {
			continue
		}

		result := p.resultForJob(job)
		status := v1.ConditionFalse
		eventType := v1.EventTypeWarning
		if result.Available {
			status = v1.ConditionTrue
			eventType = v1.EventTypeNormal
		}
		if !nodeGroupGrantConditionChanged(job.PodGroup, status, result.Reason) {
			continue
		}

		condition := &scheduling.PodGroupCondition{
			Type:               PodGroupConditionType,
			Status:             status,
			LastTransitionTime: metav1.Now(),
			TransitionID:       string(ssn.UID),
			Reason:             result.Reason,
			Message:            result.Message,
		}
		if err := ssn.UpdatePodGroupCondition(job, condition); err != nil {
			klog.Errorf("Failed to update job <%s/%s> NodeGroupGrant condition: %v",
				job.Namespace, job.Name, err)
			continue
		}
		ssn.RecordPodGroupEvent(job.PodGroup, eventType, result.Reason, result.Message)
	}
}

func (p *nodeGroupGrantPlugin) predicateFn(ssn *framework.Session) api.PredicateFn {
	return func(task *api.TaskInfo, node *api.NodeInfo) error {
		demandRef := demandRefForTask(ssn, task)
		if demandRef == "" {
			return reject(task, node, messageDemandRefMissing)
		}
		result := p.reader.NodeAllowed(demandRef, node.Name)
		if result.Available && result.Allowed {
			return nil
		}

		message := result.Message
		if result.Available {
			message = fmt.Sprintf("node %s %s for demand %s", node.Name, reasonNodeNotAllowed, demandRef)
		}
		klog.V(4).Infof("NodeGroupGrant rejected task %s/%s on node %s: reason=%s, message=%s",
			task.Namespace, task.Name, node.Name, result.Reason, message)
		return reject(task, node, message)
	}
}

func demandRefForTask(ssn *framework.Session, task *api.TaskInfo) string {
	if job, found := ssn.Jobs[task.Job]; found && job.PodGroup != nil {
		return job.PodGroup.Labels[DemandRefKey]
	}
	return ""
}

func (p *nodeGroupGrantPlugin) resultForJob(job *api.JobInfo) GrantResult {
	demandRef := job.PodGroup.Labels[DemandRefKey]
	if demandRef == "" {
		return GrantResult{
			Reason:  ReasonDemandRefMissing,
			Message: messageDemandRefMissing,
		}
	}
	return p.reader.NodeAllowed(demandRef, "")
}

func nodeGroupGrantConditionChanged(podGroup *api.PodGroup, status v1.ConditionStatus, reason string) bool {
	for _, condition := range podGroup.Status.Conditions {
		if condition.Type == PodGroupConditionType {
			return condition.Status != status || condition.Reason != reason
		}
	}
	return true
}

func reject(task *api.TaskInfo, node *api.NodeInfo, reason string) error {
	return api.NewFitErrWithStatus(task, node, &api.Status{
		Code:   api.UnschedulableAndUnresolvable,
		Reason: reason,
		Plugin: PluginName,
	})
}
