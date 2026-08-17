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
	"sync"

	"k8s.io/klog/v2"

	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/framework"
)

const (
	PluginName       = "nodegroupgrant"
	reasonNotReady   = "NodeGroupGrant cache is not ready"
	reasonNotAllowed = "node is not listed in any NodeGroupGrant"
)

// GrantReader provides the current NodeGroupGrant allow-list snapshot.
type GrantReader interface {
	NodeAllowed(nodeName string) (ready, allowed bool)
}

type unavailableReader struct{}

func (unavailableReader) NodeAllowed(string) (bool, bool) {
	return false, false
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
	ssn.AddPredicateFn(p.Name(), p.predicateFn())
}

func (p *nodeGroupGrantPlugin) OnSessionClose(*framework.Session) {}

func (p *nodeGroupGrantPlugin) predicateFn() api.PredicateFn {
	return func(task *api.TaskInfo, node *api.NodeInfo) error {
		ready, allowed := p.reader.NodeAllowed(node.Name)
		if ready && allowed {
			return nil
		}

		reason := reasonNotAllowed
		if !ready {
			reason = reasonNotReady
		}
		klog.V(4).Infof("NodeGroupGrant rejected task %s/%s on node %s: %s",
			task.Namespace, task.Name, node.Name, reason)
		return api.NewFitErrWithStatus(task, node, &api.Status{
			Code:   api.UnschedulableAndUnresolvable,
			Reason: reason,
			Plugin: PluginName,
		})
	}
}
