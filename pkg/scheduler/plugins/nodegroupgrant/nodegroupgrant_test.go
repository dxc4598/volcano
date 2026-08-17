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

	"volcano.sh/volcano/pkg/scheduler/api"
)

type staticGrantReader struct {
	ready bool
	nodes map[string]struct{}
}

func (r staticGrantReader) NodeAllowed(nodeName string) (bool, bool) {
	_, allowed := r.nodes[nodeName]
	return r.ready, allowed
}

func TestPredicate(t *testing.T) {
	task := &api.TaskInfo{Namespace: "default", Name: "test-pod"}
	node := &api.NodeInfo{Name: "node-1"}

	tests := []struct {
		name       string
		reader     GrantReader
		wantReason string
	}{
		{
			name:   "allowed node",
			reader: staticGrantReader{ready: true, nodes: map[string]struct{}{"node-1": {}}},
		},
		{
			name:       "cache not ready",
			reader:     staticGrantReader{ready: false, nodes: map[string]struct{}{}},
			wantReason: reasonNotReady,
		},
		{
			name:       "node not granted",
			reader:     staticGrantReader{ready: true, nodes: map[string]struct{}{"node-2": {}}},
			wantReason: reasonNotAllowed,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			plugin := &nodeGroupGrantPlugin{reader: test.reader}
			err := plugin.predicateFn()(task, node)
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
