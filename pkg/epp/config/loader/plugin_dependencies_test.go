/*
Copyright 2026 The llm-d Authors.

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

package loader

import (
	"slices"
	"testing"
)

type dependencyGuard struct {
	Role  string `json:"role"`
	Guard string `json:"guard" pluginRef:""`
}

type dependencyParams struct {
	Guard  string             `json:"guard" pluginRef:""`
	Guards []dependencyGuard  `json:"guards"`
	Ptrs   []*dependencyGuard `json:"ptrs"`
}

// Plugin references inside a list of structs are dependencies too, so a
// plugin is created after every plugin such a list names.
func TestFindPluginDependenciesReadsListsOfStructs(t *testing.T) {
	got := findPluginDependencies(&dependencyParams{
		Guard:  "a",
		Guards: []dependencyGuard{{Role: "decode", Guard: "b"}, {Role: "encode"}},
		Ptrs:   []*dependencyGuard{nil, {Guard: "c"}},
	})
	slices.Sort(got)
	if want := []string{"a", "b", "c"}; !slices.Equal(got, want) {
		t.Fatalf("dependencies = %v, want %v", got, want)
	}
}
