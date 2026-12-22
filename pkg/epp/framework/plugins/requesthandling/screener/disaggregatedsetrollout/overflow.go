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

package disaggregatedsetrollout

import (
	"context"
	"fmt"
	"math"
	"sort"

	"k8s.io/apimachinery/pkg/labels"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkfc "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/flowcontrol"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/util/rendezvous"
)

// overflowGuard is one role whose endpoints must have room, the filter that
// decides it, and the same plugin as a saturation detector when it is one.
type overflowGuard struct {
	role       string
	filter     fwksched.Filter
	saturation fwkfc.SaturationDetector
}

func (c *Screener) resolveOverflowGuard() error {
	if c.config.RevisionGating == nil || c.config.RevisionGating.Overflow == nil {
		return nil
	}
	overflow := c.config.RevisionGating.Overflow
	extraOffset := 0
	if overflow.GuardPluginName != "" {
		extraOffset = 1
	}
	c.overflowGuards = nil
	for i, configured := range overflow.guards() {
		field := "revisionGating.overflow.guardPluginName"
		if i >= extraOffset {
			field = fmt.Sprintf("revisionGating.overflow.guards[%d].guardPluginName", i-extraOffset)
		}
		filter, err := rendezvous.ResolveGuard(c.handle, configured.GuardPluginName, field)
		if err != nil {
			return err
		}
		saturation, _ := c.handle.Plugin(configured.GuardPluginName).(fwkfc.SaturationDetector)
		if c.leastLoaded() && saturation == nil {
			return fmt.Errorf("%s: plugin %q is not a saturation detector, which prefixCache.fallback %s requires",
				field, configured.GuardPluginName, CacheFallbackLeastLoaded)
		}
		c.overflowGuards = append(c.overflowGuards, overflowGuard{role: configured.Role, filter: filter, saturation: saturation})
	}
	return nil
}

// leastLoaded reports whether cacheFirst requests without a usable cache lead
// go to the least saturated revision.
func (c *Screener) leastLoaded() bool {
	return c.prefixCache != nil && c.prefixCache.Fallback == CacheFallbackLeastLoaded
}

// guardEndpoints groups the in-scope endpoints of every guarded role by
// revision and role.
func (c *Screener) guardEndpoints(endpoints []fwksched.Endpoint) map[string]map[string][]fwksched.Endpoint {
	byRevision := map[string]map[string][]fwksched.Endpoint{}
	for _, endpoint := range endpoints {
		revision, role := c.guardedRevisionRole(endpoint)
		if revision == "" {
			continue
		}
		if byRevision[revision] == nil {
			byRevision[revision] = map[string][]fwksched.Endpoint{}
		}
		byRevision[revision][role] = append(byRevision[revision][role], endpoint)
	}
	return byRevision
}

// revisionHasRoom reports whether every guard admits at least one endpoint of
// its role in revision. A revision with no endpoint of a guarded role in the
// pool has no room, for example while its Pods are still counted Ready but
// gone from the pool.
func (c *Screener) revisionHasRoom(ctx context.Context, request *fwksched.InferenceRequest,
	byRevision map[string]map[string][]fwksched.Endpoint, revision string) bool {
	for _, guard := range c.overflowGuards {
		candidates := byRevision[revision][guard.role]
		if len(candidates) == 0 || len(guard.filter.Filter(ctx, request, candidates)) == 0 {
			return false
		}
	}
	return true
}

// overflowRevision returns chosen, or, when overflow is configured and some
// guard admits no endpoint of its role in chosen, the revision pick selects
// among those where every guard admits one. When no revision has room, chosen
// is kept: moving would not help.
func (c *Screener) overflowRevision(ctx context.Context, request *fwksched.InferenceRequest, endpoints []fwksched.Endpoint,
	shares map[string]float64, chosen string, pick func(withRoom map[string]float64) string) string {
	if len(c.overflowGuards) == 0 || chosen == "" {
		return chosen
	}
	byRevision := c.guardEndpoints(endpoints)
	hasRoom := func(revision string) bool { return c.revisionHasRoom(ctx, request, byRevision, revision) }
	return rendezvous.Overflow(chosen, shares, hasRoom, pick)
}

// leastLoadedTolerance treats loads this close as equal, so idle revisions
// split by share instead of all landing on one.
const leastLoadedTolerance = 1e-9

// leastLoadedRevision returns the covered revision with the lowest load,
// preferring revisions with room. A revision's load is the highest
// saturation any guard reports over its endpoints of the guard's role, so a
// full decode counts as much as a full prefill. Revisions within
// leastLoadedTolerance of the lowest load are split by pick over their shares.
func (c *Screener) leastLoadedRevision(ctx context.Context, request *fwksched.InferenceRequest, endpoints []fwksched.Endpoint,
	shares map[string]float64, pick func(within map[string]float64) string) string {
	byRevision := c.guardEndpoints(endpoints)
	loads := make(map[string]float64, len(shares))
	withRoom := make(map[string]float64, len(shares))
	for revision, share := range shares {
		if share <= 0 {
			continue
		}
		loads[revision] = c.revisionLoad(ctx, byRevision[revision])
		if c.revisionHasRoom(ctx, request, byRevision, revision) {
			withRoom[revision] = share
		}
	}
	candidates := withRoom
	if len(candidates) == 0 {
		candidates = make(map[string]float64, len(loads))
		for revision := range loads {
			candidates[revision] = shares[revision]
		}
	}
	lowest := math.Inf(1)
	for revision := range candidates {
		lowest = min(lowest, loads[revision])
	}
	tied := make(map[string]float64, len(candidates))
	for revision, share := range candidates {
		if loads[revision] <= lowest+leastLoadedTolerance {
			tied[revision] = share
		}
	}
	return pick(tied)
}

// revisionLoad is the highest saturation the guards report for one revision's
// endpoints, or +Inf when a guarded role has no endpoint there.
func (c *Screener) revisionLoad(ctx context.Context, byRole map[string][]fwksched.Endpoint) float64 {
	load := 0.0
	for _, guard := range c.overflowGuards {
		candidates := byRole[guard.role]
		if len(candidates) == 0 || guard.saturation == nil {
			return math.Inf(1)
		}
		views := make([]fwkdl.Endpoint, 0, len(candidates))
		for _, candidate := range candidates {
			views = append(views, schedulingEndpointView{candidate})
		}
		load = max(load, guard.saturation.Saturation(ctx, views))
	}
	return load
}

// schedulingEndpointView presents a scheduling endpoint snapshot as the
// datalayer endpoint a saturation detector reads. The detector only reads
// metadata and attributes; updates are dropped.
type schedulingEndpointView struct {
	fwksched.Endpoint
}

func (v schedulingEndpointView) GetAttributes() fwkdl.AttributeMap      { return v.Endpoint }
func (v schedulingEndpointView) UpdateMetadata(*fwkdl.EndpointMetadata) {}
func (v schedulingEndpointView) UpdateMetrics(*fwkdl.Metrics)           {}

// guardedRevisionRole returns the revision and role of an in-scope endpoint
// of a guarded role, or "" for any other endpoint. Out-of-scope endpoints are
// not counted in the shares, so they must not count as room.
func (c *Screener) guardedRevisionRole(endpoint fwksched.Endpoint) (string, string) {
	if endpoint == nil {
		return "", ""
	}
	metadata := endpoint.GetMetadata()
	if metadata == nil {
		return "", ""
	}
	role := metadata.Labels[c.roleLabelKey]
	guarded := false
	for _, guard := range c.overflowGuards {
		if guard.role == role {
			guarded = true
			break
		}
	}
	if !guarded {
		return "", ""
	}
	if c.scope != nil && !c.scope.Matches(labels.Set(metadata.Labels)) {
		return "", ""
	}
	return metadata.Labels[c.revisionLabelKey], role
}

// drawWithin rescales draw from revision's slice of the pickWeightedRevision
// layout back to [0, 1), so the overflow pick spreads over the remaining
// revisions by their shares instead of landing at the start of the layout.
func drawWithin(shares map[string]float64, revision string, draw float64) float64 {
	revisions := make([]string, 0, len(shares))
	total := 0.0
	for r, share := range shares {
		revisions = append(revisions, r)
		total += share
	}
	sort.Strings(revisions)
	low := 0.0
	for _, r := range revisions {
		if r == revision {
			if shares[r] <= 0 || total <= 0 {
				return draw
			}
			rescaled := (draw*total - low) / shares[r]
			return min(max(rescaled, 0), 1-1e-12)
		}
		low += shares[r]
	}
	return draw
}
