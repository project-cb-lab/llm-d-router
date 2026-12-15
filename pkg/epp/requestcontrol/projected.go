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

package requestcontrol

import (
	"context"
	"sync"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/log"

	errcommon "github.com/llm-d/llm-d-router/pkg/common/error"
	"github.com/llm-d/llm-d-router/pkg/epp/datalayer"
	dl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	"github.com/llm-d/llm-d-router/pkg/epp/handlers"
)

type projectedGuard interface {
	PaceProjected(int, fwksched.Endpoint) time.Time
	ProjectedAdmissionProducer() string
	EligibleForDispatch([]dl.Endpoint, []fwksched.Endpoint, float64) []fwksched.Endpoint
}

type dispatchCharge interface {
	fwkrh.PreRequest
	CancelDispatch(string)
}

// Preparation runs outside the queue loop. Only the processor picks and charges.
type projectedDispatch struct {
	retryAt    time.Time
	ctx        context.Context
	d          *Director
	req        *handlers.RequestContext
	guard      projectedGuard
	mu         sync.Mutex
	stopped    bool
	waited     bool
	cancel     context.CancelFunc
	prepared   chan struct{}
	refresh    time.Time
	candidates []fwksched.Endpoint
	result     *fwksched.SchedulingResult
	charge     dispatchCharge
	err        error
	denier     string
}

func newProjectedDispatch(ctx context.Context, d *Director, req *handlers.RequestContext, g projectedGuard) *projectedDispatch {
	return &projectedDispatch{ctx: ctx, d: d, req: req, guard: g}
}

func (p *projectedDispatch) Prepare() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.stopped && p.prepared == nil {
		p.start()
	}
}

// start requires mu. The tokenizer reuses the rendered input on refresh.
func (p *projectedDispatch) start() {
	ctx, cancel := context.WithCancel(p.ctx)
	p.cancel = cancel
	p.prepared = make(chan struct{})
	go func() {
		defer close(p.prepared)
		defer cancel()
		p.candidates, p.err = p.d.prepareCandidates(ctx, p.req)
		p.refresh = time.Now().Add(250 * time.Millisecond)
	}()
}

func (p *projectedDispatch) TryDispatch(pool []dl.Endpoint, ceiling float64) (ready, blocked bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopped || p.ctx.Err() != nil || time.Now().Before(p.retryAt) {
		return false, false
	}
	if p.prepared != nil {
		select {
		case <-p.prepared:
		default:
			return false, false
		}
	}
	if p.prepared == nil || time.Now().After(p.refresh) {
		p.start()
		return false, false
	}
	if p.err != nil {
		return true, false
	}
	request := p.req.SchedulingRequest
	if request.Body.TokenizedRequest.TokenCount() == 0 || request.RequestID == "" {
		p.err = errcommon.Error{Code: errcommon.ResourceExhausted, Msg: "missing input for projected admission"}
		return true, false
	}
	eligible := p.guard.EligibleForDispatch(pool, p.candidates, ceiling)
	if len(eligible) == 0 {
		p.waited = true
		return false, true
	}
	// A load change can make a previously blocked estimate fit. Check the
	// prefix again before giving credit for the old hit.
	if p.waited {
		p.waited = false
		p.start()
		return false, false
	}
	if p.err = p.d.admitCandidates(p.ctx, p.req, eligible, &p.denier); p.err != nil {
		return true, false
	}
	p.result, p.err = p.d.scheduleCandidates(p.ctx, p.req, eligible)
	if p.err != nil {
		return true, false
	}
	target := p.result.PrimaryEndpoint()
	if target == nil || len(p.result.ProfileResults) != 1 {
		p.err = errcommon.Error{Code: errcommon.Internal, Msg: "projected admission requires a single target"}
		return true, false
	}
	if len(p.guard.EligibleForDispatch(pool, []fwksched.Endpoint{target}, ceiling)) == 0 {
		p.waited = true
		return false, true
	}
	// Commit the producer's normal charge once, before the queue wakes the
	// waiter. First byte and end of stream use the regular release paths.
	for _, plugin := range p.d.requestControlPlugins.preRequestPlugins {
		if plugin.TypedName().Name == p.guard.ProjectedAdmissionProducer() {
			charge, ok := plugin.(dispatchCharge)
			if !ok {
				break
			}
			// A paced request stays on its original queue. Recheck the prefix
			// after waiting. A cancelled attempt consumes only this window.
			p.retryAt = p.guard.PaceProjected(request.Objectives.Priority, target)
			if !p.retryAt.IsZero() {
				p.waited = true
				return false, false
			}
			p.charge = charge
			scoped, violations := datalayer.ScopeRequest(log.FromContext(p.ctx), fwkrh.PreRequestExtensionPoint, plugin, request)
			p.err = plugin.PreRequest(p.ctx, scoped, p.result)
			if p.err == nil {
				p.err = violations.Write()
			}
			return true, false
		}
	}
	p.err = errcommon.Error{Code: errcommon.Internal, Msg: "missing projected admission producer"}
	return true, false
}

// Cancellation may win while the processor is selecting or preparing this
// request. Stop future attempts and join preparation before releasing state.
func (p *projectedDispatch) finish() {
	p.mu.Lock()
	p.stopped = true
	p.mu.Unlock()
	if p.prepared != nil {
		p.cancel()
		<-p.prepared
	}
}

func (p *projectedDispatch) rollback() {
	if p.charge != nil {
		p.charge.CancelDispatch(p.req.SchedulingRequest.RequestID)
	}
}
