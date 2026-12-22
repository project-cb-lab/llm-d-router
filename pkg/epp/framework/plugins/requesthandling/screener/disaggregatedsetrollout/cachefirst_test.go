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
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/labels"

	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrprefix "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/prefix"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/flowcontrol/saturationdetector/concurrency"
)

const (
	testDecodeGuardName = "decode-guard"
	// testDecodeGuardParams admits up to 4 requests per decode endpoint.
	testDecodeGuardParams = `{"maxConcurrency": 4, "headroom": 0, "failOpen": false}`
	testDecodeLimit       = 4
	// testSessions is how many chat sessions a test screens.
	testSessions = 64
)

var noSlack = 1.0

// cacheFirstConfig is prefix affinity with the cache step first and the share
// budget off, the configuration of option A.
func cacheFirstConfig(prefixCache RevisionPrefixCache) Config {
	prefixCache.Order = CacheOrderCacheFirst
	if prefixCache.ShareSlack == nil {
		prefixCache.ShareSlack = &noSlack
	}
	return prefixCacheConfig(prefixCache)
}

// withBothGuards adds overflow on the prefill and the decode guard.
func withBothGuards(config Config) Config {
	config.RevisionGating.Overflow = &RevisionOverflow{
		GuardPluginName: testGuardName,
		Guards:          []RevisionOverflowGuard{{Role: "decode", GuardPluginName: testDecodeGuardName}},
	}
	return config
}

// newTwoGuardScreener builds a seeded Screener whose handle holds the prefill
// guard testGuardName and the decode guard testDecodeGuardName.
func newTwoGuardScreener(t *testing.T, config Config) (*Screener, error) {
	t.Helper()
	if err := config.Validate(); err != nil {
		t.Fatal(err)
	}
	handle := fwkplugin.NewEppHandle(context.Background(), nil)
	for name, params := range map[string]string{testGuardName: testGuardParams, testDecodeGuardName: testDecodeGuardParams} {
		guard, err := concurrency.ConcurrencyDetectorFactory(name, json.NewDecoder(strings.NewReader(params)), handle)
		if err != nil {
			t.Fatal(err)
		}
		handle.AddPlugin(name, guard)
	}
	scope, err := labels.Parse(config.Scope.LabelSelector)
	if err != nil {
		t.Fatal(err)
	}
	screener := newScreener("test-screener", config, scope, handle)
	if err := screener.resolveOverflowGuard(); err != nil {
		return nil, err
	}
	seedCounts(t, screener, evenRevisions())
	return screener, nil
}

func mustTwoGuardScreener(t *testing.T, config Config) *Screener {
	t.Helper()
	screener, err := newTwoGuardScreener(t, config)
	if err != nil {
		t.Fatal(err)
	}
	return screener
}

// revisionState is one revision's prefill match and the requests in flight on
// its prefill and decode endpoint.
type revisionState struct {
	matchBlocks     int
	prefillRequests int64
	decodeRequests  int64
}

// statePool has one prefill and one decode endpoint per revision. Match info
// uses 16-token blocks.
func statePool(v1, v2 revisionState) []fwksched.Endpoint {
	pool := make([]fwksched.Endpoint, 0, 4)
	for revision, state := range map[string]revisionState{"v1": v1, "v2": v2} {
		prefill := loadedEndpoint(revision+"-prefill", revision, "prefill", state.prefillRequests)
		prefill.Put(attrprefix.PrefixCacheMatchInfoDataKey, attrprefix.NewPrefixCacheMatchInfo(state.matchBlocks, 64, 16))
		decode := loadedEndpoint(revision+"-decode", revision, "decode", state.decodeRequests)
		pool = append(pool, prefill, decode)
	}
	return pool
}

func other(revision string) string {
	if revision == "v1" {
		return "v2"
	}
	return "v1"
}

// firstTurn is the first request of chat session i, under a request ID unique
// to tag, so a request is never served the decision stored for an earlier
// request with the same ID.
func firstTurn(tag string, i int) *fwksched.InferenceRequest {
	request := sessionTurns(i)[0]
	request.Headers[reqcommon.RequestIDHeaderKey] = fmt.Sprintf("%s-%d", tag, i)
	return request
}

// keyRevision is where the share-weighted key places request on even shares.
func keyRevision(t *testing.T, screener *Screener, request *fwksched.InferenceRequest) string {
	t.Helper()
	return pickRendezvousRevision(map[string]float64{"v1": 0.5, "v2": 0.5}, mustKey(t, screener, request))
}

// A session whose prefix is cached on one revision stays there even when its
// key places it on the other: the case the share-weighted key gets wrong
// during a rollout.
func TestCacheFirstKeepsACachedSessionAgainstItsKey(t *testing.T) {
	resetMetrics(t)
	screener := newTestScreener(cacheFirstConfig(RevisionPrefixCache{}))
	seedCounts(t, screener, evenRevisions())
	for i := range testSessions {
		request := firstTurn(t.Name(), i)
		cachedOn := other(keyRevision(t, screener, request))
		state := map[string]revisionState{cachedOn: {matchBlocks: 10}}
		if got := screenedRevision(t, screener, request, statePool(state["v1"], state["v2"])); got != cachedOn {
			t.Fatalf("session %d: got %s, want %s, which holds its cached prefix", i, got, cachedOn)
		}
	}
	if got := selectionCount("v1", sourceCache) + selectionCount("v2", sourceCache); got != testSessions {
		t.Fatalf("cache selections = %v, want %d", got, testSessions)
	}
}

// The default order keeps today's behavior: the key decides keyed requests.
func TestKeyFirstStillFollowsTheKey(t *testing.T) {
	resetMetrics(t)
	screener := newTestScreener(prefixCacheConfig(RevisionPrefixCache{}))
	seedCounts(t, screener, evenRevisions())
	for i := range testSessions {
		request := firstTurn(t.Name(), i)
		want := keyRevision(t, screener, request)
		state := map[string]revisionState{other(want): {matchBlocks: 10}}
		if got := screenedRevision(t, screener, request, statePool(state["v1"], state["v2"])); got != want {
			t.Fatalf("session %d: got %s, want the keyed %s", i, got, want)
		}
	}
}

func TestCacheFirstWithoutALeadFollowsTheKey(t *testing.T) {
	resetMetrics(t)
	screener := newTestScreener(cacheFirstConfig(RevisionPrefixCache{MinLeadBlocks: 4}))
	seedCounts(t, screener, evenRevisions())
	for i := range testSessions {
		request := firstTurn(t.Name(), i)
		want := keyRevision(t, screener, request)
		// The other revision leads by 3 blocks, under minLeadBlocks.
		state := map[string]revisionState{other(want): {matchBlocks: 3}}
		if got := screenedRevision(t, screener, request, statePool(state["v1"], state["v2"])); got != want {
			t.Fatalf("session %d: got %s, want the keyed %s", i, got, want)
		}
	}
	if got := selectionCount("v1", sourcePrefix) + selectionCount("v2", sourcePrefix); got != testSessions {
		t.Fatalf("prefix selections = %v, want %d", got, testSessions)
	}
}

func TestCacheFirstMinLeadTokensCountsTokens(t *testing.T) {
	resetMetrics(t)
	// 64 tokens is 4 blocks of 16.
	screener := newTestScreener(cacheFirstConfig(RevisionPrefixCache{MinLeadTokens: 64}))
	seedCounts(t, screener, evenRevisions())
	for _, tc := range []struct {
		blocks int
		lead   bool
	}{{blocks: 3, lead: false}, {blocks: 4, lead: true}, {blocks: 9, lead: true}} {
		for i := range testSessions {
			request := firstTurn(fmt.Sprintf("%s-%d", t.Name(), tc.blocks), i)
			keyed := keyRevision(t, screener, request)
			state := map[string]revisionState{other(keyed): {matchBlocks: tc.blocks}}
			want := keyed
			if tc.lead {
				want = other(keyed)
			}
			if got := screenedRevision(t, screener, request, statePool(state["v1"], state["v2"])); got != want {
				t.Fatalf("%d blocks, session %d: got %s, want %s", tc.blocks, i, got, want)
			}
		}
	}
}

// Option B: with a share budget, a revision that holds every session's
// prefix still gives up the sessions above its share plus the slack.
func TestCacheFirstShareBudgetCapsTheCachedRevision(t *testing.T) {
	resetMetrics(t)
	slack := 0.2
	screener := newTestScreener(cacheFirstConfig(RevisionPrefixCache{ShareSlack: &slack}))
	seedCounts(t, screener, evenRevisions())
	// The moving average covers about the last 100 selections, so the first
	// 200 are its warm-up and only the next 400 are counted.
	counts := map[string]int{}
	const warmup, sessions = 200, 400
	for i := range warmup + sessions {
		got := screenedRevision(t, screener, firstTurn(t.Name(), i), statePool(revisionState{matchBlocks: 10}, revisionState{}))
		if i >= warmup {
			counts[got]++
		}
	}
	if counts["v2"] == 0 || cacheOutcomeCount(cacheOverBudget) == 0 {
		t.Fatalf("served %v with %v over-budget outcomes: want the budget to send some sessions to v2", counts,
			cacheOutcomeCount(cacheOverBudget))
	}
	if fraction := float64(counts["v1"]) / sessions; fraction > 0.5+slack+0.05 {
		t.Fatalf("v1 took %.2f of the sessions, want about its share 0.5 plus slack %.1f at most", fraction, slack)
	}
}

// The decode guard lets the prefill EPP leave a revision whose decode is full,
// since decode must follow the prefill EPP's revision.
func TestOverflowDecodeGuardMovesOffAFullDecode(t *testing.T) {
	resetMetrics(t)
	screener := mustTwoGuardScreener(t, withBothGuards(cacheFirstConfig(RevisionPrefixCache{})))
	for i := range testSessions {
		pool := statePool(revisionState{matchBlocks: 10, decodeRequests: testDecodeLimit}, revisionState{})
		if got := screenedRevision(t, screener, firstTurn(t.Name(), i), pool); got != "v2" {
			t.Fatalf("session %d: got %s, want v2: v1's decode is full", i, got)
		}
	}
	if got := overflowCount("v1", "v2"); got != testSessions {
		t.Fatalf("overflow v1->v2 = %v, want %d", got, testSessions)
	}
}

func TestOverflowDecodeGuardOffIgnoresDecode(t *testing.T) {
	resetMetrics(t)
	config := cacheFirstConfig(RevisionPrefixCache{})
	config.RevisionGating.Overflow = &RevisionOverflow{GuardPluginName: testGuardName}
	screener := mustTwoGuardScreener(t, config)
	pool := statePool(revisionState{matchBlocks: 10, decodeRequests: testDecodeLimit}, revisionState{})
	if got := screenedRevision(t, screener, firstTurn(t.Name(), 0), pool); got != "v1" {
		t.Fatalf("got %s, want v1: only prefill room is checked", got)
	}
}

func TestOverflowBothGuardsKeepTheCachedRevisionWhenEveryRevisionIsFull(t *testing.T) {
	resetMetrics(t)
	screener := mustTwoGuardScreener(t, withBothGuards(cacheFirstConfig(RevisionPrefixCache{})))
	pool := statePool(
		revisionState{matchBlocks: 10, decodeRequests: testDecodeLimit},
		revisionState{prefillRequests: testOverflowLimit})
	if got := screenedRevision(t, screener, firstTurn(t.Name(), 0), pool); got != "v1" {
		t.Fatalf("got %s, want the cached v1: no revision has room", got)
	}
}

// Without overflow the cached revision keeps the request even when full.
func TestCacheFirstWithoutOverflowStaysWhenFull(t *testing.T) {
	resetMetrics(t)
	screener := newTestScreener(cacheFirstConfig(RevisionPrefixCache{}))
	seedCounts(t, screener, evenRevisions())
	pool := statePool(revisionState{matchBlocks: 10, prefillRequests: 100, decodeRequests: 100}, revisionState{})
	if got := screenedRevision(t, screener, firstTurn(t.Name(), 0), pool); got != "v1" {
		t.Fatalf("got %s, want v1", got)
	}
}

func leastLoadedConfig() Config {
	return withBothGuards(cacheFirstConfig(RevisionPrefixCache{Fallback: CacheFallbackLeastLoaded}))
}

// Option C: with no cache lead, the request goes to the less saturated
// revision, whatever its key says.
func TestLeastLoadedSendsUncachedRequestsToTheEmptierRevision(t *testing.T) {
	resetMetrics(t)
	screener := mustTwoGuardScreener(t, leastLoadedConfig())
	for _, tc := range []struct {
		name   string
		v1, v2 revisionState
		want   string
	}{
		{name: "prefill", v1: revisionState{prefillRequests: 6}, v2: revisionState{prefillRequests: 1}, want: "v2"},
		{name: "decode", v1: revisionState{decodeRequests: 1}, v2: revisionState{decodeRequests: 3}, want: "v1"},
		{name: "decode outweighs prefill", v1: revisionState{prefillRequests: 2, decodeRequests: 3}, v2: revisionState{prefillRequests: 4}, want: "v2"},
	} {
		for i := range testSessions {
			if got := screenedRevision(t, screener, firstTurn(t.Name()+tc.name, i), statePool(tc.v1, tc.v2)); got != tc.want {
				t.Fatalf("%s, session %d: got %s, want %s", tc.name, i, got, tc.want)
			}
		}
	}
	if got := selectionCount("v1", sourceLoad) + selectionCount("v2", sourceLoad); got != 3*testSessions {
		t.Fatalf("load selections = %v, want %d", got, 3*testSessions)
	}
}

func TestLeastLoadedKeepsACachedRevisionWithRoom(t *testing.T) {
	resetMetrics(t)
	screener := mustTwoGuardScreener(t, leastLoadedConfig())
	pool := statePool(revisionState{matchBlocks: 10, prefillRequests: 8, decodeRequests: 3}, revisionState{})
	if got := screenedRevision(t, screener, firstTurn(t.Name(), 0), pool); got != "v1" {
		t.Fatalf("got %s, want the cached v1, which still has room", got)
	}
}

func TestLeastLoadedMovesOffAFullCachedRevision(t *testing.T) {
	resetMetrics(t)
	screener := mustTwoGuardScreener(t, leastLoadedConfig())
	pool := statePool(revisionState{matchBlocks: 10, decodeRequests: testDecodeLimit}, revisionState{prefillRequests: 5})
	if got := screenedRevision(t, screener, firstTurn(t.Name(), 0), pool); got != "v2" {
		t.Fatalf("got %s, want v2: the cached v1 has no decode room", got)
	}
	if got := overflowCount("v1", "v2"); got != 1 {
		t.Fatalf("overflow v1->v2 = %v, want 1", got)
	}
}

// Idle revisions tie, and ties split by share, so an idle pool does not send
// every new session to one revision.
func TestLeastLoadedSplitsTiesByShare(t *testing.T) {
	resetMetrics(t)
	screener := mustTwoGuardScreener(t, leastLoadedConfig())
	counts := map[string]int{}
	for i := range testSessions {
		counts[screenedRevision(t, screener, firstTurn(t.Name(), i), statePool(revisionState{}, revisionState{}))]++
	}
	if counts["v1"] == 0 || counts["v2"] == 0 {
		t.Fatalf("served %v, want both idle revisions", counts)
	}
}

// When no revision has room, the least saturated one is still chosen.
func TestLeastLoadedPicksTheLeastFullWhenAllAreFull(t *testing.T) {
	resetMetrics(t)
	screener := mustTwoGuardScreener(t, leastLoadedConfig())
	pool := statePool(revisionState{decodeRequests: 2 * testDecodeLimit}, revisionState{decodeRequests: testDecodeLimit})
	if got := screenedRevision(t, screener, firstTurn(t.Name(), 0), pool); got != "v2" {
		t.Fatalf("got %s, want v2, the less overloaded", got)
	}
}

func TestCacheFirstConfigValidation(t *testing.T) {
	assertValidateError(t, prefixCacheConfig(RevisionPrefixCache{Order: "sometimes"}), "order must be")
	assertValidateError(t, prefixCacheConfig(RevisionPrefixCache{Fallback: "nearest"}), "fallback must be")
	assertValidateError(t, prefixCacheConfig(RevisionPrefixCache{Fallback: CacheFallbackLeastLoaded}), "requires order cacheFirst")
	assertValidateError(t, cacheFirstConfig(RevisionPrefixCache{Fallback: CacheFallbackLeastLoaded}), "requires revisionGating.overflow guards")
	assertValidateError(t, prefixCacheConfig(RevisionPrefixCache{MinLeadTokens: -1}), "minLeadTokens must be positive")
	assertValidateError(t, prefixCacheConfig(RevisionPrefixCache{MinLeadTokens: 8, MinLeadBlocks: 2}), "not both")

	config := withBothGuards(cacheFirstConfig(RevisionPrefixCache{MinLeadTokens: 8192}))
	if err := config.Validate(); err != nil {
		t.Fatal(err)
	}
	if got := config.RevisionGating.Affinity.PrefixCache; got.MinLeadBlocks != 0 || got.Fallback != CacheFallbackShare {
		t.Fatalf("defaults = %+v, want minLeadBlocks unset and fallback share", got)
	}
	config = prefixCacheConfig(RevisionPrefixCache{})
	if err := config.Validate(); err != nil {
		t.Fatal(err)
	}
	if got := config.RevisionGating.Affinity.PrefixCache.Order; got != CacheOrderKeyFirst {
		t.Fatalf("order defaults to %q, want %q", got, CacheOrderKeyFirst)
	}

	config = validConfig()
	config.RevisionGating.Overflow = &RevisionOverflow{Guards: []RevisionOverflowGuard{{Role: "encode", GuardPluginName: "g"}}}
	assertValidateError(t, config, "guards[0].role")
	config.RevisionGating.Overflow = &RevisionOverflow{Guards: []RevisionOverflowGuard{{Role: "decode"}}}
	assertValidateError(t, config, "guards[0].guardPluginName is required")
	config.RevisionGating.Overflow = &RevisionOverflow{Guards: []RevisionOverflowGuard{{Role: "decode", GuardPluginName: "g"}}}
	if err := config.Validate(); err != nil {
		t.Fatalf("guards alone: %v", err)
	}
}

func TestOverflowGuardsResolveEveryGuard(t *testing.T) {
	config := withBothGuards(cacheFirstConfig(RevisionPrefixCache{}))
	config.RevisionGating.Overflow.Guards[0].GuardPluginName = "missing"
	if _, err := newTwoGuardScreener(t, config); err == nil || !strings.Contains(err.Error(), "guards[0]") {
		t.Fatalf("missing extra guard: err = %v", err)
	}
	screener := mustTwoGuardScreener(t, leastLoadedConfig())
	if len(screener.overflowGuards) != 2 || screener.overflowGuards[1].saturation == nil {
		t.Fatalf("guards = %+v, want two saturation-reporting guards", screener.overflowGuards)
	}
}

func TestConfigParserReadsOverflowGuards(t *testing.T) {
	parsed, err := ConfigParser(json.NewDecoder(strings.NewReader(`{"revisionGating": {"mode": "max-role",
		"affinity": {"mode": "prefix", "prefixCache": {"order": "cacheFirst", "fallback": "leastLoaded", "minLeadTokens": 8192, "shareSlack": 1}},
		"overflow": {"guardPluginName": "prefill-guard", "guards": [{"role": "decode", "guardPluginName": "decode-guard"}]}}}`)), nil)
	if err != nil {
		t.Fatal(err)
	}
	gating := parsed.(*Config).RevisionGating
	if got := gating.Overflow.guards(); len(got) != 2 || got[1].GuardPluginName != "decode-guard" || got[1].Role != "decode" {
		t.Fatalf("guards = %+v", got)
	}
	if got := gating.Affinity.PrefixCache; got.Order != CacheOrderCacheFirst || got.Fallback != CacheFallbackLeastLoaded || got.MinLeadTokens != 8192 {
		t.Fatalf("prefixCache = %+v", got)
	}
}
