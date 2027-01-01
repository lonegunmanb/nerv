package policy_test

import (
	"errors"
	"go/parser"
	"go/token"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/lonegunmanb/nerv/internal/policy"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
)

const (
	testPrivateDir = "/personal/trading"
	testOtherDir   = "/personal/other"
)

func validEgressRequest() policy.EgressRequest {
	return policy.EgressRequest{
		DirPath:             "/ops/ci",
		EffectiveVisibility: store.VisibilityInternal,
		HasVaultFence:       false,
		EndpointTrust:       policy.EndpointExternalCloud,
		EndpointHost:        "api.typesafe.example",
		Payload:             "hello",
	}
}

func assertDenied(t *testing.T, decision policy.EgressDecision, err error, wantReason string) {
	t.Helper()
	if err != nil {
		t.Fatalf("EvaluateEgress() error = %v, want nil for policy denial", err)
	}
	if decision.Allowed {
		t.Fatalf("EvaluateEgress() allowed = true, want false (%s)", wantReason)
	}
	if decision.Reason != wantReason {
		t.Fatalf("EvaluateEgress() reason = %q, want %q", decision.Reason, wantReason)
	}
	if decision.RedactedPayload != "" || decision.RedactionCount != 0 || decision.Truncated {
		t.Fatalf("denied decision leaked sanitized payload state: %+v", decision)
	}
}

func assertInvalidPolicy(t *testing.T, decision policy.EgressDecision, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("EvaluateEgress() error = nil, want non-nil invalid policy error")
	}
	if decision.Allowed {
		t.Fatalf("EvaluateEgress() allowed = true, want false: %+v", decision)
	}
	if decision.Reason != "invalid_egress_policy" {
		t.Fatalf("EvaluateEgress() reason = %q, want invalid_egress_policy", decision.Reason)
	}
	if decision.RedactedPayload != "" || decision.RedactionCount != 0 || decision.Truncated {
		t.Fatalf("invalid policy decision leaked payload state: %+v", decision)
	}
}

func assertAllowed(t *testing.T, decision policy.EgressDecision, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("EvaluateEgress() error = %v, want nil", err)
	}
	if !decision.Allowed {
		t.Fatalf("EvaluateEgress() denied with reason %q, want allowed", decision.Reason)
	}
	if decision.Reason != "allowed" {
		t.Fatalf("EvaluateEgress() reason = %q, want allowed", decision.Reason)
	}
}

func TestEvaluateEgressGates(t *testing.T) {
	t.Parallel()
	t.Run("vault fence hard denies external cloud", func(t *testing.T) {
		t.Parallel()
		for _, visibility := range []store.Visibility{store.VisibilityPublic, store.VisibilityInternal, store.VisibilityPrivate} {
			req := validEgressRequest()
			req.DirPath = testPrivateDir
			req.EffectiveVisibility = visibility
			req.HasVaultFence = true
			req.EndpointTrust = policy.EndpointExternalCloud
			req.Payload = "ghp_abcdefghijklmnop secret"
			decision, err := policy.EvaluateEgress(policy.EgressPolicy{
				AllowPrivateCloudDirs: []string{"/", testPrivateDir},
			}, req)
			assertDenied(t, decision, err, "vault_fence_blocks_external_egress")
		}
	})
	t.Run("vault fence allows local and trusted private with redaction", func(t *testing.T) {
		t.Parallel()
		for _, trust := range []policy.EndpointTrust{policy.EndpointLocal, policy.EndpointTrustedPrivate} {
			req := validEgressRequest()
			req.DirPath = testPrivateDir
			req.EffectiveVisibility = store.VisibilityPrivate
			req.HasVaultFence = true
			req.EndpointTrust = trust
			req.Payload = "token ghp_abcdefghijklmnop"
			decision, err := policy.EvaluateEgress(policy.EgressPolicy{}, req)
			assertAllowed(t, decision, err)
			if decision.RedactionCount != 1 || decision.RedactedPayload != "token [REDACTED]" {
				t.Fatalf("decision = %+v, want one redaction", decision)
			}
		}
	})
	t.Run("private allowlist is exact after normalization", func(t *testing.T) {
		t.Parallel()
		cases := []struct {
			name       string
			dir        string
			allow      []string
			wantReason string
		}{
			{name: "exact match", dir: testPrivateDir, allow: []string{testPrivateDir}},
			{name: "trailing slash match", dir: testPrivateDir + "/", allow: []string{testPrivateDir}},
			{name: "backslash match", dir: `\personal\trading`, allow: []string{testPrivateDir}},
			{name: "allowlist trailing slash", dir: testPrivateDir, allow: []string{testPrivateDir + "/"}},
			{name: "empty dir normalizes to root", dir: "", allow: []string{"/"}},
			{name: "parent not enough", dir: testPrivateDir, allow: []string{"/personal"}, wantReason: "private_dir_blocks_external_egress"},
			{name: "child not enough", dir: testPrivateDir, allow: []string{testPrivateDir + "/sub"}, wantReason: "private_dir_blocks_external_egress"},
			{name: "sibling not enough", dir: testPrivateDir, allow: []string{testOtherDir}, wantReason: "private_dir_blocks_external_egress"},
			{name: "empty allowlist", dir: testPrivateDir, allow: nil, wantReason: "private_dir_blocks_external_egress"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				req := validEgressRequest()
				req.DirPath = tc.dir
				req.EffectiveVisibility = store.VisibilityPrivate
				req.HasVaultFence = false
				req.EndpointTrust = policy.EndpointExternalCloud
				decision, err := policy.EvaluateEgress(policy.EgressPolicy{AllowPrivateCloudDirs: tc.allow}, req)
				if tc.wantReason != "" {
					assertDenied(t, decision, err, tc.wantReason)
					return
				}
				assertAllowed(t, decision, err)
			})
		}
	})
	t.Run("private to local and trusted private allowed without allowlist", func(t *testing.T) {
		t.Parallel()
		for _, trust := range []policy.EndpointTrust{policy.EndpointLocal, policy.EndpointTrustedPrivate} {
			req := validEgressRequest()
			req.DirPath = testPrivateDir
			req.EffectiveVisibility = store.VisibilityPrivate
			req.EndpointTrust = trust
			decision, err := policy.EvaluateEgress(policy.EgressPolicy{}, req)
			assertAllowed(t, decision, err)
		}
	})
	t.Run("public and internal allow external cloud", func(t *testing.T) {
		t.Parallel()
		for _, visibility := range []store.Visibility{store.VisibilityPublic, store.VisibilityInternal} {
			req := validEgressRequest()
			req.DirPath = "/ops/ci"
			req.EffectiveVisibility = visibility
			req.EndpointTrust = policy.EndpointExternalCloud
			decision, err := policy.EvaluateEgress(policy.EgressPolicy{}, req)
			assertAllowed(t, decision, err)
		}
	})
}

func TestEvaluateEgressInvalidPolicyFailClosed(t *testing.T) {
	t.Parallel()
	base := validEgressRequest()
	cases := []struct {
		name string
		pol  policy.EgressPolicy
		req  policy.EgressRequest
	}{
		{name: "empty visibility", req: withEgressRequest(base, func(r *policy.EgressRequest) { r.EffectiveVisibility = "" })},
		{name: "unknown visibility", req: withEgressRequest(base, func(r *policy.EgressRequest) { r.EffectiveVisibility = "secret" })},
		{name: "empty trust", req: withEgressRequest(base, func(r *policy.EgressRequest) { r.EndpointTrust = "" })},
		{name: "unknown trust", req: withEgressRequest(base, func(r *policy.EgressRequest) { r.EndpointTrust = "cloud" })},
		{name: "relative dir", req: withEgressRequest(base, func(r *policy.EgressRequest) { r.DirPath = "relative/path" })},
		{name: "dotdot dir", req: withEgressRequest(base, func(r *policy.EgressRequest) { r.DirPath = "../escape" })},
		{name: "double slash dir", req: withEgressRequest(base, func(r *policy.EgressRequest) { r.DirPath = "/a//b" })},
		{name: "trailing dot dir", req: withEgressRequest(base, func(r *policy.EgressRequest) { r.DirPath = "/a/foo." })},
		{name: "reserved dir", req: withEgressRequest(base, func(r *policy.EgressRequest) { r.DirPath = "/a/CON.txt" })},
		{name: "too deep dir", req: withEgressRequest(base, func(r *policy.EgressRequest) { r.DirPath = "/a/b/c/d/e/f/g/h/i" })},
		{name: "unc dir", req: withEgressRequest(base, func(r *policy.EgressRequest) { r.DirPath = `\\server\\share` })},
		{name: "invalid allow relative", pol: policy.EgressPolicy{AllowPrivateCloudDirs: []string{"relative"}}},
		{name: "invalid allow dotdot", pol: policy.EgressPolicy{AllowPrivateCloudDirs: []string{"../escape"}}},
		{name: "invalid allow double slash", pol: policy.EgressPolicy{AllowPrivateCloudDirs: []string{"/a//b"}}},
		{name: "blank extra pattern", pol: policy.EgressPolicy{ExtraRedactPatterns: []string{""}}},
		{name: "whitespace extra pattern", pol: policy.EgressPolicy{ExtraRedactPatterns: []string{"  \t"}}},
		{name: "unclosed extra pattern", pol: policy.EgressPolicy{ExtraRedactPatterns: []string{"[unclosed"}}},
		{name: "invalid extra pattern after valid", pol: policy.EgressPolicy{ExtraRedactPatterns: []string{"acct_[0-9]+", "("}}},
		{name: "pre-validation beats vault fence", pol: policy.EgressPolicy{ExtraRedactPatterns: []string{""}}, req: withEgressRequest(base, func(r *policy.EgressRequest) {
			r.HasVaultFence = true
			r.EndpointTrust = policy.EndpointExternalCloud
		})},
		{name: "pre-validation beats private deny", req: withEgressRequest(base, func(r *policy.EgressRequest) {
			r.EffectiveVisibility = store.VisibilityPrivate
			r.EndpointTrust = policy.EndpointExternalCloud
			r.DirPath = "../escape"
		})},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := tc.req
			if req == (policy.EgressRequest{}) {
				req = base
			}
			req.Payload = "ghp_abcdefghijklmnop must never leak"
			decision, err := policy.EvaluateEgress(tc.pol, req)
			assertInvalidPolicy(t, decision, err)
		})
	}
}

func withEgressRequest(base policy.EgressRequest, mutate func(*policy.EgressRequest)) policy.EgressRequest {
	mutate(&base)
	return base
}

func TestEvaluateEgressRedactionAndTruncation(t *testing.T) {
	t.Parallel()
	t.Run("all builtin and extra patterns", func(t *testing.T) {
		t.Parallel()
		req := validEgressRequest()
		req.Payload = "prefix 中文 ghp_abcdefghijklmnopqrstuvwx github_pat_abcdefghijklmnopqrstuvwxyz " +
			"sk-abcdefghijklmnopqrst Bearer abcdefghijklmnop -----BEGIN RSA PRIVATE KEY----- custom-secret-42 suffix"
		decision, err := policy.EvaluateEgress(policy.EgressPolicy{
			ExtraRedactPatterns: []string{`custom-secret-[0-9]+`},
		}, req)
		assertAllowed(t, decision, err)
		if decision.RedactionCount != 6 {
			t.Fatalf("RedactionCount = %d, want 6 (payload %q)", decision.RedactionCount, decision.RedactedPayload)
		}
		if decision.Truncated {
			t.Fatal("short payload was unexpectedly truncated")
		}
		if got := strings.Count(decision.RedactedPayload, "[REDACTED]"); got != 6 {
			t.Fatalf("placeholder count = %d, want 6 in %q", got, decision.RedactedPayload)
		}
		for _, secret := range []string{"ghp_", "github_pat_", "sk-", "Bearer ", "BEGIN RSA", "custom-secret-42"} {
			if strings.Contains(decision.RedactedPayload, secret) {
				t.Fatalf("redacted payload still contains %q: %q", secret, decision.RedactedPayload)
			}
		}
		if !strings.Contains(decision.RedactedPayload, "prefix 中文 ") || !strings.Contains(decision.RedactedPayload, " suffix") {
			t.Fatalf("benign payload content was not preserved: %q", decision.RedactedPayload)
		}
	})
	t.Run("case insensitive bearer and plain pkcs8 header", func(t *testing.T) {
		t.Parallel()
		req := validEgressRequest()
		req.Payload = "bearer abcdefghijklmnop BEARER abcdefghijklmnop -----BEGIN PRIVATE KEY-----"
		decision, err := policy.EvaluateEgress(policy.EgressPolicy{}, req)
		assertAllowed(t, decision, err)
		if decision.RedactionCount != 3 {
			t.Fatalf("RedactionCount = %d, want 3 in %q", decision.RedactionCount, decision.RedactedPayload)
		}
		if strings.Contains(strings.ToLower(decision.RedactedPayload), "bearer") || strings.Contains(decision.RedactedPayload, "PRIVATE KEY") {
			t.Fatalf("credentials remain in %q", decision.RedactedPayload)
		}
	})
	t.Run("extra pattern replaces full match and no match preserves payload", func(t *testing.T) {
		t.Parallel()
		req := validEgressRequest()
		req.Payload = "acct_1234 and acct_5678"
		decision, err := policy.EvaluateEgress(policy.EgressPolicy{ExtraRedactPatterns: []string{`acct_[0-9]{4}`}}, req)
		assertAllowed(t, decision, err)
		if decision.RedactionCount != 2 || decision.RedactedPayload != "[REDACTED] and [REDACTED]" {
			t.Fatalf("decision = %+v", decision)
		}
		req.Payload = "nothing secret here"
		decision, err = policy.EvaluateEgress(policy.EgressPolicy{ExtraRedactPatterns: []string{`acct_[0-9]{4}`}}, req)
		assertAllowed(t, decision, err)
		if decision.RedactionCount != 0 || decision.RedactedPayload != "nothing secret here" || decision.Truncated {
			t.Fatalf("decision = %+v", decision)
		}
	})
	t.Run("utf8 safe truncation boundaries", func(t *testing.T) {
		t.Parallel()
		cases := []struct {
			name      string
			payload   string
			maxBytes  int
			want      string
			truncated bool
		}{
			{name: "exact three bytes", payload: "中", maxBytes: 3, want: "中", truncated: false},
			{name: "cut inside first rune", payload: "中", maxBytes: 1, want: "", truncated: true},
			{name: "cut inside second rune", payload: "中文字", maxBytes: 4, want: "中", truncated: true},
			{name: "cut at second rune boundary", payload: "中文字", maxBytes: 6, want: "中文", truncated: true},
			{name: "cut before third rune", payload: "中文字", maxBytes: 8, want: "中文", truncated: true},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				req := validEgressRequest()
				req.Payload = tc.payload
				decision, err := policy.EvaluateEgress(policy.EgressPolicy{MaxPayloadBytes: tc.maxBytes}, req)
				assertAllowed(t, decision, err)
				if decision.RedactedPayload != tc.want || decision.Truncated != tc.truncated {
					t.Fatalf("decision = %+v, want payload %q truncated=%t", decision, tc.want, tc.truncated)
				}
				if !utf8.ValidString(decision.RedactedPayload) {
					t.Fatalf("truncated payload is not valid UTF-8: %q", decision.RedactedPayload)
				}
			})
		}
	})
	t.Run("secret crossing truncation boundary is fully redacted", func(t *testing.T) {
		t.Parallel()
		req := validEgressRequest()
		req.Payload = "中文ghp_abcdefghijklmnopqrstuvwx中文"
		decision, err := policy.EvaluateEgress(policy.EgressPolicy{MaxPayloadBytes: 20}, req)
		assertAllowed(t, decision, err)
		if decision.RedactionCount != 1 {
			t.Fatalf("RedactionCount = %d, want 1", decision.RedactionCount)
		}
		if !decision.Truncated {
			t.Fatal("payload longer than max was not truncated")
		}
		if !utf8.ValidString(decision.RedactedPayload) || len(decision.RedactedPayload) > 20 {
			t.Fatalf("invalid truncated payload %q (len %d)", decision.RedactedPayload, len(decision.RedactedPayload))
		}
		if strings.Contains(decision.RedactedPayload, "ghp_") || strings.Contains(decision.RedactedPayload, "abcdefghijklmnop") {
			t.Fatalf("half secret leaked: %q", decision.RedactedPayload)
		}
		if decision.RedactedPayload != "中文[REDACTED]中" {
			t.Fatalf("RedactedPayload = %q, want 中文[REDACTED]中", decision.RedactedPayload)
		}
	})
	t.Run("redaction shrinking below limit avoids false truncation", func(t *testing.T) {
		t.Parallel()
		req := validEgressRequest()
		req.Payload = "ghp_abcdefghijklmnopqrstuvwx"
		decision, err := policy.EvaluateEgress(policy.EgressPolicy{MaxPayloadBytes: 20}, req)
		assertAllowed(t, decision, err)
		if decision.RedactionCount != 1 || decision.Truncated || decision.RedactedPayload != "[REDACTED]" {
			t.Fatalf("decision = %+v", decision)
		}
	})
	t.Run("mixed multibyte and secrets across boundary", func(t *testing.T) {
		t.Parallel()
		req := validEgressRequest()
		req.Payload = "中文前缀 ghp_abcdefghijklmnop sk-abcdefghijklmnop Bearer abcdefghijklmnop " +
			"-----BEGIN RSA PRIVATE KEY----- 中文尾巴"
		decision, err := policy.EvaluateEgress(policy.EgressPolicy{MaxPayloadBytes: 64}, req)
		assertAllowed(t, decision, err)
		if decision.RedactionCount < 4 {
			t.Fatalf("RedactionCount = %d, want >= 4 in %q", decision.RedactionCount, decision.RedactedPayload)
		}
		if !decision.Truncated || len(decision.RedactedPayload) > 64 {
			t.Fatalf("decision truncation invalid: %+v (len %d)", decision, len(decision.RedactedPayload))
		}
		if !utf8.ValidString(decision.RedactedPayload) {
			t.Fatalf("truncated payload invalid UTF-8: %q", decision.RedactedPayload)
		}
		for _, secret := range []string{"ghp_", "sk-", "Bearer ", "BEGIN RSA", "abcdefghijklmnop"} {
			if strings.Contains(decision.RedactedPayload, secret) {
				t.Fatalf("secret fragment %q leaked: %q", secret, decision.RedactedPayload)
			}
		}
	})
	t.Run("default max payload and multibyte boundary", func(t *testing.T) {
		t.Parallel()
		for _, maxBytes := range []int{0, -1, -4096} {
			req := validEgressRequest()
			req.Payload = strings.Repeat("中", 11000)
			decision, err := policy.EvaluateEgress(policy.EgressPolicy{MaxPayloadBytes: maxBytes}, req)
			assertAllowed(t, decision, err)
			if !decision.Truncated || len(decision.RedactedPayload) != 32766 {
				t.Fatalf("maxBytes=%d decision len = %d truncated=%t, want 32766 true", maxBytes, len(decision.RedactedPayload), decision.Truncated)
			}
			if !utf8.ValidString(decision.RedactedPayload) {
				t.Fatalf("default truncation produced invalid UTF-8")
			}
		}
		req := validEgressRequest()
		req.Payload = strings.Repeat("a", 32768)
		decision, err := policy.EvaluateEgress(policy.EgressPolicy{}, req)
		assertAllowed(t, decision, err)
		if decision.Truncated || len(decision.RedactedPayload) != 32768 {
			t.Fatalf("exact default boundary truncated: len=%d truncated=%t", len(decision.RedactedPayload), decision.Truncated)
		}
		req.Payload = strings.Repeat("a", 32769)
		decision, err = policy.EvaluateEgress(policy.EgressPolicy{MaxPayloadBytes: -1}, req)
		assertAllowed(t, decision, err)
		if !decision.Truncated || len(decision.RedactedPayload) != 32768 {
			t.Fatalf("default boundary overflow: len=%d truncated=%t", len(decision.RedactedPayload), decision.Truncated)
		}
	})
	t.Run("denied request never redacts or leaks payload", func(t *testing.T) {
		t.Parallel()
		req := validEgressRequest()
		req.DirPath = testPrivateDir
		req.EffectiveVisibility = store.VisibilityPrivate
		req.EndpointTrust = policy.EndpointExternalCloud
		req.Payload = "ghp_abcdefghijklmnop"
		decision, err := policy.EvaluateEgress(policy.EgressPolicy{}, req)
		assertDenied(t, decision, err, "private_dir_blocks_external_egress")
	})
}

func TestEvaluateEgress_ConcurrentDeterminism(t *testing.T) {
	t.Parallel()
	req := validEgressRequest()
	req.Payload = "中文前缀 ghp_abcdefghijklmnop Bearer abcdefghijklmnop 中文尾巴"
	pol := policy.EgressPolicy{MaxPayloadBytes: 32, ExtraRedactPatterns: []string{`中文前缀`}}
	want, wantErr := policy.EvaluateEgress(pol, req)
	if wantErr != nil {
		t.Fatalf("baseline EvaluateEgress() error = %v", wantErr)
	}

	const workers = 4
	const iterations = 8
	start := make(chan struct{})
	results := make([][]policy.EgressDecision, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			<-start
			decisions := make([]policy.EgressDecision, 0, iterations)
			for i := 0; i < iterations; i++ {
				decision, err := policy.EvaluateEgress(pol, req)
				if err != nil {
					errs[index] = err
					return
				}
				decisions = append(decisions, decision)
			}
			results[index] = decisions
		}(worker)
	}
	close(start)
	wg.Wait()
	for worker := 0; worker < workers; worker++ {
		if errs[worker] != nil {
			t.Fatalf("worker %d error = %v", worker, errs[worker])
		}
		if len(results[worker]) != iterations {
			t.Fatalf("worker %d produced %d decisions, want %d", worker, len(results[worker]), iterations)
		}
		for i, got := range results[worker] {
			if got != want {
				t.Fatalf("worker %d iteration %d = %+v, want %+v", worker, i, got, want)
			}
		}
	}
}

func TestConstitutionAndJudgeProtocol_Adversarial(t *testing.T) {
	// Probe 1: judge_capsule_boundaries checks NaN/Inf, class sum/argmax ties, EvalValue projection, and Clone isolation.
	// Probe 2: five_state_and_spi_fail_closed checks non-answered answer rejection and JudgeRequest/RequireLocalSafe gates.
	// Probe 3: vault_fence_and_private_allowlist checks hard deny, exact allowlist, and invalid policy fail-closed.
	// Probe 4: redact_before_truncate_utf8 checks secret redaction before truncation and valid UTF-8 boundaries.
	// Probe 5: import_boundaries checks zero forbidden imports and zero CGo in protocol, spi, and policy.
	t.Parallel()
	t.Run("judge_capsule_boundaries", testJudgeCapsuleBoundaries)
	t.Run("five_state_and_spi_fail_closed", testFiveStateAndSPIFailClosed)
	t.Run("vault_fence_and_private_allowlist", testVaultFenceAndPrivateAllowlist)
	t.Run("redact_before_truncate_utf8", testRedactBeforeTruncateUTF8)
	t.Run("import_boundaries", testImportBoundaries)
}

func testJudgeCapsuleBoundaries(t *testing.T) {
	t.Parallel()
	for _, value := range []float64{math.NaN(), math.Inf(1), math.Inf(-1), -0.1, 1.1} {
		prob := protocol.ProbAnswer{Prob: &value}
		if err := prob.Validate(); err == nil {
			t.Fatalf("prob %v accepted", value)
		}
	}
	prob := protocol.ProbAnswer{Probs: map[string]float64{"a": 0.9, "b": 0.1}}
	answer := protocol.JudgeAnswer{Prob: &prob}
	if err := answer.Validate(); err != nil {
		t.Fatalf("valid parallel prob rejected: %v", err)
	}
	projected, ok := answer.EvalValue().(map[string]float64)
	if !ok {
		t.Fatalf("EvalValue() type = %T, want map[string]float64", answer.EvalValue())
	}
	projected["a"] = 0
	if prob.Probs["a"] != 0.9 {
		t.Fatal("EvalValue() did not deep-copy parallel probs")
	}
	clone := answer.Clone()
	clone.Prob.Probs["b"] = 1
	if prob.Probs["b"] != 0.1 {
		t.Fatal("Clone() did not deep-copy parallel probs")
	}

	for _, tc := range []struct {
		name string
		dist map[string]float64
		top  string
		ok   bool
	}{
		{name: "tie accepted", dist: map[string]float64{"a": 0.5, "b": 0.5}, top: "a", ok: true},
		{name: "sum low rejected", dist: map[string]float64{"a": 0.5, "b": 0.35}, top: "a", ok: false},
		{name: "sum high rejected", dist: map[string]float64{"a": 0.7, "b": 0.5}, top: "a", ok: false},
		{name: "non argmax rejected", dist: map[string]float64{"a": 0.6, "b": 0.4}, top: "b", ok: false},
	} {
		class := protocol.ClassAnswer{Distribution: tc.dist, TopLabel: tc.top}
		if err := class.Validate(); (err == nil) != tc.ok {
			t.Fatalf("class %s Validate() error = %v, want ok=%t", tc.name, err, tc.ok)
		}
	}
	class := protocol.ClassAnswer{Distribution: map[string]float64{"bug": 0.8, "question": 0.2}, TopLabel: "bug"}
	classAnswer := protocol.JudgeAnswer{Class: &class}
	classValue, ok := classAnswer.EvalValue().(map[string]any)
	if !ok {
		t.Fatalf("class EvalValue() type = %T", classAnswer.EvalValue())
	}
	if classValue["class"] != "bug" || classValue["label"] != "bug" || classValue["top_label"] != "bug" || classValue["prob"] != 0.8 {
		t.Fatalf("class EvalValue() = %#v", classValue)
	}
	distribution, ok := classValue["distribution"].(map[string]float64)
	if !ok {
		t.Fatalf("class distribution type = %T", classValue["distribution"])
	}
	distribution["bug"] = 0
	if class.Distribution["bug"] != 0.8 {
		t.Fatal("class EvalValue() did not deep-copy distribution")
	}
	if class.TopProb() != 0.8 {
		t.Fatalf("TopProb() = %v, want 0.8", class.TopProb())
	}

	ordinal := protocol.ScoreAnswer{Kind: protocol.ScoreKindOrdinal, Value: 3, Confidence: 0.7, Distribution: map[string]float64{"low": 0.3, "high": 0.7}}
	scalar := protocol.ScoreAnswer{Kind: protocol.ScoreKindScalar, Value: -12.5, Confidence: 0.9}
	if err := ordinal.Validate(); err != nil {
		t.Fatalf("valid ordinal rejected: %v", err)
	}
	if err := scalar.Validate(); err != nil {
		t.Fatalf("valid scalar rejected: %v", err)
	}
	badScalar := scalar
	badScalar.Distribution = map[string]float64{"a": 1}
	if err := badScalar.Validate(); err == nil {
		t.Fatal("scalar with distribution accepted")
	}
	ordinalAnswer := protocol.JudgeAnswer{Score: &ordinal}
	if got, ok := ordinalAnswer.EvalValue().(float64); !ok || got != 3 {
		t.Fatalf("ordinal EvalValue() = %#v, want 3", ordinalAnswer.EvalValue())
	}
	scalarAnswer := protocol.JudgeAnswer{Score: &scalar}
	if got, ok := scalarAnswer.EvalValue().(float64); !ok || got != -12.5 {
		t.Fatalf("scalar EvalValue() = %#v, want -12.5", scalarAnswer.EvalValue())
	}
	envelope := protocol.JudgeResultEnvelope{
		OperationID: "op-1", Model: "m-1", Outcome: protocol.JudgeOutcomeAnswered,
		Answer: &answer, LatencyMS: 1, ObservedAt: time.Unix(1, 0).UTC(),
	}
	if err := envelope.Validate(); err != nil {
		t.Fatalf("valid envelope rejected: %v", err)
	}
	envelopeClone := envelope.Clone()
	envelopeClone.Answer.Prob.Probs = map[string]float64{"changed": 1}
	if envelope.Answer.Prob.Probs["a"] != 0.9 {
		t.Fatal("JudgeResultEnvelope.Clone() did not deep-copy nested maps")
	}
}

func testFiveStateAndSPIFailClosed(t *testing.T) {
	t.Parallel()
	prob := protocol.ProbAnswer{Prob: func() *float64 { v := 0.8; return &v }()}
	answer := protocol.JudgeAnswer{Prob: &prob}
	base := protocol.JudgeResultEnvelope{
		OperationID: "op-1", Model: "m-1", Outcome: protocol.JudgeOutcomeAnswered,
		Answer: &answer, ObservedAt: time.Unix(1, 0).UTC(),
	}
	for _, outcome := range []protocol.JudgeOutcome{
		protocol.JudgeOutcomeAbstain, protocol.JudgeOutcomeTimeout, protocol.JudgeOutcomeError, protocol.JudgeOutcomeStale,
	} {
		env := base
		env.Outcome = outcome
		if err := env.Validate(); err == nil {
			t.Fatalf("outcome %q accepted non-nil answer", outcome)
		}
		env.Answer = nil
		if err := env.Validate(); err != nil {
			t.Fatalf("outcome %q without answer rejected: %v", outcome, err)
		}
	}
	noAnswer := base
	noAnswer.Answer = nil
	if err := noAnswer.Validate(); err == nil {
		t.Fatal("answered outcome without answer accepted")
	}
	for _, mutate := range []func(*protocol.JudgeResultEnvelope){
		func(e *protocol.JudgeResultEnvelope) { e.LatencyMS = -1 },
		func(e *protocol.JudgeResultEnvelope) { e.PromptTokens = -1 },
		func(e *protocol.JudgeResultEnvelope) { e.CompletionTokens = -1 },
		func(e *protocol.JudgeResultEnvelope) { e.CostUSD = math.NaN() },
		func(e *protocol.JudgeResultEnvelope) { e.ObservedAt = time.Time{} },
	} {
		env := base
		mutate(&env)
		if err := env.Validate(); err == nil {
			t.Fatalf("invalid envelope telemetry accepted: %+v", env)
		}
	}

	req := validJudgeRequestForAdversarial()
	if err := req.Validate(); err != nil {
		t.Fatalf("valid judge request rejected: %v", err)
	}
	blankModel := req
	blankModel.Model = " \t"
	if err := blankModel.Validate(); err == nil {
		t.Fatal("blank model accepted")
	}
	blankText := req
	blankText.Text = "\n"
	if err := blankText.Validate(); err == nil {
		t.Fatal("blank text accepted")
	}
	badCausal := req
	badCausal.Causal.AuthzEpoch = 0
	if err := badCausal.Validate(); err == nil {
		t.Fatal("invalid causal accepted")
	}
	badChoice := req
	badChoice.Kind = spi.JudgeKindChoice
	badChoice.Options = []string{"one", " "}
	if err := badChoice.Validate(); err == nil {
		t.Fatal("choice with blank option accepted")
	}
	negativeTimeout := req
	negativeTimeout.Timeout = -time.Second
	if err := negativeTimeout.Validate(); err == nil {
		t.Fatal("negative timeout accepted")
	}
	offload := req
	offload.Execution = spi.ExecutionComplexOffload
	if err := offload.Validate(); err != nil {
		t.Fatalf("complex offload should be a valid request enum: %v", err)
	}
	if err := spi.RequireLocalSafe(offload.Execution); !errors.Is(err, spi.ErrNibRequired) {
		t.Fatalf("RequireLocalSafe(complex offload) = %v, want ErrNibRequired", err)
	}
}

func validJudgeRequestForAdversarial() spi.JudgeRequest {
	return spi.JudgeRequest{
		OperationID: "op-1", Provider: "typesafe", JudgeType: "typesafe_noul", Kind: spi.JudgeKindNoul,
		Model: "m-1", Execution: spi.ExecutionPureNetworkIO, Text: "payload",
		Causal: protocol.CausalEnvelope{
			ResourceKey: "repo/1", EventID: "evt-1", OperationID: "op-1", PlanRevision: "rev-1", AuthzEpoch: 1,
		},
	}
}

func testVaultFenceAndPrivateAllowlist(t *testing.T) {
	t.Parallel()
	req := validEgressRequest()
	req.DirPath = testPrivateDir
	req.EffectiveVisibility = store.VisibilityPrivate
	req.HasVaultFence = true
	req.EndpointTrust = policy.EndpointExternalCloud
	req.Payload = "ghp_abcdefghijklmnop"
	decision, err := policy.EvaluateEgress(policy.EgressPolicy{AllowPrivateCloudDirs: []string{testPrivateDir}}, req)
	assertDenied(t, decision, err, "vault_fence_blocks_external_egress")

	req.HasVaultFence = false
	decision, err = policy.EvaluateEgress(policy.EgressPolicy{AllowPrivateCloudDirs: []string{testPrivateDir}}, req)
	assertAllowed(t, decision, err)
	if decision.RedactionCount != 1 || strings.Contains(decision.RedactedPayload, "ghp_") {
		t.Fatalf("allowed private request not redacted: %+v", decision)
	}
	decision, err = policy.EvaluateEgress(policy.EgressPolicy{AllowPrivateCloudDirs: []string{"/personal"}}, req)
	assertDenied(t, decision, err, "private_dir_blocks_external_egress")

	for _, mutate := range []func(*policy.EgressPolicy, *policy.EgressRequest){
		func(_ *policy.EgressPolicy, r *policy.EgressRequest) { r.DirPath = "../escape" },
		func(_ *policy.EgressPolicy, r *policy.EgressRequest) { r.EffectiveVisibility = "bogus" },
		func(_ *policy.EgressPolicy, r *policy.EgressRequest) { r.EndpointTrust = "bogus" },
		func(p *policy.EgressPolicy, _ *policy.EgressRequest) { p.AllowPrivateCloudDirs = []string{"../escape"} },
		func(p *policy.EgressPolicy, _ *policy.EgressRequest) { p.ExtraRedactPatterns = []string{""} },
		func(p *policy.EgressPolicy, _ *policy.EgressRequest) { p.ExtraRedactPatterns = []string{"[unclosed"} },
	} {
		badPolicy := policy.EgressPolicy{}
		badReq := validEgressRequest()
		badReq.Payload = "ghp_abcdefghijklmnop"
		mutate(&badPolicy, &badReq)
		decision, err := policy.EvaluateEgress(badPolicy, badReq)
		assertInvalidPolicy(t, decision, err)
	}
}

func testRedactBeforeTruncateUTF8(t *testing.T) {
	t.Parallel()
	req := validEgressRequest()
	req.Payload = "中文前缀 ghp_abcdefghijklmnop sk-abcdefghijklmnop Bearer abcdefghijklmnop " +
		"-----BEGIN RSA PRIVATE KEY----- 中文尾巴"
	decision, err := policy.EvaluateEgress(policy.EgressPolicy{MaxPayloadBytes: 64}, req)
	assertAllowed(t, decision, err)
	if decision.RedactionCount < 4 {
		t.Fatalf("RedactionCount = %d, want >= 4", decision.RedactionCount)
	}
	if !decision.Truncated || len(decision.RedactedPayload) > 64 {
		t.Fatalf("truncation failed: len=%d truncated=%t", len(decision.RedactedPayload), decision.Truncated)
	}
	if !utf8.ValidString(decision.RedactedPayload) {
		t.Fatalf("truncated payload invalid UTF-8: %q", decision.RedactedPayload)
	}
	for _, fragment := range []string{"ghp_", "sk-", "Bearer ", "BEGIN RSA", "abcdefghijklmnop"} {
		if strings.Contains(decision.RedactedPayload, fragment) {
			t.Fatalf("fragment %q leaked in %q", fragment, decision.RedactedPayload)
		}
	}
	req.Payload = "中文字"
	decision, err = policy.EvaluateEgress(policy.EgressPolicy{MaxPayloadBytes: 4}, req)
	assertAllowed(t, decision, err)
	if decision.RedactedPayload != "中" || !decision.Truncated || !utf8.ValidString(decision.RedactedPayload) {
		t.Fatalf("utf8 boundary decision = %+v", decision)
	}
}

func testImportBoundaries(t *testing.T) {
	t.Parallel()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	repoRoot := filepath.Dir(filepath.Dir(filepath.Dir(file)))
	packages := []struct {
		name    string
		dir     string
		mustSee []string
	}{
		{name: "protocol", dir: filepath.Join(repoRoot, "internal", "protocol"), mustSee: []string{"judge.go"}},
		{name: "spi", dir: filepath.Join(repoRoot, "internal", "spi"), mustSee: []string{"judge.go"}},
		{name: "policy", dir: filepath.Join(repoRoot, "internal", "policy"), mustSee: []string{"constitution.go"}},
	}
	for _, pkg := range packages {
		t.Run(pkg.name, func(t *testing.T) {
			entries, err := os.ReadDir(pkg.dir)
			if err != nil {
				t.Fatalf("read package dir %s: %v", pkg.dir, err)
			}
			seen := make(map[string]bool)
			fileSet := token.NewFileSet()
			for _, entry := range entries {
				name := entry.Name()
				if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
					continue
				}
				seen[name] = true
				path := filepath.Join(pkg.dir, name)
				parsed, err := parser.ParseFile(fileSet, path, nil, parser.ImportsOnly)
				if err != nil {
					t.Fatalf("parse %s: %v", path, err)
				}
				for _, imp := range parsed.Imports {
					importPath, err := strconv.Unquote(imp.Path.Value)
					if err != nil {
						t.Fatalf("unquote import in %s: %v", path, err)
					}
					if reason := forbiddenImportReason(importPath, pkg.name); reason != "" {
						t.Fatalf("%s imports %q (%s)", path, importPath, reason)
					}
				}
			}
			for _, required := range pkg.mustSee {
				if !seen[required] {
					t.Fatalf("package %s missing required non-test source %s", pkg.name, required)
				}
			}
		})
	}
}

func forbiddenImportReason(importPath, packageName string) string {
	if importPath == "C" {
		return "CGo is forbidden"
	}
	if importPath == "net/http" || importPath == "database/sql" {
		return "forbidden network/database import"
	}
	if importPath == "modernc.org/sqlite" || strings.HasPrefix(importPath, "modernc.org/sqlite/") {
		return "SQLite is forbidden in core contracts"
	}
	if importPath == "github.com/lonegunmanb/nib" || strings.HasPrefix(importPath, "github.com/lonegunmanb/nib/") ||
		importPath == "github.com/lonegunmanb/sofa/nib" || strings.HasPrefix(importPath, "github.com/lonegunmanb/sofa/nib/") ||
		strings.HasSuffix(importPath, "/nib") || strings.Contains(importPath, "/nib/") {
		return "nib is forbidden in core contracts"
	}
	if packageName == "protocol" && strings.Contains(strings.Split(importPath, "/")[0], ".") {
		return "protocol must only import the standard library"
	}
	return ""
}
