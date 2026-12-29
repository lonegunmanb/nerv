// Probe 1: "golden metadata and sibling decoders" interleaves kernel and header decoding on one block stream.
// Probe 2: "shared names" plus the duplicate and merge/derived rejection rows exercise namespace boundaries.
// Probe 3: "diagnostic order" checks an independent lexical oracle and then the full diagnostics across runs.
// Probe 4: "decode after rejection" reloads a corrected address after a failed decode; no persistent state or async work.
// Probe 5: "golden metadata and sibling decoders" takes raw HCL bytes through LoadSourceBytes and golden.
package lang_test

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/hashicorp/hcl/v2"
	"github.com/lonegunmanb/golden"
	"github.com/lonegunmanb/nerv/internal/lang"
)

func TestParseDuration(t *testing.T) {
	t.Parallel()
	const day = 24 * time.Hour
	valid := []struct {
		raw  string
		want time.Duration
	}{
		{"30s", 30 * time.Second}, {"2h", 2 * time.Hour}, {"24h", day},
		{"7d", 7 * day}, {"14d", 14 * day}, {"30d", 30 * day},
		{"1.5d", 36 * time.Hour}, {"1d12h", 36 * time.Hour}, {"1d2d", 72 * time.Hour},
		{"500ms", 500 * time.Millisecond}, {"0s", 0}, {"0d", 0},
		{"1ns", time.Nanosecond}, {"2us", 2 * time.Microsecond}, {"2µs", 2 * time.Microsecond},
		{"2μs", 2 * time.Microsecond}, {"3m", 3 * time.Minute},
		{" \t1d2m\n", day + 2*time.Minute}, {"1.000000001s", time.Second + time.Nanosecond},
		{"0.000000001s", time.Nanosecond}, {"0.00000000000125d", 108 * time.Nanosecond},
		{"9223372036854775807ns", math.MaxInt64},
		{"9223372036.854775807s", math.MaxInt64},
		{"106751d23h47m16.854775807s", math.MaxInt64},
	}
	for _, tc := range valid {
		t.Run("accept/"+tc.raw, func(t *testing.T) {
			t.Parallel()
			got, err := lang.ParseDuration(tc.raw)
			if err != nil || got != tc.want {
				t.Fatalf("ParseDuration(%q) = (%d ns, %v); want (%d ns, nil)", tc.raw, got, err, tc.want)
			}
		})
	}
	invalid := []string{
		"", " \t", "0", "42", "-5s", "+5s", "1d+2h", "1d-2h", "1d 2h", "1d\t2h", "1d\u00a02h",
		"5w", "1D", "1s2", "1.s", ".5s", "1e3s", "1..5d",
		"106752d", "106751d24h", "9223372036854775808ns", "9223372036.854775808s",
		"106751d23h47m16.854775808s", "9223372036854775807ns1ns", "18446744073709551616ns",
	}
	for _, raw := range invalid {
		t.Run(fmt.Sprintf("reject/%q", raw), func(t *testing.T) {
			t.Parallel()
			got, err := lang.ParseDuration(raw)
			if err == nil {
				t.Fatalf("ParseDuration(%q) accepted as %v", raw, got)
			}
		})
	}
}

const kernelFilename = "kernel.nerv.hcl"

// loadKernelHCL verifies that valid HCL makes it through the production loader
// and golden before the decoder receives it. A syntax error is never a decoder oracle.
func loadKernelHCL(t *testing.T, src string, wantCount int) []*golden.HclBlock {
	t.Helper()
	loaded, diags, err := lang.LoadSourceBytes(kernelFilename, []byte(src))
	if err != nil || len(diags) != 0 {
		t.Fatalf("invalid HCL fixture: %v; diagnostics: %v", err, diags)
	}
	if len(loaded.Blocks) != wantCount {
		t.Fatalf("loader returned %d blocks; want %d", len(loaded.Blocks), wantCount)
	}
	return loaded.Blocks
}

func TestDecodeKernelBlocks_ArchitectureExamples(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, src string
		labels    []string
		check     func(*testing.T, string, lang.KernelBlocks)
	}{
		{"5.1 Issue tracker", issueTrackerHCL, []string{"issue_tracker"}, checkIssueTracker},
		{"5.2 Sofa SLA", sofaSLAHCL, []string{"sofa_run_sla", "sofa_delivery_overdue"}, checkSofaSLA},
		{"5.3 PR auto merge", prAutoMergeHCL, []string{"pr_auto_merge"}, checkPRAutoMerge},
		{"5.4 EUV research", euvResearchHCL, []string{"euv_story_research"}, checkEUVResearch},
		{"5.5 Supplier order", supplierOrderHCL, []string{"supplier_order", "missing_waybill"}, checkSupplierOrder},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			blocks := loadKernelHCL(t, tc.src, len(tc.labels))
			for i, name := range tc.labels {
				if !slices.Equal(blocks[i].Labels, []string{name}) {
					t.Fatalf("golden labels for %s = %q; want one label %q", blocks[i].Type, blocks[i].Labels, name)
				}
			}
			got, diags := lang.DecodeKernelBlocks(blocks)
			requireKernelClean(t, diags)
			tc.check(t, tc.src, got)
		})
	}
}

func requireKernelClean(t *testing.T, diags hcl.Diagnostics) {
	t.Helper()
	if len(diags) != 0 {
		t.Fatalf("unexpected kernel diagnostics: %v", diags)
	}
}

func requireKernelCounts(t *testing.T, got lang.KernelBlocks, gates, timeouts, neurons int) {
	t.Helper()
	if len(got.Gates) != gates || len(got.Timeouts) != timeouts || len(got.Neurons) != neurons {
		t.Fatalf("got %d gates, %d timeouts, %d neurons; want %d, %d, %d",
			len(got.Gates), len(got.Timeouts), len(got.Neurons), gates, timeouts, neurons)
	}
}

func requireKernelExpr(t *testing.T, src string, expr hcl.Expression, want string) {
	t.Helper()
	if want == "" {
		if expr != nil {
			t.Fatalf("expected omitted expression; got %v", expr.Range())
		}
		return
	}
	if expr == nil {
		t.Fatalf("missing expression %q", want)
	}
	r := expr.Range()
	if got := string(r.SliceBytes([]byte(src))); r.Filename != kernelFilename || got != want {
		t.Fatalf("expression at %v = %q; want %q", r, got, want)
	}
}

func requireKernelRange(t *testing.T, src string, got hcl.Range, opener string) {
	t.Helper()
	if text := string(got.SliceBytes([]byte(src))); got.Filename != kernelFilename || !strings.HasPrefix(text, opener) {
		t.Fatalf("range %v covers %q; want a source range starting at %q", got, text, opener)
	}
}

func requireKernelAttrs(t *testing.T, attrs map[string]hcl.Expression, want ...string) {
	t.Helper()
	got := slices.Sorted(maps.Keys(attrs))
	if !slices.Equal(got, want) {
		t.Fatalf("expression keys = %v; want %v", got, want)
	}
	for _, key := range want {
		if attrs[key] == nil {
			t.Errorf("missing expression for %q", key)
		}
	}
}

func requireGateIdentity(t *testing.T, src string, g lang.GateBlock, name string, key lang.KeyType, slots ...string) {
	t.Helper()
	if g.Name != name || g.Address() != "gate."+name || g.KeyBy != key {
		t.Fatalf("gate identity = %q / %q / %q; want %q / gate.%s / %q", g.Name, g.Address(), g.KeyBy, name, name, key)
	}
	requireKernelRange(t, src, g.Range, `gate "`+name+`"`)
	if len(g.OnSlots) != len(slots) {
		t.Fatalf("gate %s has %d on slots; want %d", name, len(g.OnSlots), len(slots))
	}
	for i, slot := range g.OnSlots {
		if slot.Name != slots[i] || slot.FromExpr == nil || slot.KeyExpr == nil {
			t.Fatalf("gate %s on[%d] lacks slot %q or a required expression: %+v", name, i, slots[i], slot)
		}
		requireKernelRange(t, src, slot.Range, `on "`+slot.Name+`"`)
	}
}

func requireGateGC(t *testing.T, src string, gc *lang.GateGCSpec, when string, idleFor time.Duration) {
	t.Helper()
	if gc == nil || gc.IdleFor != idleFor {
		t.Fatalf("gate GC = %+v; want idle_for %v", gc, idleFor)
	}
	requireKernelRange(t, src, gc.Range, "gc")
	requireKernelExpr(t, src, gc.WhenExpr, when)
}

func requireTimeout(t *testing.T, src string, timeout lang.TimeoutBlock, name, while string, after, repeat time.Duration) {
	t.Helper()
	if timeout.Name != name || timeout.Address() != "timeout."+name || timeout.After != after || timeout.RepeatEvery != repeat {
		t.Fatalf("timeout = %+v (address %q); want %q, after %v, repeat %v", timeout, timeout.Address(), name, after, repeat)
	}
	requireKernelRange(t, src, timeout.Range, `timeout "`+name+`"`)
	requireKernelExpr(t, src, timeout.WhileExpr, while)
}

func checkIssueTracker(t *testing.T, src string, got lang.KernelBlocks) {
	t.Helper()
	requireKernelCounts(t, got, 1, 0, 0)
	g := got.Gates[0]
	requireGateIdentity(t, src, g, "issue_tracker", lang.KeyTypeNumber, "sync")
	requireKernelExpr(t, src, g.OnSlots[0].FromExpr, "signal.github_issue_event.incoming")
	requireKernelExpr(t, src, g.OnSlots[0].KeyExpr, "self.event.number")
	requireKernelExpr(t, src, g.OnSlots[0].WhenExpr, "")
	requireKernelAttrs(t, g.Merge, "body", "is_open", "title")
	requireKernelAttrs(t, g.Derived, "open")
	requireKernelExpr(t, src, g.Merge["is_open"], `latest_by_revision(on.sync.updated_at_seq, on.sync.state == "OPEN")`)
	requireKernelExpr(t, src, g.Derived["open"], "is_open == true")
	requireGateGC(t, src, g.GC, "is_open == false", 14*24*time.Hour)
}

func checkSofaSLA(t *testing.T, src string, got lang.KernelBlocks) {
	t.Helper()
	requireKernelCounts(t, got, 1, 1, 0)
	g := got.Gates[0]
	requireGateIdentity(t, src, g, "sofa_run_sla", lang.KeyTypeString, "started", "status")
	requireKernelExpr(t, src, g.OnSlots[0].FromExpr, "reflex.sofa_new_run.dispatch_to_sofa.succeeded")
	requireKernelExpr(t, src, g.OnSlots[1].FromExpr, "signal.sofa_run_event.run_status")
	requireKernelAttrs(t, g.Merge, "issue_number", "started_at", "terminal_at")
	requireKernelAttrs(t, g.Derived, "finished", "in_progress")
	requireKernelExpr(t, src, g.Derived["in_progress"], "started_at != null && terminal_at == null")
	requireGateGC(t, src, g.GC, "finished", 7*24*time.Hour)
	requireTimeout(t, src, got.Timeouts[0], "sofa_delivery_overdue", "gate.sofa_run_sla.in_progress", 2*time.Hour, 0)
}

func checkPRAutoMerge(t *testing.T, src string, got lang.KernelBlocks) {
	t.Helper()
	requireKernelCounts(t, got, 1, 0, 0)
	g := got.Gates[0]
	requireGateIdentity(t, src, g, "pr_auto_merge", lang.KeyTypeNumber, "pr", "ci", "review")
	requireKernelAttrs(t, g.Merge, "all_required_passed", "checks_sha", "head_sha", "labels", "pr_open", "review_sha", "review_status")
	requireKernelAttrs(t, g.Derived, "ready")
	requireKernelExpr(t, src, g.Merge["review_status"], "latest_by_revision(on.review.submitted_at_seq, on.review.verdict)")
	requireGateGC(t, src, g.GC, "pr_open == false", 7*24*time.Hour)
}

func checkSupplierOrder(t *testing.T, src string, got lang.KernelBlocks) {
	t.Helper()
	requireKernelCounts(t, got, 1, 1, 0)
	g := got.Gates[0]
	requireGateIdentity(t, src, g, "supplier_order", lang.KeyTypeString, "delay_mail", "reship_mail", "carrier_track", "warehouse_grn")
	requireKernelExpr(t, src, g.OnSlots[0].WhenExpr, "prob_above(self.result.mentions_delay, 0.80)")
	requireKernelExpr(t, src, g.OnSlots[1].WhenExpr, "prob_above(self.result.claims_reshipped, 0.80)")
	requireKernelExpr(t, src, g.OnSlots[2].WhenExpr, "")
	requireKernelAttrs(t, g.Merge, "carrier_status", "delay_at", "evidence_refs", "receipt_at", "reship_at", "waybill_at")
	requireKernelAttrs(t, g.Derived, "awaiting_waybill", "has_reship_waybill", "is_open", "latest_incident_at", "resolved", "transit_blocked")
	requireKernelExpr(t, src, g.Derived["awaiting_waybill"], "is_open && reship_at != null && !has_reship_waybill")
	requireGateGC(t, src, g.GC, "resolved", 30*24*time.Hour)
	requireTimeout(t, src, got.Timeouts[0], "missing_waybill", "gate.supplier_order.awaiting_waybill", 24*time.Hour, 12*time.Hour)
}

func checkEUVResearch(t *testing.T, src string, got lang.KernelBlocks) {
	t.Helper()
	requireKernelCounts(t, got, 0, 0, 1)
	n := got.Neurons[0]
	if n.Name != "euv_story_research" || n.Address() != "neuron.euv_story_research" || n.KeyBy != lang.KeyTypeString ||
		n.Threshold != 1 || n.Decay != 2*time.Hour || n.Cooldown != 24*time.Hour {
		t.Fatalf("wrong neuron identity or numeric fields: %+v (address %q)", n, n.Address())
	}
	requireKernelRange(t, src, n.Range, `neuron "euv_story_research"`)
	if len(n.Inputs) != 1 || n.Inputs[0].Name != "substantive_breakthrough" || n.Inputs[0].ScoreExpr == nil {
		t.Fatalf("wrong EUV neuron inputs: %+v", n.Inputs)
	}
	i := n.Inputs[0]
	requireKernelRange(t, src, i.Range, `input "substantive_breakthrough"`)
	requireKernelExpr(t, src, i.FromExpr, "judge.typesafe_noul.euv_wire_eval.completed")
	requireKernelExpr(t, src, i.KeyExpr, "self.event.story_cluster_id")
	requireKernelExpr(t, src, i.WhenExpr, "")
	requireKernelExpr(t, src, i.EvidenceKeyExpr, "")
	if len(n.Emits) != 2 || n.Emits[0].Name != "launch_study" || n.Emits[1].Name != "ping" {
		t.Fatalf("want launch_study and empty ping emits; got %+v", n.Emits)
	}
	requireKernelRange(t, src, n.Emits[0].Range, `emit "launch_study"`)
	requireKernelRange(t, src, n.Emits[1].Range, `emit "ping"`)
	requireKernelAttrs(t, n.Emits[0].Attrs, "artifact_ref", "headline")
	requireKernelExpr(t, src, n.Emits[0].Attrs["headline"], "self.event.content")
	requireKernelExpr(t, src, n.Emits[0].Attrs["artifact_ref"], "self.event.artifact_ref")
	requireKernelAttrs(t, n.Emits[1].Attrs)
}

// Kernel excerpts from architecture v2.3 §§5.1–5.5, with an empty emit in §5.4.
const issueTrackerHCL = `gate "issue_tracker" {
  key_by = number

  on "sync" {
    from = signal.github_issue_event.incoming
    key  = self.event.number
  }

  merge {
    is_open = latest_by_revision(on.sync.updated_at_seq, on.sync.state == "OPEN")
    title   = latest_by_revision(on.sync.updated_at_seq, on.sync.title)
    body    = latest_by_revision(on.sync.updated_at_seq, on.sync.body)
  }

  derived {
    open = is_open == true
  }

  gc {
    when     = is_open == false
    idle_for = "14d"
  }
}
`

const sofaSLAHCL = `gate "sofa_run_sla" {
  key_by = string # run_id

  on "started" {
    from = reflex.sofa_new_run.dispatch_to_sofa.succeeded
    key  = self.event.run_id
  }

  on "status" {
    from = signal.sofa_run_event.run_status
    key  = self.event.run_id
  }

  merge {
    started_at   = min_time(on.started.observed_at)
    terminal_at  = max_time(on.status.terminal_at)
    issue_number = max(on.started.issue_number)
  }

  derived {
    in_progress = started_at != null && terminal_at == null
    finished    = terminal_at != null
  }

  gc {
    when     = finished
    idle_for = "7d"
  }
}

timeout "sofa_delivery_overdue" {
  while = gate.sofa_run_sla.in_progress
  after = "2h"
}
`

const prAutoMergeHCL = `gate "pr_auto_merge" {
  key_by = number # pr_number

  on "pr" {
    from = signal.github_pr_state.pr
    key  = self.event.pr_number
  }

  on "ci" {
    from = signal.github_checks_rollup.ci
    key  = self.event.pr_number
  }

  on "review" {
    from = signal.github_pr_review.agent_rev
    key  = self.event.pr_number
  }

  merge {
    pr_open             = latest_by_revision(on.pr.updated_at_seq, on.pr.state == "OPEN")
    head_sha            = latest_by_revision(on.pr.updated_at_seq, on.pr.head_sha)
    labels              = latest_by_revision(on.pr.updated_at_seq, on.pr.labels)
    checks_sha          = latest_by_revision(on.ci.check_eval_seq, on.ci.head_sha)
    all_required_passed = latest_by_revision(on.ci.check_eval_seq, on.ci.all_required_passed)
    review_sha          = latest_by_revision(on.review.submitted_at_seq, on.review.commit_sha)
    review_status       = latest_by_revision(on.review.submitted_at_seq, on.review.verdict)
  }

  derived {
    ready = (
      pr_open == true &&
      head_sha != null &&
      contains(labels, "非关键路径") &&
      checks_sha == head_sha &&
      all_required_passed == true &&
      review_sha == head_sha &&
      review_status == "APPROVED"
    )
  }

  gc {
    when     = pr_open == false
    idle_for = "7d"
  }
}
`

const euvResearchHCL = `neuron "euv_story_research" {
  key_by    = string
  threshold = 1.0
  decay     = "2h"
  cooldown  = { mute_for = "24h" }

  input "substantive_breakthrough" {
    from = judge.typesafe_noul.euv_wire_eval.completed
    key  = self.event.story_cluster_id
    score = (
      prob_above(self.result.relates_to_euv_core, 0.80) &&
      prob_above(self.result.is_substantive_news, 0.75) &&
      !prob_above(self.result.is_retraction, 0.50)
    ) ? 1.0 : 0.0
  }

  emit "launch_study" {
    headline     = self.event.content
    artifact_ref = self.event.artifact_ref
  }

  emit "ping" {}
}
`

const supplierOrderHCL = `gate "supplier_order" {
  key_by = string # order_id

  on "delay_mail" {
    from = judge.typesafe_noul.mail_intent.completed
    when = prob_above(self.result.mentions_delay, 0.80)
    key  = self.event.extracted_order_id
  }

  on "reship_mail" {
    from = judge.typesafe_noul.mail_intent.completed
    when = prob_above(self.result.claims_reshipped, 0.80)
    key  = self.event.extracted_order_id
  }

  on "carrier_track" {
    from = signal.logistics_carrier_event.waybill_feed
    key  = self.event.order_id
  }

  on "warehouse_grn" {
    from = signal.erp_goods_receipt.warehouse_grn
    key  = self.event.order_id
  }

  # 半格事实归并：跨异构通道比较业务先后采用可信源端 occurred_at（或发货批次号 shipment_seq），避免采集器延迟污染业务时序
  merge {
    delay_at       = max_time(on.delay_mail.occurred_at)
    reship_at      = max_time(on.reship_mail.occurred_at)
    waybill_at     = max_time(on.carrier_track.occurred_at)
    receipt_at     = max_time(on.warehouse_grn.occurred_at)
    carrier_status = latest_by_revision(on.carrier_track.status_seq, on.carrier_track.status)

    evidence_refs  = set_union(
      on.delay_mail.artifact_ref,
      on.reship_mail.artifact_ref,
      on.carrier_track.artifact_ref,
      on.warehouse_grn.artifact_ref,
    )
  }

  derived {
    latest_incident_at = max_time(delay_at, reship_at)
    is_open            = latest_incident_at != null && (receipt_at == null || receipt_at < latest_incident_at)
    has_reship_waybill = reship_at != null && waybill_at != null && waybill_at >= reship_at

    # 三根清晰的输出引脚：一旦收到新运单或仓库直接签收，awaiting_waybill 立即跌回 false 自动取消 timeout
    awaiting_waybill   = is_open && reship_at != null && !has_reship_waybill
    transit_blocked    = is_open && carrier_status == "exception"
    resolved           = latest_incident_at != null && receipt_at != null && receipt_at >= latest_incident_at
  }

  gc {
    when     = resolved
    idle_for = "30d"
  }
}

timeout "missing_waybill" {
  while        = gate.supplier_order.awaiting_waybill
  after        = "24h"
  repeat_every = "12h"
}
`

const (
	gateOnHCL = `  on "entry" {
    from = signal.demo_event.source
    key = self.event.id
  }
`
	gateMergeHCL   = "  merge { stored = max(on.entry.value) }\n"
	gateDerivedHCL = "  derived { ready = stored != null }\n"
	gateGCHCL      = `  gc {
    when = ready
    idle_for = "1d"
  }
`
	basicGateHCL    = "gate \"dup\" {\n  key_by = string\n" + gateOnHCL + gateMergeHCL + gateDerivedHCL + gateGCHCL + "}\n"
	basicTimeoutHCL = `timeout "dup" {
  while = gate.dup.ready
  after = "1d"
  repeat_every = "2h"
}
`
	neuronInputHCL = `  input "entry" {
    from = signal.demo_event.source
    key = self.event.id
    score = self.event.weight
  }
`
	neuronEmitHCL  = "  emit \"entry\" { value = self.event.value }\n"
	basicNeuronHCL = "neuron \"dup\" {\n  key_by = number\n  threshold = 1.25\n  decay = \"1h\"\n  cooldown = { mute_for = \"2h\" }\n" +
		neuronInputHCL + neuronEmitHCL + "}\n"
)

// Every rejection row changes exactly one rule in a valid block, so an error
// from a different invalid field cannot satisfy the expected diagnostic.
type kernelRejection struct {
	name, before, after, token string
}

func TestKernelBlocks_Adversarial(t *testing.T) {
	// Probe 1: golden metadata and sibling decoders share the block stream; there are no lifecycle hooks.
	// Probe 2: shared names survive across kinds; duplicates and merge/derived collisions fail within a namespace.
	// Probe 3: diagnostic order checks the expected keys before comparing repeated decodes.
	// Probe 4: decode after rejection reloads the same address from corrected source.
	// Probe 5: golden metadata and sibling decoders use the production raw HCL loading path.
	t.Parallel()
	t.Run("shared names", adversarialKernelSharedNames)
	t.Run("duplicate addresses", adversarialKernelDuplicateAddresses)
	t.Run("duplicate address with invalid body", adversarialKernelDuplicateInvalidBody)
	t.Run("grouped static literals", adversarialKernelGroupedLiterals)
	t.Run("gate rejections", adversarialGateRejections)
	t.Run("timeout rejections", adversarialTimeoutRejections)
	t.Run("neuron rejections", adversarialNeuronRejections)
	t.Run("diagnostic order", adversarialKernelDiagnosticOrder)
	t.Run("decode after rejection", adversarialKernelReload)
	t.Run("golden metadata and sibling decoders", adversarialKernelGoldenMeta)
}

func adversarialGateRejections(t *testing.T) {
	t.Parallel()
	runKernelRejections(t, basicGateHCL, []kernelRejection{
		{"missing on", gateOnHCL, "", "on"},
		{"missing merge", gateMergeHCL, "", "merge"},
		{"missing derived", gateDerivedHCL, "", "derived"},
		{"duplicate on", gateOnHCL, gateOnHCL + gateOnHCL, "entry"},
		{"duplicate merge", gateMergeHCL, gateMergeHCL + gateMergeHCL, "merge"},
		{"duplicate derived", gateDerivedHCL, gateDerivedHCL + gateDerivedHCL, "derived"},
		{"duplicate gc", gateGCHCL, gateGCHCL + gateGCHCL, "gc"},
		{"merge/derived collision", "ready = stored != null", "stored = stored != null", "stored&conflict|collision|duplicate|same|both|already|overlap|collides|merge|derived"},
		{"empty merge", gateMergeHCL, "  merge {}\n", "merge"},
		{"empty derived", gateDerivedHCL, "  derived {}\n", "derived"},
		{"meta only merge", gateMergeHCL, "  merge { depends_on = [] }\n", "merge"},
		{"meta only derived", gateDerivedHCL, "  derived { depends_on = [] }\n", "derived"},
		{"labeled merge", "merge {", `merge "extra" {`, "merge"},
		{"labeled derived", "derived {", `derived "extra" {`, "derived"},
		{"labeled gc", "gc {", `gc "extra" {`, "gc"},
		{"missing gate label", `gate "dup"`, "gate", "gate"},
		{"blank gate label", `gate "dup"`, `gate "  "`, "gate"},
		{"extra gate label", `gate "dup"`, `gate "dup" "extra"`, "gate"},
		{"missing on label", `on "entry"`, "on", "on"},
		{"blank on label", `on "entry"`, `on "\t"`, "on"},
		{"extra on label", `on "entry"`, `on "entry" "extra"`, "on"},
		{"missing key_by", "  key_by = string\n", "", "key_by"},
		{"wrong key_by root", "key_by = string", "key_by = bool", "key_by"},
		{"quoted key_by", "key_by = string", `key_by = "string"`, "key_by"},
		{"multi-segment key_by", "key_by = string", "key_by = string.foo", "key_by"},
		{"unknown gate attribute", "  key_by = string\n", "  key_by = string\n  bad_attr = true\n", "bad_attr"},
		{"unknown gate child", gateGCHCL, gateGCHCL + "  bad_child {}\n", "bad_child"},
		{"missing on.from", "    from = signal.demo_event.source\n", "", "from"},
		{"missing on.key", "    key = self.event.id\n", "", "key"},
		{"unknown on attribute", "    key = self.event.id\n", "    key = self.event.id\n    bad_attr = true\n", "bad_attr"},
		{"unknown on child", `on "entry" {`, "on \"entry\" {\n    bad_child {}", "bad_child"},
		{"unknown merge child", gateMergeHCL, "  merge {\n    stored = 1\n    bad_child {}\n  }\n", "bad_child"},
		{"unknown derived child", gateDerivedHCL, "  derived {\n    ready = true\n    bad_child {}\n  }\n", "bad_child"},
		{"missing gc.when", "    when = ready\n", "", "when"},
		{"missing gc.idle_for", "    idle_for = \"1d\"\n", "", "idle_for"},
		{"zero gc.idle_for", `idle_for = "1d"`, `idle_for = "0d"`, "idle_for"},
		{"dynamic gc.idle_for", `idle_for = "1d"`, `idle_for = local.retention`, "idle_for"},
		{"unknown gc attribute", "    when = ready\n", "    when = ready\n    bad_attr = true\n", "bad_attr"},
		{"unknown gc child", "gc {", "gc {\n    bad_child {}", "bad_child"},
	})
}

func adversarialTimeoutRejections(t *testing.T) {
	t.Parallel()
	runKernelRejections(t, basicTimeoutHCL, []kernelRejection{
		{"missing while", "  while = gate.dup.ready\n", "", "while"},
		{"missing after", "  after = \"1d\"\n", "", "after"},
		{"zero after", `after = "1d"`, `after = "0s"`, "after"},
		{"non-string after", `after = "1d"`, `after = 1`, "after"},
		{"overflowing after", `after = "1d"`, `after = "106751d24h"`, "after"},
		{"negative repeat_every", `repeat_every = "2h"`, `repeat_every = "-1h"`, "repeat_every"},
		{"zero repeat_every", `repeat_every = "2h"`, `repeat_every = "0d"`, "repeat_every"},
		{"dynamic repeat_every", `repeat_every = "2h"`, `repeat_every = var.interval`, "repeat_every"},
		{"unknown timeout child", `timeout "dup" {`, "timeout \"dup\" {\n  bad_child {}", "bad_child"},
		{"unknown timeout attribute", `timeout "dup" {`, "timeout \"dup\" {\n  bad_attr = true", "bad_attr"},
		{"missing timeout label", `timeout "dup"`, "timeout", "timeout"},
		{"blank timeout label", `timeout "dup"`, `timeout " "`, "timeout"},
		{"extra timeout label", `timeout "dup"`, `timeout "dup" "extra"`, "timeout"},
	})
}

func adversarialNeuronRejections(t *testing.T) {
	t.Parallel()
	runKernelRejections(t, basicNeuronHCL, []kernelRejection{
		{"missing threshold", "  threshold = 1.25\n", "", "threshold"},
		{"zero threshold", "threshold = 1.25", "threshold = 0", "threshold"},
		{"negative threshold", "threshold = 1.25", "threshold = -1", "threshold"},
		{"string threshold", "threshold = 1.25", `threshold = "1.0"`, "threshold"},
		{"infinite threshold", "threshold = 1.25", "threshold = 1e400", "threshold"},
		{"null threshold", "threshold = 1.25", "threshold = null", "threshold"},
		{"dynamic threshold", "threshold = 1.25", "threshold = local.threshold", "threshold"},
		{"missing decay", "  decay = \"1h\"\n", "", "decay"},
		{"zero decay", `decay = "1h"`, `decay = "0s"`, "decay"},
		{"empty cooldown", `{ mute_for = "2h" }`, `{}`, "cooldown|mute_for"},
		{"unknown cooldown key", `{ mute_for = "2h" }`, `{ unknown = "1h" }`, "unknown"},
		{"unknown key alongside mute_for", `{ mute_for = "2h" }`, `{ mute_for = "2h", unexpected = "1h" }`, "unexpected"},
		{"null cooldown", `{ mute_for = "2h" }`, `null`, "cooldown"},
		{"non-object cooldown", `{ mute_for = "2h" }`, `["2h"]`, "cooldown"},
		{"computed object cooldown", `{ mute_for = "2h" }`, `true ? { mute_for = "2h" } : { mute_for = "1h" }`, "cooldown"},
		{"non-string mute_for", `{ mute_for = "2h" }`, `{ mute_for = 2 }`, "mute_for"},
		{"dynamic mute_for", `{ mute_for = "2h" }`, `{ mute_for = var.interval }`, "mute_for"},
		{"zero mute_for", `{ mute_for = "2h" }`, `{ mute_for = "0d" }`, "mute_for"},
		{"no input", neuronInputHCL, "", "input"},
		{"no emit", neuronEmitHCL, "", "emit"},
		{"duplicate input", neuronInputHCL, neuronInputHCL + neuronInputHCL, "entry"},
		{"duplicate emit", neuronEmitHCL, neuronEmitHCL + neuronEmitHCL, "entry"},
		{"missing neuron label", `neuron "dup"`, "neuron", "neuron"},
		{"blank neuron label", `neuron "dup"`, `neuron " "`, "neuron"},
		{"extra neuron label", `neuron "dup"`, `neuron "dup" "extra"`, "neuron"},
		{"missing input label", `input "entry"`, "input", "input"},
		{"blank input label", `input "entry"`, `input " "`, "input"},
		{"extra input label", `input "entry"`, `input "entry" "extra"`, "input"},
		{"missing emit label", `emit "entry"`, "emit", "emit"},
		{"blank emit label", `emit "entry"`, `emit " "`, "emit"},
		{"extra emit label", `emit "entry"`, `emit "entry" "extra"`, "emit"},
		{"missing neuron key_by", "  key_by = number\n", "", "key_by"},
		{"invalid neuron key_by", "key_by = number", "key_by = bool", "key_by"},
		{"missing input from", "    from = signal.demo_event.source\n", "", "from"},
		{"missing input key", "    key = self.event.id\n", "", "key"},
		{"missing input score", "    score = self.event.weight\n", "", "score"},
		{"unknown input attribute", "    score = self.event.weight\n", "    score = self.event.weight\n    bad_attr = true\n", "bad_attr"},
		{"unknown input child", `input "entry" {`, "input \"entry\" {\n    bad_child {}", "bad_child"},
		{"unknown emit child", neuronEmitHCL, "  emit \"entry\" {\n    value = 1\n    bad_child {}\n  }\n", "bad_child"},
		{"unknown neuron child", `neuron "dup" {`, "neuron \"dup\" {\n  bad_child {}", "bad_child"},
		{"unknown neuron attribute", `neuron "dup" {`, "neuron \"dup\" {\n  bad_attr = true", "bad_attr"},
	})
}

func runKernelRejections(t *testing.T, base string, rows []kernelRejection) {
	t.Helper()
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			if strings.Count(base, row.before) != 1 || row.before == row.after {
				t.Fatalf("bad test edit %q → %q", row.before, row.after)
			}
			src := strings.Replace(base, row.before, row.after, 1)
			blocks := loadKernelHCL(t, src, 1)
			_, diags := lang.DecodeKernelBlocks(blocks)
			requireKernelError(t, diags, row.token)
		})
	}
}

func findKernelError(diags hcl.Diagnostics, terms string) *hcl.Diagnostic {
	for _, d := range diags {
		if d.Severity != hcl.DiagError {
			continue
		}
		words := strings.FieldsFunc(strings.ToLower(d.Summary+" "+d.Detail), func(r rune) bool {
			return !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_' && r != '.'
		})
		if kernelDiagnosticMatches(words, terms) {
			return d
		}
	}
	return nil
}

func requireKernelError(t *testing.T, diags hcl.Diagnostics, terms string) {
	t.Helper()
	if findKernelError(diags, terms) != nil {
		return
	}
	t.Fatalf("want an error mentioning %q; got %q", terms, kernelDiagnosticSequence(diags))
}

func requireKernelErrorInBlock(t *testing.T, diags hcl.Diagnostics, terms string, block *golden.HclBlock) {
	t.Helper()
	d := findKernelError(diags, terms)
	if d == nil {
		t.Fatalf("want an error mentioning %q; got %q", terms, kernelDiagnosticSequence(diags))
	}
	if d.Subject == nil {
		t.Fatalf("diagnostic %q has no subject", terms)
	}
	start := block.TypeRange.Start.Byte
	end := block.CloseBraceRange.End.Byte
	if d.Subject.Start.Byte < start || d.Subject.Start.Byte >= end {
		t.Fatalf("diagnostic %q subject = %v; want within block [%d,%d)", terms, d.Subject, start, end)
	}
}

func requireKernelErrorAtBlockStart(t *testing.T, diags hcl.Diagnostics, terms string, block *golden.HclBlock) {
	t.Helper()
	d := findKernelError(diags, terms)
	if d == nil {
		t.Fatalf("want an error mentioning %q; got %q", terms, kernelDiagnosticSequence(diags))
	}
	if d.Subject == nil || d.Subject.Start.Byte != block.TypeRange.Start.Byte {
		t.Fatalf("diagnostic %q subject = %v; want block start %v", terms, d.Subject, block.TypeRange.Start)
	}
}

// Terms separated by & must occur in the same error; | permits alternate wording.
func kernelDiagnosticMatches(words []string, terms string) bool {
	for group := range strings.SplitSeq(terms, "&") {
		if !slices.ContainsFunc(strings.Split(group, "|"), func(term string) bool {
			return slices.ContainsFunc(words, func(word string) bool {
				return strings.TrimRight(word, ".") == term || slices.Contains(strings.Split(word, "."), term) || word == term+"s"
			})
		}) {
			return false
		}
	}
	return true
}

func adversarialKernelDuplicateAddresses(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ kind, src string }{
		{"gate", basicGateHCL}, {"timeout", basicTimeoutHCL}, {"neuron", basicNeuronHCL},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			t.Parallel()
			blocks := loadKernelHCL(t, tc.src+tc.src, 2)
			if blocks[0].Type != tc.kind || blocks[1].Type != tc.kind ||
				!slices.Equal(blocks[0].Labels, []string{"dup"}) || !slices.Equal(blocks[1].Labels, []string{"dup"}) {
				t.Fatal("duplicate addresses did not reach the decoder")
			}
			_, diags := lang.DecodeKernelBlocks(blocks)
			requireKernelError(t, diags, tc.kind+".dup")
		})
	}
}

func adversarialKernelSharedNames(t *testing.T) {
	t.Parallel()
	src := strings.Replace(basicGateHCL, gateGCHCL, "", 1) + basicTimeoutHCL + basicNeuronHCL
	blocks := loadKernelHCL(t, src, 3)
	for _, b := range blocks {
		if !slices.Equal(b.Labels, []string{"dup"}) {
			t.Fatalf("shared label did not reach decoder for %s: %q", b.Type, b.Labels)
		}
	}
	got, diags := lang.DecodeKernelBlocks(blocks)
	requireKernelClean(t, diags)
	requireKernelCounts(t, got, 1, 1, 1)
	requireGateIdentity(t, src, got.Gates[0], "dup", lang.KeyTypeString, "entry")
	if got.Gates[0].GC != nil {
		t.Fatalf("omitted gc populated as %+v", got.Gates[0].GC)
	}
	requireTimeout(t, src, got.Timeouts[0], "dup", "gate.dup.ready", 24*time.Hour, 2*time.Hour)
	n := got.Neurons[0]
	if n.Address() != "neuron.dup" || n.KeyBy != lang.KeyTypeNumber || n.Threshold != 1.25 ||
		n.Decay != time.Hour || n.Cooldown != 2*time.Hour {
		t.Fatalf("neuron at shared name has wrong values: %+v", n)
	}
	if len(n.Inputs) != 1 || n.Inputs[0].Name != "entry" || len(n.Emits) != 1 || n.Emits[0].Name != "entry" {
		t.Fatalf("input/emit name collision lost data: %+v / %+v", n.Inputs, n.Emits)
	}
	requireKernelExpr(t, src, n.Inputs[0].ScoreExpr, "self.event.weight")
	requireKernelAttrs(t, n.Emits[0].Attrs, "value")
	requireKernelExpr(t, src, n.Emits[0].Attrs["value"], "self.event.value")
}

func adversarialKernelDiagnosticOrder(t *testing.T) {
	t.Parallel()
	const attrs = "  z_extra = true\n  a_extra = true\n  m_extra = true\n"
	const merge = "  merge {\n    z_pin = 1\n    a_pin = 2\n    m_pin = 3\n  }\n"
	const derived = "  derived {\n    z_pin = true\n    a_pin = true\n    m_pin = true\n  }\n"
	for _, tc := range []struct {
		name string
		src  string
		keys []string
	}{
		{"unknown attributes", strings.Replace(basicGateHCL, "  key_by = string\n", "  key_by = string\n"+attrs, 1),
			[]string{"a_extra", "m_extra", "z_extra"}},
		{"merge/derived conflicts", strings.Replace(basicGateHCL, gateMergeHCL+gateDerivedHCL, merge+derived, 1),
			[]string{"a_pin", "m_pin", "z_pin"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			blocks := loadKernelHCL(t, tc.src, 1)
			for _, key := range tc.keys {
				if !strings.Contains(tc.src, key+" = ") {
					t.Fatalf("order fixture is missing %q", key)
				}
			}
			_, first := lang.DecodeKernelBlocks(blocks)
			requireKernelErrorOrder(t, first, tc.keys)
			want := kernelDiagnosticSequence(first)
			for run := range 40 {
				_, diags := lang.DecodeKernelBlocks(loadKernelHCL(t, tc.src, 1))
				if got := kernelDiagnosticSequence(diags); !slices.Equal(got, want) {
					t.Fatalf("diagnostics changed on run %d: %q; want %q", run+2, got, want)
				}
			}
		})
	}
}

func requireKernelErrorOrder(t *testing.T, diags hcl.Diagnostics, want []string) {
	t.Helper()
	var got []string
	for _, d := range diags {
		if d.Severity != hcl.DiagError {
			continue
		}
		for _, k := range want {
			if strings.Contains(d.Summary+" "+d.Detail, k) {
				got = append(got, k)
			}
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("diagnostic key order = %q; want %q; all diagnostics: %q", got, want, kernelDiagnosticSequence(diags))
	}
}

func kernelDiagnosticSequence(diags hcl.Diagnostics) []string {
	var seq []string
	for _, d := range diags {
		seq = append(seq, fmt.Sprintf("%v %s: %s [subject=%v, context=%v]", d.Severity, d.Summary, d.Detail, d.Subject, d.Context))
	}
	return seq
}

func adversarialKernelReload(t *testing.T) {
	t.Parallel()
	const valid = basicTimeoutHCL + basicGateHCL
	invalid := strings.Replace(valid, `after = "1d"`, `after = "0s"`, 1)
	badBlocks := loadKernelHCL(t, invalid, 2)
	_, badDiags := lang.DecodeKernelBlocks(badBlocks)
	goodBlocks := loadKernelHCL(t, valid, 2)
	got, goodDiags := lang.DecodeKernelBlocks(goodBlocks)
	requireKernelError(t, badDiags, "after")
	requireKernelClean(t, goodDiags)
	requireKernelCounts(t, got, 1, 1, 0)
	requireGateIdentity(t, valid, got.Gates[0], "dup", lang.KeyTypeString, "entry")
	requireTimeout(t, valid, got.Timeouts[0], "dup", "gate.dup.ready", 24*time.Hour, 2*time.Hour)
}

const kernelMetaHCL = `
  for_each = { example = 1 }
  depends_on = []
  precondition {
    condition = true
    error_message = "fixture guard"
  }
  dynamic "ignored" {
    for_each = []
    content {}
  }
`

const kernelMetaFixture = `nerv {}
provider "example" { alias = "work" }
gate "门控" {` + kernelMetaHCL + `
  key_by = string
  on "输入" {` + kernelMetaHCL + `
    from = signal.demo_event.source
    key = self.event.id
  }
  merge {` + kernelMetaHCL + `
    stored = max(on.输入.value)
  }
  derived {` + kernelMetaHCL + `
    ready = stored != null
  }
  gc {` + kernelMetaHCL + `
    when = ready
    idle_for = "1d12h"
  }
}
timeout "提醒" {` + kernelMetaHCL + `
  while = gate.门控.ready
  after = "500ms"
}
neuron "研究" {` + kernelMetaHCL + `
  key_by = number
  threshold = 1.25
  decay = "1.5d"
  input "实质" {` + kernelMetaHCL + `
    from = signal.demo_event.source
    key = self.event.id
    score = self.event.weight
    when = self.event.relevant
    evidence_key = self.event.digest
  }
  input "反证" {
    from = signal.demo_event.source
    key = self.event.id
    score = -1
  }
  emit "负载" {` + kernelMetaHCL + `
    résumé = self.event.title
  }
}
`

func adversarialKernelGoldenMeta(t *testing.T) {
	t.Parallel()
	blocks := loadKernelHCL(t, kernelMetaFixture, 5)
	for _, b := range blocks[2:] {
		requireGoldenMetaFixture(t, b)
		for _, child := range b.NestedBlocks() {
			if !golden.MetaNestedBlockNames.Contains(child.Type) && !slices.Equal(child.Labels, []string{"反证"}) {
				requireGoldenMetaFixture(t, child)
			}
		}
	}
	requireKernelSiblingHeaders(t, blocks)
	got, diags := lang.DecodeKernelBlocks(blocks)
	requireKernelSiblingHeaders(t, blocks)
	repeated, repeatedDiags := lang.DecodeKernelBlocks(blocks)
	checkKernelMetaDecode(t, got, diags)
	checkKernelMetaDecode(t, repeated, repeatedDiags)
}

func requireGoldenMetaFixture(t *testing.T, b *golden.HclBlock) {
	t.Helper()
	for _, attr := range []string{"for_each", "depends_on"} {
		if b.Body.Attributes[attr] == nil {
			t.Fatalf("golden fixture lost %s on %s %q", attr, b.Type, b.Labels)
		}
	}
	for _, kind := range []string{"dynamic", "precondition"} {
		if !slices.ContainsFunc(b.NestedBlocks(), func(child *golden.HclBlock) bool { return child.Type == kind }) {
			t.Fatalf("golden fixture lost %s on %s %q", kind, b.Type, b.Labels)
		}
	}
}

func requireKernelSiblingHeaders(t *testing.T, blocks []*golden.HclBlock) {
	t.Helper()
	header, headerDiags := lang.DecodeNervBlocks(blocks)
	providers, providerDiags := lang.DecodeProviderBlocks(blocks)
	if headerDiags.HasErrors() || providerDiags.HasErrors() || header == nil ||
		len(providers) != 1 || providers[0].Address() != "provider.example.work" {
		t.Fatalf("sibling header decode = %+v / %+v; diagnostics = %v / %v", header, providers, headerDiags, providerDiags)
	}
}

func checkKernelMetaDecode(t *testing.T, got lang.KernelBlocks, diags hcl.Diagnostics) {
	t.Helper()
	requireKernelClean(t, diags)
	requireKernelCounts(t, got, 1, 1, 1)
	g := got.Gates[0]
	requireGateIdentity(t, kernelMetaFixture, g, "门控", lang.KeyTypeString, "输入")
	requireKernelAttrs(t, g.Merge, "stored")
	requireKernelAttrs(t, g.Derived, "ready")
	requireGateGC(t, kernelMetaFixture, g.GC, "ready", 36*time.Hour)
	requireTimeout(t, kernelMetaFixture, got.Timeouts[0], "提醒", "gate.门控.ready", 500*time.Millisecond, 0)
	n := got.Neurons[0]
	if n.Name != "研究" || n.Address() != "neuron.研究" || n.KeyBy != lang.KeyTypeNumber ||
		n.Threshold != 1.25 || n.Decay != 36*time.Hour || n.Cooldown != 0 {
		t.Fatalf("wrong metadata neuron values: %+v (address %q)", n, n.Address())
	}
	if len(n.Inputs) != 2 || n.Inputs[0].Name != "实质" || n.Inputs[1].Name != "反证" ||
		len(n.Emits) != 1 || n.Emits[0].Name != "负载" {
		t.Fatalf("wrong metadata neuron inputs or emits: %+v / %+v", n.Inputs, n.Emits)
	}
	requireKernelExpr(t, kernelMetaFixture, n.Inputs[0].WhenExpr, "self.event.relevant")
	requireKernelExpr(t, kernelMetaFixture, n.Inputs[0].EvidenceKeyExpr, "self.event.digest")
	requireKernelExpr(t, kernelMetaFixture, n.Inputs[1].ScoreExpr, "-1")
	requireKernelAttrs(t, n.Emits[0].Attrs, "résumé")
	requireKernelExpr(t, kernelMetaFixture, n.Emits[0].Attrs["résumé"], "self.event.title")
}

func adversarialKernelDuplicateInvalidBody(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		kind, base, validAttr, invalidAttr, field string
	}{
		{"gate", basicGateHCL, "key_by = string", "key_by = bool", "key_by"},
		{"timeout", basicTimeoutHCL, `after = "1d"`, `after = "0s"`, "after"},
		{"neuron", basicNeuronHCL, "threshold = 1.25", "threshold = 0", "threshold"},
	} {
		for _, order := range []struct {
			name         string
			invalidFirst bool
		}{
			{"valid-first", false},
			{"invalid-first", true},
		} {
			t.Run(tc.kind+"/"+order.name, func(t *testing.T) {
				t.Parallel()
				invalid := strings.Replace(tc.base, tc.validAttr, tc.invalidAttr, 1)
				if invalid == tc.base {
					t.Fatalf("fixture edit %q -> %q did not change source", tc.validAttr, tc.invalidAttr)
				}
				src := tc.base + invalid
				invalidBlockIndex := 1
				if order.invalidFirst {
					src = invalid + tc.base
					invalidBlockIndex = 0
				}
				blocks := loadKernelHCL(t, src, 2)
				if blocks[0].Type != tc.kind || blocks[1].Type != tc.kind {
					t.Fatalf("loaded block types = %q, %q; want both %q", blocks[0].Type, blocks[1].Type, tc.kind)
				}
				got, diags := lang.DecodeKernelBlocks(blocks)
				requireKernelErrorInBlock(t, diags, tc.field, blocks[invalidBlockIndex])
				requireKernelErrorAtBlockStart(t, diags, tc.kind+".dup", blocks[1])
				if order.invalidFirst {
					requireKernelCounts(t, got, 0, 0, 0)
					return
				}
				switch tc.kind {
				case "gate":
					requireKernelCounts(t, got, 1, 0, 0)
				case "timeout":
					requireKernelCounts(t, got, 0, 1, 0)
				case "neuron":
					requireKernelCounts(t, got, 0, 0, 1)
				}
			})
		}
	}
}

func adversarialKernelGroupedLiterals(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, base, before, after string
		want                      time.Duration
		get                       func(lang.KernelBlocks) time.Duration
	}{
		{"after", basicTimeoutHCL, `after = "1d"`, `after = ("1d")`, 24 * time.Hour,
			func(got lang.KernelBlocks) time.Duration { return got.Timeouts[0].After }},
		{"repeat_every", basicTimeoutHCL, `repeat_every = "2h"`, `repeat_every = ("2h")`, 2 * time.Hour,
			func(got lang.KernelBlocks) time.Duration { return got.Timeouts[0].RepeatEvery }},
		{"idle_for", basicGateHCL, `idle_for = "1d"`, `idle_for = ("1d")`, 24 * time.Hour,
			func(got lang.KernelBlocks) time.Duration { return got.Gates[0].GC.IdleFor }},
		{"decay", basicNeuronHCL, `decay = "1h"`, `decay = ("1h")`, time.Hour,
			func(got lang.KernelBlocks) time.Duration { return got.Neurons[0].Decay }},
		{"cooldown object", basicNeuronHCL, `{ mute_for = "2h" }`, `({ mute_for = "2h" })`, 2 * time.Hour,
			func(got lang.KernelBlocks) time.Duration { return got.Neurons[0].Cooldown }},
		{"mute_for", basicNeuronHCL, `{ mute_for = "2h" }`, `{ mute_for = (("2h")) }`, 2 * time.Hour,
			func(got lang.KernelBlocks) time.Duration { return got.Neurons[0].Cooldown }},
	} {
		t.Run("accept/"+tc.name, func(t *testing.T) {
			t.Parallel()
			if strings.Count(tc.base, tc.before) != 1 {
				t.Fatalf("fixture %q occurs %d times; want 1", tc.before, strings.Count(tc.base, tc.before))
			}
			src := strings.Replace(tc.base, tc.before, tc.after, 1)
			got, diags := lang.DecodeKernelBlocks(loadKernelHCL(t, src, 1))
			requireKernelClean(t, diags)
			if d := tc.get(got); d != tc.want {
				t.Fatalf("%s = %v; want %v", tc.name, d, tc.want)
			}
		})
	}

	for _, tc := range []struct {
		name, base, before, after, token string
	}{
		{"timeout after variable", basicTimeoutHCL, `after = "1d"`, `after = (var.interval)`, "after"},
		{"timeout after non-string", basicTimeoutHCL, `after = "1d"`, `after = (1)`, "after"},
		{"timeout repeat variable", basicTimeoutHCL, `repeat_every = "2h"`, `repeat_every = (var.interval)`, "repeat_every"},
		{"gate idle_for variable", basicGateHCL, `idle_for = "1d"`, `idle_for = (var.retention)`, "idle_for"},
		{"neuron decay variable", basicNeuronHCL, `decay = "1h"`, `decay = (var.decay)`, "decay"},
		{"neuron cooldown variable", basicNeuronHCL, `{ mute_for = "2h" }`, `(var.cooldown)`, "cooldown"},
		{"neuron cooldown conditional", basicNeuronHCL, `{ mute_for = "2h" }`, `(true ? { mute_for = "2h" } : { mute_for = "1h" })`, "cooldown"},
		{"neuron mute_for variable", basicNeuronHCL, `{ mute_for = "2h" }`, `{ mute_for = (var.interval) }`, "mute_for"},
		{"neuron mute_for non-string", basicNeuronHCL, `{ mute_for = "2h" }`, `{ mute_for = (2) }`, "mute_for"},
	} {
		t.Run("reject/"+tc.name, func(t *testing.T) {
			t.Parallel()
			if strings.Count(tc.base, tc.before) != 1 {
				t.Fatalf("fixture %q occurs %d times; want 1", tc.before, strings.Count(tc.base, tc.before))
			}
			src := strings.Replace(tc.base, tc.before, tc.after, 1)
			_, diags := lang.DecodeKernelBlocks(loadKernelHCL(t, src, 1))
			requireKernelError(t, diags, tc.token)
		})
	}
}
