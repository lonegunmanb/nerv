package cli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"mime"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	reflexgen "github.com/lonegunmanb/nerv/internal/actor/gen/reflex"
	reflexdomain "github.com/lonegunmanb/nerv/internal/actor/reflex/domain"
	"github.com/lonegunmanb/nerv/internal/cli"
	"github.com/lonegunmanb/nerv/internal/runtime/engine"
	"github.com/lonegunmanb/nerv/internal/server"
	"github.com/lonegunmanb/nerv/internal/store"
	"github.com/lonegunmanb/nerv/internal/webui"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/lonegunmanb/nerv/providers/github"
	"github.com/lonegunmanb/nerv/providers/sofa"
)

const (
	step4CI       = "/ops/ci"
	step4Vault    = "/sec/vault"
	step4Cool     = "cooldown-42"
	step4Review   = "review-43"
	step4Secret   = "vault-only-43"
	step4Dirs     = "/api/v1/directories"
	step4Actions  = "/api/v1/actions"
	step4Overview = "/api/v1/overview"
)

func TestStep4E2E_Adversarial(t *testing.T) {
	// Probe 1: Topology and actions agree on cooldown after a live move and repeated triggers.
	// Probe 2: Public and vault units share the same reflex address, issue key, and trigger event.
	// Probe 3: Provider POST counts and independently reopened SQLite verify isolation and persisted audit.
	// Probe 4: Compare owner and agent REST/WS, test indistinguishable 404s, and triage an actual lost receipt.
	// Probe 5: Real cli.Execute + default SQLite + embedded SPA and graceful shutdown with live WebSockets.
	t.Parallel()
	fixture, opts, failedWrites := step4ProviderFixture(t)
	d := step4Start(t, opts)
	step4AssertSPA(t, d)
	step4CreateDirs(t, d)
	step4AddRules(t, d, opts, fixture.github.server.URL)
	step4MoveCooldownUnit(t, d)
	step4TriggerActions(t, d, fixture)
	step4AssertCooldown(t, d)
	step4AssertViewpoint(t, d)

	owner := d.connect(t, false)
	agent := d.connect(t, true)
	review, secret := step4SharedUnknowns(t, d)
	step4Confirm(t, d, review, secret)
	step4Archive(t, d, opts)
	// Publishing private before public lets the latter act as an ordered positive
	// fence on the agent stream. No sleep or absence-only timeout can pass it.
	private := owner.expect(t, d.ctx, step4Secret, step4Vault)
	public := owner.expect(t, d.ctx, step4Review, step4CI)
	visible := agent.expect(t, d.ctx, step4Review, step4CI)
	if private.Seq >= public.Seq || visible != public {
		t.Fatalf("inconsistent wire pulses: private=%+v public=%+v agent=%+v", private, public, visible)
	}
	d.stop(t)
	owner.expectShutdown(t)
	agent.expectShutdown(t)
	step4AssertAudit(t, d.state, &review)
	if got := fixture.github.snapshot(); got.postAttempts != 1 || len(got.replies) != 1 || got.replies[0].issue != 42 {
		t.Fatalf("cooldown allowed an extra provider write: %+v", got.replies)
	}
	if got := failedWrites.Load(); got != 2 {
		t.Fatalf("want one failed write per unknown action and zero triage/revoke replays, got %d failed writes", got)
	}
}

// Only the fixture declares GitHub comments non-replayable, via the public
// provider schema. The unchanged production handler still sends the HTTP write.
// The HCL compiler gets reflex idempotency from the provider, not an HCL override.
type step4GitHub struct{ *github.Provider }

func (p step4GitHub) Schemas() []plugin.BlockSchema {
	schemas := p.Provider.Schemas()
	for i := range schemas {
		if schemas[i].Kind == plugin.KindReflex && schemas[i].TypeName == github.CommentIssueAction {
			schemas[i].Idempotency = plugin.IdempotencyNonReplayable
		}
	}
	return schemas
}

func step4ProviderFixture(t *testing.T) (*step2Fixture, cli.Options, *atomic.Int32) {
	t.Helper()
	f := newStep2Fixture(t)
	opts := f.options(t)
	reg := plugin.NewRegistry()
	for _, provider := range []plugin.Provider{step4GitHub{github.NewProvider()}, sofa.NewProvider()} {
		if err := reg.Register(provider); err != nil {
			t.Fatal(err)
		}
	}
	opts.Providers = reg
	var failedWrites atomic.Int32
	failure := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !step2CheckAuth(w, r, step2GitAuth) {
			return
		}
		var body struct{ Body string }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || !strings.Contains(body.Body, "nerv:op=") {
			http.Error(w, "write did not carry an operation marker", http.StatusBadRequest)
			return
		}
		http.Error(w, "provider lost the write response", http.StatusServiceUnavailable)
	}))
	t.Cleanup(failure.Close)
	failedURL, err := url.Parse(failure.URL)
	if err != nil {
		t.Fatal(err)
	}
	original := opts.HTTPClient.Transport
	opts.HTTPClient.Transport = step2Transport(func(r *http.Request) (*http.Response, error) {
		root := r.URL.Scheme + "://" + r.URL.Host
		if root == f.github.server.URL && r.Method == http.MethodPost &&
			strings.HasSuffix(r.URL.Path, "/43/comments") {
			failedWrites.Add(1)
			clone := r.Clone(r.Context())
			clone.URL.Scheme, clone.URL.Host = failedURL.Scheme, failedURL.Host
			clone.Header.Set("X-Nerv-Test-Transport", "injected")
			return failure.Client().Transport.RoundTrip(clone)
		}
		return original.RoundTrip(r)
	})
	return f, opts, &failedWrites
}

type step4Daemon struct {
	ctx    context.Context
	cancel context.CancelFunc
	base   string
	state  string
	client *http.Client
	exit   chan result
}

func step4Start(t *testing.T, opts cli.Options) *step4Daemon {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	transport := &http.Transport{} // No proxy: all control-plane requests stay on the listener.
	d := &step4Daemon{ctx: ctx, cancel: cancel, state: t.TempDir(), exit: make(chan result, 1), client: &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
	t.Cleanup(transport.CloseIdleConnections)
	t.Cleanup(func() { d.stop(t) })
	out := make(listenOutput, 2)
	exit := d.exit
	go func() {
		var stderr bytes.Buffer
		code := cli.Execute(ctx, []string{"server", "--dev", "--listen", "127.0.0.1:0", "--db-driver=sqlite",
			"--state-dir=" + d.state, "--watch-sync-interval=20ms", "--reminder-interval=20ms"}, out, &stderr, opts)
		exit <- result{code: code, stderr: stderr.String()}
	}()
	select {
	case line := <-out:
		base, ok := strings.CutPrefix(strings.TrimSuffix(line, "\n"), "listening on ")
		u, err := url.Parse(base)
		if !ok || err != nil || u.Scheme != "http" || u.Hostname() != "127.0.0.1" || u.Port() == "" || u.Port() == "0" || u.Path != "" {
			t.Fatalf("invalid CLI readiness line %q", line)
		}
		d.base = base
	case outcome := <-d.exit:
		d.exit = nil
		t.Fatalf("CLI exited before readiness: %+v", outcome)
	case <-ctx.Done():
		t.Fatalf("CLI never announced readiness: %v", ctx.Err())
	}
	who := step4JSON[struct {
		DBDriver string `json:"db_driver"`
		DevMode  bool   `json:"dev_mode"`
	}](t, d.get(t, "/api/v1/whoami", false), http.StatusOK)
	if who.DBDriver != "sqlite" || !who.DevMode || !bytes.HasPrefix(readFile(t, filepath.Join(d.state, "nerv.db")), []byte("SQLite format 3\x00")) {
		t.Fatalf("CLI did not start in dev with a SQLite file: %+v", who)
	}
	return d
}

func (d *step4Daemon) stop(t *testing.T) {
	t.Helper()
	d.cancel()
	if d.exit == nil {
		return
	}
	select {
	case outcome := <-d.exit:
		d.exit = nil
		outcome.requireCode(t, cli.ExitOK)
	case <-time.After(2 * time.Second):
		d.exit = nil
		t.Error("CLI shutdown exceeded 2s with live connections")
	}
}

func step4AgentHeaders(h http.Header) {
	h.Set("X-Nerv-Act-As-Type", "agent")
	h.Set("X-Nerv-Act-As-ID", "bot-1")
}

type step4Response struct {
	status int
	path   string
	header http.Header
	body   []byte
}

func (d *step4Daemon) request(t *testing.T, method, path string, payload any, agent bool) step4Response {
	t.Helper()
	var body io.Reader
	if payload != nil {
		data, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(d.ctx, method, d.base+path, body)
	if err != nil {
		t.Fatal(err)
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if agent {
		step4AgentHeaders(req.Header)
	}
	res, err := d.client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer func() { _ = res.Body.Close() }()
	data, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return step4Response{status: res.StatusCode, path: path, header: res.Header, body: data}
}

func (d *step4Daemon) get(t *testing.T, path string, agent bool) step4Response {
	t.Helper()
	return d.request(t, http.MethodGet, path, nil, agent)
}

func (r step4Response) expect(t *testing.T, status int, mediaType string) {
	t.Helper()
	got, _, err := mime.ParseMediaType(r.header.Get("Content-Type"))
	if err != nil || r.status != status || got != mediaType {
		t.Fatalf("%s returned %d %q, want %d %s; body=%q", r.path, r.status, got, status, mediaType, r.body)
	}
}

func step4JSON[T any](t *testing.T, r step4Response, status int) T {
	t.Helper()
	r.expect(t, status, "application/json")
	var got T
	if err := json.Unmarshal(r.body, &got); err != nil {
		t.Fatalf("decode %s: %v; body=%q", r.path, err, r.body)
	}
	return got
}

func step4AssertSPA(t *testing.T, d *step4Daemon) {
	t.Helper()
	dist, err := webui.DistFS()
	if err != nil {
		t.Fatal(err)
	}
	index, err := fs.ReadFile(dist, "index.html")
	if err != nil {
		t.Fatal(err)
	}
	root := d.get(t, "/", false)
	root.expect(t, http.StatusOK, "text/html")
	if !bytes.Equal(root.body, index) || root.header.Get("Location") != "" {
		t.Fatal("/ did not serve the embedded SPA directly")
	}
	for _, path := range []string{"/topology", "/actions", "/directories"} {
		r := d.get(t, path, false)
		r.expect(t, http.StatusOK, "text/html")
		if !bytes.Equal(r.body, index) || r.header.Get("Location") != "" {
			t.Fatalf("%s did not serve the embedded SPA directly", path)
		}
	}
	step4NotFound(t, d.get(t, "/api/v1/does-not-exist", false))
	t.Run("every built SPA JS and CSS asset is served byte for byte", func(t *testing.T) {
		references := regexp.MustCompile(`(?i)\b(?:src|href)\s*=\s*["']([^"']+)["']`).FindAllStringSubmatch(string(root.body), -1)
		type asset struct {
			path      string
			mediaType string
		}
		var assets []asset
		seenByType := map[string]int{}
		for _, reference := range references {
			path := reference[1]
			if !strings.HasPrefix(path, "/") || strings.HasPrefix(path, "//") {
				continue
			}
			if i := strings.IndexAny(path, "?#"); i >= 0 {
				path = path[:i]
			}
			var mediaType string
			switch strings.ToLower(filepath.Ext(path)) {
			case ".js":
				mediaType = "text/javascript"
			case ".css":
				mediaType = "text/css"
			default:
				continue
			}
			assets = append(assets, asset{path: path, mediaType: mediaType})
			seenByType[mediaType]++
		}
		if seenByType["text/javascript"] == 0 || seenByType["text/css"] == 0 {
			t.Fatalf("served SPA index must reference local JS and CSS assets, got %q", root.body)
		}
		for _, asset := range assets {
			expected, err := fs.ReadFile(dist, strings.TrimPrefix(asset.path, "/"))
			if err != nil || len(expected) == 0 {
				t.Fatalf("built SPA asset %s is missing from the embedded dist: %v", asset.path, err)
			}
			actual := d.get(t, asset.path, false)
			actual.expect(t, http.StatusOK, asset.mediaType)
			if !bytes.Equal(actual.body, expected) {
				t.Fatalf("%s did not serve the embedded %s bytes byte for byte", asset.path, asset.mediaType)
			}
		}
	})
}

func step4NotFound(t *testing.T, r step4Response) {
	t.Helper()
	body := step4JSON[struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}](t, r, http.StatusNotFound)
	if body.Error.Code != "not_found" {
		t.Fatalf("%s non-generic 404: %s", r.path, r.body)
	}
}

func step4CreateDirs(t *testing.T, d *step4Daemon) {
	t.Helper()
	d.request(t, http.MethodPatch, step4Dirs+"/settings?path=%2F", map[string]string{"visibility": "public"}, false).
		expect(t, http.StatusOK, "application/json")
	for _, rec := range []store.DirectoryRecord{
		{Path: "/ops", Visibility: store.VisibilityPublic}, {Path: step4CI, Visibility: store.VisibilityPublic},
		{Path: "/sec", Visibility: store.VisibilityInternal}, {Path: step4Vault, Visibility: store.VisibilityPrivate, VaultFence: true},
	} {
		payload := map[string]any{"path": rec.Path, "visibility": rec.Visibility, "vault_fence": rec.VaultFence}
		got := step4JSON[store.DirectoryRecord](t, d.request(t, http.MethodPost, step4Dirs, payload, false), http.StatusCreated)
		if got.Path != rec.Path || got.Visibility != rec.Visibility || got.VaultFence != rec.VaultFence {
			t.Fatalf("created directory = %+v, want %+v", got, rec)
		}
	}
}

const step4Rule = `
signal "github_issue_comment" "incoming" {
  repo = "acme/nerv"
  base_url = %[1]q
  token_ref = secret.gh.ref
  poll_interval = "25ms"
}
reflex "github_comment_issue" "reply" {
  on = signal.github_issue_comment.incoming
  when = self.event.issue_number == %[2]d && self.event.body == "request-step4"
  issue_number = self.event.issue_number
  body = %[4]q
  repo = "acme/nerv"
  base_url = %[1]q
  token_ref = secret.gh.ref
  %[3]s
}
`

func step4AddRules(t *testing.T, d *step4Daemon, opts cli.Options, base string) {
	t.Helper()
	for _, rule := range []struct {
		id, dir, cooldown, reply string
		issue                    int
	}{
		{step4Cool, "/ops", `cooldown = "5m"`, "step4: received", 42},
		{step4Review, step4CI, "", "step4: received (public)", 43},
		// The vault plan has a different body, so the same event and address yield distinct operation IDs.
		{step4Secret, step4Vault, "", "step4: received (vault)", 43},
	} {
		src := filepath.Join(configDir(t, fmt.Sprintf(step4Rule, base, rule.issue, rule.cooldown, rule.reply)), "unit.nerv.hcl")
		step2Add(t, opts, d.state, src, rule.id, "--dir="+rule.dir).requireCode(t, cli.ExitOK)
		step4Until(t, d.ctx, "topology is loaded for "+rule.id, func() bool {
			got := step4JSON[step4Topology](t, d.get(t, step4TopologyPath(rule.id), false), http.StatusOK)
			return got.Mode == "aggregated" && len(got.Nodes) == 2 && len(got.Edges) > 0
		})
	}
}

func step4MoveCooldownUnit(t *testing.T, d *step4Daemon) {
	t.Helper()
	res := d.request(t, http.MethodPost, "/api/v1/units/move", map[string]string{"unit_id": step4Cool, "target_dir": step4CI}, false)
	move := step4JSON[struct {
		UnitID  string `json:"unit_id"`
		DirPath string `json:"dir_path"`
		Moved   bool   `json:"moved"`
	}](t, res, http.StatusOK)
	if move.UnitID != step4Cool || move.DirPath != step4CI || !move.Moved {
		t.Fatalf("move did not change placement: %+v", move)
	}
	old := filepath.Join(d.state, "watches", "active", "ops", step4Cool+".nerv.hcl")
	moved := filepath.Join(d.state, "watches", "active", "ops", "ci", step4Cool+".nerv.hcl")
	requireAbsent(t, old)
	if !bytes.Contains(readFile(t, moved), []byte(`cooldown = "5m"`)) {
		t.Fatal("the moved source lost its cooldown rule")
	}
	res = d.get(t, step4Dirs+"/detail?path="+url.QueryEscape(step4CI), true)
	detail := step4JSON[struct {
		Units []store.UnitRecord `json:"units"`
	}](t, res, http.StatusOK)
	if len(detail.Units) != 2 || detail.Units[0].UnitID != step4Cool || detail.Units[0].DirPath != step4CI || detail.Units[1].UnitID != step4Review {
		t.Fatalf("public directory does not contain the two moved/active units: %+v", detail.Units)
	}
}

func step4Until(t *testing.T, ctx context.Context, name string, ready func() bool) {
	t.Helper()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for !ready() {
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", name, ctx.Err())
		}
	}
}

type step4Topology struct {
	Mode      string                    `json:"mode"`
	Nodes     []engine.TopologyNode     `json:"nodes"`
	Edges     []engine.TopologyEdge     `json:"edges"`
	Instances []engine.InstanceSnapshot `json:"instances"`
	XRay      *engine.InstanceSnapshot  `json:"xray"`
}

func step4TopologyPath(id string) string { return "/api/v1/units/" + id + "/topology" }

func (d *step4Daemon) listActions(t *testing.T, status, unit string) []engine.ActionSnapshot {
	t.Helper()
	q := url.Values{"status": {status}, "unit_id": {unit}}
	return step4JSON[[]engine.ActionSnapshot](t, d.get(t, step4Actions+"?"+q.Encode(), false), http.StatusOK)
}

func step4TriggerActions(t *testing.T, d *step4Daemon, f *step2Fixture) {
	t.Helper()
	g := f.github
	g.seed(g.comment(1, 42, "maintainer", "request-step4"))
	step4Until(t, d.ctx, "successful initial action entering cooldown", func() bool {
		actions := d.listActions(t, "cooldown", step4Cool)
		return len(actions) == 1 && actions[0].Phase == string(reflexdomain.PhaseSucceeded) &&
			actions[0].CooldownRemainingMS > 0 && actions[0].SuppressedCooldownCount == 0
	})
	// The fake provider assigns its reply ID 100. Later input must be newer
	// than that echo so it really crosses the collector cursor.
	g.seed(g.comment(201, 42, "maintainer", "request-step4"), g.comment(202, 42, "maintainer", "request-step4"),
		g.comment(203, 43, "maintainer", "request-step4"))
	step4Until(t, d.ctx, "cooldown suppression and both lost receipts", func() bool {
		actions := d.listActions(t, "cooldown", step4Cool)
		return len(actions) == 1 && actions[0].SuppressedCooldownCount >= 2 && len(d.listActions(t, "unknown", "")) >= 2
	})
}

func step4AssertCooldown(t *testing.T, d *step4Daemon) {
	t.Helper()
	actions := d.listActions(t, "cooldown", "")
	if len(actions) != 1 {
		t.Fatalf("expected one cooldown action: %+v", actions)
	}
	a := actions[0]
	if a.UnitID != step4Cool || a.ResourceKey != step2Repo+"#42" || a.OperationID == "" || a.EffectiveStatus != "cooldown" ||
		a.Phase != string(reflexdomain.PhaseSucceeded) || a.SuppressedCooldownCount != 2 || a.CooldownRemainingMS <= 0 || a.CooldownRemainingMS > 300_000 {
		t.Fatalf("unexpected SUPPRESSED_COOLDOWN action: %+v", a)
	}
	path := step4TopologyPath(step4Cool)
	agg := step4JSON[step4Topology](t, d.get(t, path, false), http.StatusOK)
	matches := 0
	for _, node := range agg.Nodes {
		if node.Address == a.ReflexAddr && node.Kind == "reflex" && node.ActiveCooldownCount == 1 && node.TotalSuppressedCooldown == 2 {
			matches++
		}
	}
	if agg.Mode != "aggregated" || matches != 1 {
		t.Fatalf("aggregate topology does not report the suppressed reflex: %+v", agg)
	}
	xray := step4JSON[step4Topology](t, d.get(t, path+"?instance="+url.QueryEscape(a.ResourceKey), false), http.StatusOK)
	if xray.Mode != "xray" || xray.XRay == nil || xray.XRay.ResourceKey != a.ResourceKey ||
		xray.XRay.ReflexState.OperationID != a.OperationID || xray.XRay.ReflexState.SuppressedCooldownCount != 2 ||
		xray.XRay.ReflexState.CooldownRemainingMS != a.CooldownRemainingMS {
		t.Fatalf("X-Ray did not identify the same suppressed reflex: %+v", xray.XRay)
	}
}

func step4AssertViewpoint(t *testing.T, d *step4Daemon) {
	t.Helper()
	type overview struct {
		KPIs struct {
			Active int `json:"active_units"`
		} `json:"kpis"`
		InFlight []struct {
			UnitID string `json:"unit_id"`
			Dir    string `json:"dir_path"`
		} `json:"in_flight"`
	}
	owner := step4JSON[overview](t, d.get(t, step4Overview, false), http.StatusOK)
	if owner.KPIs.Active != 3 || len(owner.InFlight) != 3 {
		t.Fatalf("owner overview did not include all three live units: %+v", owner)
	}
	private := false
	for _, item := range owner.InFlight {
		private = private || (item.UnitID == step4Secret && item.Dir == step4Vault)
	}
	if !private {
		t.Fatal("vault fixture never reached the owner overview")
	}
	res := d.get(t, step4Overview, true)
	agent := step4JSON[overview](t, res, http.StatusOK)
	visible := make(map[string]string)
	for _, item := range agent.InFlight {
		visible[item.UnitID] = item.Dir
	}
	if agent.KPIs.Active != 2 || len(agent.InFlight) != 2 || visible[step4Cool] != step4CI || visible[step4Review] != step4CI ||
		bytes.Contains(res.body, []byte(step4Vault)) || bytes.Contains(res.body, []byte(step4Secret)) {
		t.Fatalf("incorrect agent visibility: %s", res.body)
	}
	for _, pair := range [][2]string{
		{step4Dirs + "/detail?path=" + url.QueryEscape(step4Vault), step4Dirs + "/detail?path=%2Fsec%2Fnever-created"},
		{step4TopologyPath(step4Secret), step4TopologyPath("never-created")},
		{step4Overview + "?dir=" + url.QueryEscape(step4Vault), step4Overview + "?dir=%2Fsec%2Fnever-created"},
	} {
		hidden, missing := d.get(t, pair[0], true), d.get(t, pair[1], true)
		step4NotFound(t, hidden)
		step4NotFound(t, missing)
		if !bytes.Equal(hidden.body, missing.body) || hidden.header.Get("Content-Type") != missing.header.Get("Content-Type") {
			t.Fatalf("hidden %s is distinguishable from absent %s: %q vs %q", hidden.path, missing.path, hidden.body, missing.body)
		}
	}
}

const (
	step4ConfirmReason = "verified actual remote state as owner"
	step4ReflexAddr    = "reflex.github_comment_issue.reply"
)

func step4SharedUnknowns(t *testing.T, d *step4Daemon) (engine.ActionSnapshot, engine.ActionSnapshot) {
	t.Helper()
	owner := d.listActions(t, "unknown", "")
	if len(owner) != 2 {
		t.Fatalf("want two UNKNOWN rows for the shared issue: %+v", owner)
	}
	byUnit := make(map[string]engine.ActionSnapshot)
	for _, a := range owner {
		if a.ReflexAddr != step4ReflexAddr || a.ResourceKey != step2Repo+"#43" || a.OperationID == "" ||
			a.Phase != string(reflexdomain.PhaseUnknown) || a.EffectiveStatus != "unknown" || len(a.TriageGuidance.Checklist) == 0 {
			t.Fatalf("lost receipt did not reach UNKNOWN for the shared address and resource: %+v", a)
		}
		byUnit[a.UnitID] = a
	}
	review, secret := byUnit[step4Review], byUnit[step4Secret]
	if review.UnitID != step4Review || secret.UnitID != step4Secret || review.OperationID == secret.OperationID {
		t.Fatalf("want distinct review and vault operations: %+v", owner)
	}
	agent := step4JSON[[]engine.ActionSnapshot](t, d.get(t, step4Actions+"?status=unknown", true), http.StatusOK)
	if len(agent) != 1 || agent[0].UnitID != step4Review || agent[0].OperationID != review.OperationID {
		t.Fatalf("agent should see only the original public operation: %+v", agent)
	}
	return review, secret
}

func step4RequireUnknown(t *testing.T, d *step4Daemon, want engine.ActionSnapshot) {
	t.Helper()
	got := d.listActions(t, "unknown", want.UnitID)
	if len(got) != 1 || got[0].OperationID != want.OperationID || got[0].Phase != want.Phase ||
		got[0].ReflexAddr != want.ReflexAddr || got[0].ResourceKey != want.ResourceKey {
		t.Fatalf("original UNKNOWN operation changed: want=%+v got=%+v", want, got)
	}
}

func step4Confirm(t *testing.T, d *step4Daemon, review, secret engine.ActionSnapshot) {
	t.Helper()
	payload := map[string]string{"unit_id": review.UnitID, "reflex_addr": review.ReflexAddr, "resource_key": review.ResourceKey,
		"operation_id": review.OperationID, "confirm_operation_id": review.OperationID + "-wrong",
		"decision": "confirm_succeeded", "reason": "mismatched confirmation must not be audited"}
	endpoint := step4Actions + "/triage"
	d.request(t, http.MethodPost, endpoint, payload, false).expect(t, http.StatusBadRequest, "application/json")
	step4RequireUnknown(t, d, review)
	step4AssertAudit(t, d.state, nil)
	payload["confirm_operation_id"] = review.OperationID
	payload["reason"] = "read-only agent must not be audited"
	d.request(t, http.MethodPost, endpoint, payload, true).expect(t, http.StatusForbidden, "application/json")
	step4RequireUnknown(t, d, review)
	step4AssertAudit(t, d.state, nil)
	payload["reason"] = step4ConfirmReason
	confirmed := step4JSON[engine.ActionSnapshot](t, d.request(t, http.MethodPost, endpoint, payload, false), http.StatusOK)
	durable := d.listActions(t, "succeeded", step4Review)
	if confirmed.OperationID != review.OperationID || confirmed.Phase != string(reflexdomain.PhaseSucceeded) ||
		len(durable) != 1 || durable[0].OperationID != review.OperationID || durable[0].EffectiveStatus != "succeeded" ||
		len(d.listActions(t, "unknown", step4Review)) != 0 {
		t.Fatalf("triage did not converge: response=%+v durable=%+v", confirmed, durable)
	}
	step4RequireUnknown(t, d, secret)
}

// Read the frozen audit namespace through an independent connection; after shutdown,
// also verify the accepted record is bound to the same persisted reflex operation.
func step4AssertAudit(t *testing.T, state string, accepted *engine.ActionSnapshot) {
	t.Helper()
	ctx := t.Context()
	st, err := cli.DefaultStoreRegistry().Open(ctx, "sqlite", filepath.Join(state, "nerv.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if closeErr := st.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	}()
	ids, err := st.ListActors(ctx, "reflex_triage")
	if err != nil {
		t.Fatal(err)
	}
	if accepted == nil {
		if len(ids) != 0 {
			t.Fatalf("rejected triage wrote persisted audit actors: %v", ids)
		}
		return
	}
	if len(ids) != 1 {
		t.Fatalf("want exactly one accepted audit actor after archive and reload, got %v", ids)
	}
	auditState, err := st.StateManager("reflex_triage", ids[0])
	if err != nil {
		t.Fatal(err)
	}
	var audit engine.TriageAuditRecord
	if err := auditState.Get(ctx, "nerv:reflex:triage", &audit); err != nil {
		t.Fatal(err)
	}
	if audit.OperationID != accepted.OperationID || audit.Decision != "confirm_succeeded" || audit.Reason != step4ConfirmReason ||
		audit.OperatorType != "user" || audit.OperatorID != "local-dev-owner" || audit.DecidedAt.IsZero() {
		t.Fatalf("reloaded audit does not contain exactly the accepted owner decision: %+v", audit)
	}
	reflexState, err := st.StateManager("reflex", ids[0])
	if err != nil {
		t.Fatal(err)
	}
	var persisted reflexgen.PersistedReflexDomain
	if err := reflexState.Get(ctx, reflexgen.KeyReflexDomainState, &persisted); err != nil {
		t.Fatal(err)
	}
	if persisted.State.OperationID != accepted.OperationID || persisted.State.Phase != reflexdomain.PhaseSucceeded ||
		persisted.State.Causal.ResourceKey != accepted.ResourceKey {
		t.Fatalf("reloaded reflex did not preserve the confirmed operation: %+v", persisted.State)
	}
}

func step4Archive(t *testing.T, d *step4Daemon, opts cli.Options) {
	t.Helper()
	step4Revoke(t, d, step4Secret, step4Vault)
	step4Revoke(t, d, step4Review, step4CI)
	entries := step2List(t, opts, d.state)
	for _, id := range []string{step4Review, step4Secret} {
		archived := step2WatchPath(d.state, "archived", id)
		step2RequireEntry(t, step2FindWatch(t, entries, id), id, store.UnitStatusArchived, archived)
		if !bytes.Contains(readFile(t, archived), []byte(`body = "step4: received (`)) {
			t.Fatalf("archived HCL did not preserve %s", id)
		}
	}
}

func step4Revoke(t *testing.T, d *step4Daemon, id, dir string) {
	t.Helper()
	path := "/api/v1/units/" + id + "/revoke"
	payload := map[string]string{"confirm_unit_id": id + "-wrong", "reason": "archival verified"}
	d.request(t, http.MethodPost, path, payload, false).expect(t, http.StatusBadRequest, "application/json")
	payload["confirm_unit_id"] = id
	got := step4JSON[struct {
		UnitID string           `json:"unit_id"`
		Status store.UnitStatus `json:"status"`
		Reason string           `json:"reason"`
	}](t, d.request(t, http.MethodPost, path, payload, false), http.StatusOK)
	if got.UnitID != id || got.Status != store.UnitStatusArchived || got.Reason != payload["reason"] {
		t.Fatalf("wrong revoke result: %+v", got)
	}
	requireAbsent(t, filepath.Join(d.state, "watches", "active", strings.TrimPrefix(dir, "/"), id+".nerv.hcl"))
}

type step4Frame struct {
	event server.PulseEvent
	wire  []byte
	err   error
}

type step4Stream <-chan step4Frame

func (d *step4Daemon) connect(t *testing.T, asAgent bool) step4Stream {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	headers := make(http.Header)
	endpoint := "ws" + strings.TrimPrefix(d.base, "http") + "/api/v1/ws"
	if asAgent {
		step4AgentHeaders(headers)
		// The browser WebSocket API uses the Slice 042 viewpoint query.
		endpoint += "?" + (url.Values{"act_as_type": {"agent"}, "act_as_id": {"bot-1"}}).Encode()
	}
	ws, _, err := websocket.Dial(d.ctx, endpoint, &websocket.DialOptions{
		HTTPClient: d.client, HTTPHeader: headers,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ws.CloseNow() })
	frames := make(chan step4Frame, 4)
	go func() {
		defer close(frames)
		for {
			kind, data, readErr := ws.Read(ctx)
			f := step4Frame{wire: data, err: readErr}
			if readErr == nil && kind != websocket.MessageText {
				f.err = fmt.Errorf("expected text pulse, got %v", kind)
			} else if readErr == nil {
				f.err = json.Unmarshal(data, &f.event)
			}
			select {
			case frames <- f:
			case <-ctx.Done():
				return
			}
			if f.err != nil {
				return
			}
		}
	}()
	if err := ws.Ping(d.ctx); err != nil {
		t.Fatalf("WS handshake not live: %v", err)
	}
	return frames
}

func (s step4Stream) expect(t *testing.T, ctx context.Context, id, dir string) server.PulseEvent {
	t.Helper()
	select {
	case frame, ok := <-s:
		p := frame.event
		if !ok || frame.err != nil || p.Seq == 0 || p.Kind != "unit_retired" || p.UnitID != id || p.DirPath != dir ||
			p.Timestamp.IsZero() || p.Summary == "" || (dir != step4Vault && bytes.Contains(frame.wire, []byte(step4Vault))) {
			t.Fatalf("want retirement pulse for %s in %s; wire=%q err=%v", id, dir, frame.wire, frame.err)
		}
		return p
	case <-ctx.Done():
		t.Fatalf("no retirement pulse for %s: %v", id, ctx.Err())
		return server.PulseEvent{}
	}
}

func (s step4Stream) expectShutdown(t *testing.T) {
	t.Helper()
	select {
	case frame, ok := <-s:
		if !ok || websocket.CloseStatus(frame.err) != websocket.StatusGoingAway {
			t.Fatalf("want going-away close with no extra pulses; wire=%q err=%v", frame.wire, frame.err)
		}
	case <-time.After(time.Second):
		t.Error("live WS survived CLI shutdown")
	}
}
