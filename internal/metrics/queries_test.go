package metrics_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	dto "github.com/prometheus/client_model/go"

	"github.com/mananbatraa/raft-kv-store/internal/metrics"
	"github.com/mananbatraa/raft-kv-store/kv"
	"github.com/mananbatraa/raft-kv-store/raft"
	"github.com/mananbatraa/raft-kv-store/transport/httpraft"
)

// Labels Prometheus adds to every series from the scrape config
// (deploy/prometheus/prometheus.yml), on top of the node's own labels.
var targetLabels = []string{"__name__", "cluster", "instance", "job", "spare"}

// exported returns every series name a node exposes, mapped to the label
// names it carries. Histogram families are expanded to their _bucket, _sum
// and _count series.
func exported(t *testing.T) map[string][]string {
	t.Helper()
	m := metrics.New()
	m.SetSource(fakeStats{kv.Stats{Raft: raft.Status{Role: "leader"}}})
	// Touch every vector so its family shows up in Gather.
	m.ObserveRequest("GET /v1/kv/{key...}", 200, 0)
	s := m.Storage(raft.NewMemoryStorage())
	if err := s.Append([]raft.Entry{{Index: 1, Term: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := s.SetHardState(raft.HardState{Term: 1}); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveSnapshot(nil, raft.HardState{Term: 1}, []raft.Entry{{Index: 1, Term: 1}}); err != nil {
		t.Fatal(err)
	}
	_, _ = m.Transport(httpraft.NewTransport(nil)).AppendEntries(context.Background(), "nobody", &raft.AppendEntriesArgs{})

	families, err := m.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string][]string{}
	for _, f := range families {
		var labels []string
		for _, metric := range f.GetMetric() {
			for _, l := range metric.GetLabel() {
				if !slices.Contains(labels, l.GetName()) {
					labels = append(labels, l.GetName())
				}
			}
		}
		name := f.GetName()
		if f.GetType() == dto.MetricType_HISTOGRAM {
			out[name+"_bucket"] = append(slices.Clone(labels), "le")
			out[name+"_sum"] = labels
			out[name+"_count"] = labels
			continue
		}
		out[name] = labels
	}
	return out
}

var (
	// A raftkv_ series name, optionally followed by a label matcher block.
	seriesRe  = regexp.MustCompile(`\b(raftkv_[a-z0-9_]+)(\{[^}]*\})?`)
	matcherRe = regexp.MustCompile(`([a-zA-Z_][a-zA-Z0-9_]*)\s*(=~|!~|!=|=)`)
	groupRe   = regexp.MustCompile(`\b(?:by|on|without|ignoring|group_left|group_right)\s*\(([^)]*)\)`)
)

// reporter is the part of *testing.T checkQuery needs, so the checker
// itself can be tested with a recorder.
type reporter interface {
	Helper()
	Errorf(format string, args ...any)
}

type recorder struct{ errors []string }

func (r *recorder) Helper() {}
func (r *recorder) Errorf(format string, args ...any) {
	r.errors = append(r.errors, fmt.Sprintf(format, args...))
}

// checkQuery fails the test if expr refers to a raftkv_ series the node does
// not export, filters it on a label it does not carry, or aggregates by a
// label no raftkv_ series has.
func checkQuery(t reporter, where, expr string, series map[string][]string) {
	t.Helper()
	all := slices.Clone(targetLabels)
	for _, labels := range series {
		all = append(all, labels...)
	}
	found := false
	for _, m := range seriesRe.FindAllStringSubmatch(expr, -1) {
		found = true
		labels, ok := series[m[1]]
		if !ok {
			t.Errorf("%s: unknown series %s in %q", where, m[1], expr)
			continue
		}
		for _, lm := range matcherRe.FindAllStringSubmatch(m[2], -1) {
			if !slices.Contains(labels, lm[1]) && !slices.Contains(targetLabels, lm[1]) {
				t.Errorf("%s: %s has no label %q (has %v) in %q", where, m[1], lm[1], labels, expr)
			}
		}
	}
	if !found {
		t.Errorf("%s: query uses no raftkv_ series: %q", where, expr)
	}
	for _, g := range groupRe.FindAllStringSubmatch(expr, -1) {
		for _, l := range strings.Split(g[1], ",") {
			if l = strings.TrimSpace(l); l != "" && !slices.Contains(all, l) {
				t.Errorf("%s: grouping by unknown label %q in %q", where, l, expr)
			}
		}
	}
}

type dashboard struct {
	UID        string `json:"uid"`
	Title      string `json:"title"`
	Panels     []panel
	Templating struct {
		List []struct {
			Name       string `json:"name"`
			Definition string `json:"definition"`
		} `json:"list"`
	} `json:"templating"`
	Annotations struct {
		List []struct {
			Name string `json:"name"`
			Expr string `json:"expr"`
		} `json:"list"`
	} `json:"annotations"`
}

type panel struct {
	ID         int    `json:"id"`
	Type       string `json:"type"`
	Title      string `json:"title"`
	Datasource *struct {
		UID string `json:"uid"`
	} `json:"datasource"`
	Targets []struct {
		Expr string `json:"expr"`
	} `json:"targets"`
}

// TestGrafanaDashboardQueries checks every panel, variable and annotation in
// the provisioned dashboards against the series a node really exports, so a
// renamed metric breaks the build instead of leaving an empty panel.
func TestGrafanaDashboardQueries(t *testing.T) {
	series := exported(t)
	paths, err := filepath.Glob("../../deploy/grafana/dashboards/*.json")
	if err != nil || len(paths) == 0 {
		t.Fatalf("no dashboards found: %v", err)
	}
	ds, err := os.ReadFile("../../deploy/grafana/provisioning/datasources/prometheus.yml")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range paths {
		raw, err := os.ReadFile(path) // #nosec G304 -- test fixture path
		if err != nil {
			t.Fatal(err)
		}
		var d dashboard
		if err := json.Unmarshal(raw, &d); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		if d.UID == "" || d.Title == "" {
			t.Errorf("%s: dashboard needs a uid and title", path)
		}
		ids := map[int]bool{}
		queries := 0
		for _, p := range d.Panels {
			if ids[p.ID] {
				t.Errorf("%s: duplicate panel id %d", path, p.ID)
			}
			ids[p.ID] = true
			if p.Type == "row" {
				continue
			}
			if p.Datasource == nil || !strings.Contains(string(ds), "uid: "+p.Datasource.UID+"\n") {
				t.Errorf("%s: panel %q does not use the provisioned datasource", path, p.Title)
			}
			if len(p.Targets) == 0 {
				t.Errorf("%s: panel %q has no queries", path, p.Title)
			}
			for _, tg := range p.Targets {
				checkQuery(t, path+": "+p.Title, tg.Expr, series)
				queries++
			}
		}
		for _, v := range d.Templating.List {
			checkQuery(t, path+": variable "+v.Name, v.Definition, series)
		}
		for _, a := range d.Annotations.List {
			checkQuery(t, path+": annotation "+a.Name, a.Expr, series)
		}
		t.Logf("%s: %d panels, %d queries checked", filepath.Base(path), len(d.Panels), queries)
	}
}

// TestAlertRuleQueries does the same for the Prometheus alert rules.
func TestAlertRuleQueries(t *testing.T) {
	series := exported(t)
	raw, err := os.ReadFile("../../deploy/prometheus/rules.yml")
	if err != nil {
		t.Fatal(err)
	}
	// The rules file is simple enough to read without a YAML parser: each
	// expr is either inline or a "|" block indented under it.
	lines := strings.Split(string(raw), "\n")
	rules := 0
	for i := 0; i < len(lines); i++ {
		trimmed := strings.TrimSpace(lines[i])
		expr, ok := strings.CutPrefix(trimmed, "expr:")
		if !ok {
			continue
		}
		expr = strings.TrimSpace(expr)
		if expr == "|" {
			indent := len(lines[i]) - len(strings.TrimLeft(lines[i], " "))
			var block []string
			for i+1 < len(lines) {
				next := lines[i+1]
				if strings.TrimSpace(next) != "" && len(next)-len(strings.TrimLeft(next, " ")) <= indent {
					break
				}
				block = append(block, strings.TrimSpace(next))
				i++
			}
			expr = strings.Join(block, " ")
		}
		checkQuery(t, "rules.yml", expr, series)
		rules++
	}
	if rules < 5 {
		t.Fatalf("parsed only %d rule expressions", rules)
	}
	t.Logf("%d alert expressions checked", rules)
}

// TestQueryCheckerCatchesMistakes makes sure the checker is not vacuous.
func TestQueryCheckerCatchesMistakes(t *testing.T) {
	series := exported(t)
	for _, bad := range []string{
		`raftkv_raft_commit_idx`,
		`rate(raftkv_http_requests_total{status="500"}[5m])`,
		`sum by (node) (raftkv_raft_term)`,
		`up`,
	} {
		var r recorder
		checkQuery(&r, "test", bad, series)
		if len(r.errors) == 0 {
			t.Errorf("checker accepted %q", bad)
		}
	}
}
