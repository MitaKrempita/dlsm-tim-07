// Owner: Dimi.
//
// api003.go is CP1-API-003 (spec §29.1): the semantics of a bounded,
// ordered SCAN over the sources of one node, without any failpoint.

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"dlsm/test/harness"
)

var api003Params = []ParamSpec{
	{Name: "value-bytes", Kind: IntParam, Default: "16", Min: 8, Max: 262144, Help: "veličina binarnih vrednosti (§30)"},
	{Name: "memtable-max-bytes", Kind: IntParam, Default: "1048576", Min: 1024, Max: 1 << 30, Help: "prag MemTable (§30)"},
	{Name: "small-limit", Kind: IntParam, Default: "2", Min: 1, Max: 1000, Help: "manji limit podslučaja (b) (§30)"},
	{Name: "large-limit", Kind: IntParam, Default: "100", Min: 3, Max: 1000, Help: "limit podslučajeva (a), (c), (d) (§30)"},
	{Name: "flush-before-scan", Kind: StringParam, Default: "no", Choices: []string{"no", "yes"}, Help: "yes: ručni flush pre skeniranja, pa se spajaju tabela i prazna MemTable (§30)"},
}

// 1 Clean node: a=A, alpha=A1, beta=B, delta=D1, epsilon=empty, omega=O,
// zulu=Z; delta overwritten with D2; beta deleted (optionally flushed);
// 2 SCAN [alpha,omega) limit large, the same with limit small, [a,alpha)
// and [omega,zulu); 3 no failpoint; 4 every mutation 200; 5 live model
// a, alpha, delta=D2, epsilon="", omega, zulu; 6 memory only, or one
// table after the optional flush; 7 half-open bounds, byte order, newest
// version wins, tombstones filtered before limit, empty value kept. Not
// proven: positioning in a large table (SST-004), concurrency (API-005).
func runAPI003(ctx context.Context, env *Env) error {
	env.Phase("setup")
	s, err := env.Case.Subcase("scan")
	if err != nil {
		return err
	}
	node, err := env.Case.NewNode(s, "standalone", "")
	if err != nil {
		return err
	}
	client := env.Case.NewClient(s, node)
	opts := harness.StartOptions{TestMode: true, MemtableMaxBytes: env.Params.Int("memtable-max-bytes")}
	readyCtx, cancel := context.WithTimeout(ctx, 20*time.Second) // standalone ready budget, PI §26.1
	defer cancel()
	if err := harness.Restart(readyCtx, node, opts); err != nil {
		return err
	}
	if err := harness.WaitReady(readyCtx, client, node); err != nil {
		return err
	}
	gen := harness.NewGen(env.Seed)
	value := func(label string) []byte {
		b := gen.Value(int(env.Params.Int("value-bytes")))
		copy(b, label)
		b[len(b)-1] = 0xff
		return b
	}
	model := kvState{}
	apply := func(m mutation) error {
		var res *harness.Result
		if m.Kind == "PUT" {
			res = client.Put(ctx, m.Key, m.Value)
		} else {
			res = client.Delete(ctx, m.Key)
		}
		if err := res.Expect(http.StatusOK, ""); err != nil {
			return err
		}
		env.RecordOperation(int64(res.Index))
		model.apply(m)
		return nil
	}
	env.Phase("mutations")
	for _, m := range []mutation{
		{"PUT", "a", value("A")}, {"PUT", "alpha", value("A1")}, {"PUT", "beta", value("B")}, {"PUT", "delta", value("D1")},
		{"PUT", "epsilon", []byte{}}, {"PUT", "omega", value("O")}, {"PUT", "zulu", value("Z")},
		{"PUT", "delta", value("D2")}, {"DELETE", "beta", nil},
	} {
		if err := apply(m); err != nil {
			return err
		}
	}
	if err := env.RecordModel(map[string]any{"digest": model.digest(), "keys": len(model)}); err != nil {
		return err
	}
	if env.Params.String("flush-before-scan") == "yes" {
		env.Phase("flush")
		_, raw, _ := client.Flush(ctx, 10000)
		out, err := decodeFlush(raw)
		if err != nil {
			return err
		}
		if out.Result != "PUBLISHED" {
			return errors.New("flush pre skeniranja nije objavio tabelu")
		}
	}
	env.Phase("scans")
	large, small := int(env.Params.Int("large-limit")), int(env.Params.Int("small-limit"))
	full := []string{"alpha", "delta", "epsilon"}
	for _, c := range []struct {
		name, start, end string
		limit            int
		expected         []string
	}{
		{"a", "alpha", "omega", large, full[:min(large, 3)]},
		{"b", "alpha", "omega", small, full[:min(small, 3)]},
		{"c", "a", "alpha", large, []string{"a"}},
		{"d", "omega", "zulu", large, []string{"omega"}},
	} {
		res := client.Scan(ctx, c.start, c.end, c.limit)
		if err := res.Expect(http.StatusOK, ""); err != nil {
			return fmt.Errorf("(%s): %w", c.name, err)
		}
		if err := checkScanItems(res, c.expected, model); err != nil {
			return fmt.Errorf("(%s) SCAN [%s,%s) limit %d: %w", c.name, c.start, c.end, c.limit, err)
		}
		if c.name == "a" {
			for _, it := range res.Items {
				if it.Key == "epsilon" && (it.Value == nil || len(it.Value) != 0) {
					return errors.New("(a): prazna vrednost epsilon nije sačuvana kao \"\"")
				}
			}
		}
		env.OraclePassed("API-003 (" + c.name + ")")
	}
	return nil
}
