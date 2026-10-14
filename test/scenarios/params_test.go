package scenarios

import (
	"strings"
	"testing"
)

var testSpecs = []ParamSpec{
	{Name: "cycles", Kind: IntParam, Default: "50", Min: 1, Max: 100},
	{Name: "hook-order", Kind: StringParam, Default: "forward", Choices: []string{"forward", "reverse"}},
	{Name: "label", Kind: StringParam, Default: "x"},
}

func TestResolveDefaults(t *testing.T) {
	p, err := ResolveParams(testSpecs, nil)
	if err != nil {
		t.Fatal(err)
	}
	if p.Int("cycles") != 50 || p.String("hook-order") != "forward" || p.String("label") != "x" {
		t.Fatalf("values %v", p.Values())
	}
	if !p.Has("cycles") || p.Has("other") {
		t.Fatal("Has")
	}
}

func TestResolveOverrides(t *testing.T) {
	p, err := ResolveParams(testSpecs, map[string]string{"cycles": "7", "hook-order": "reverse", "label": "any"})
	if err != nil {
		t.Fatal(err)
	}
	if p.Int("cycles") != 7 || p.String("hook-order") != "reverse" || p.String("label") != "any" {
		t.Fatalf("values %v", p.Values())
	}
	v := p.Values()
	v["cycles"] = "1"
	if p.Int("cycles") != 7 {
		t.Fatal("Values shares its map")
	}
}

func TestResolveRejects(t *testing.T) {
	for name, overrides := range map[string]map[string]string{
		"unknown":      {"nope": "1"},
		"not integer":  {"cycles": "5x"},
		"below min":    {"cycles": "0"},
		"above max":    {"cycles": "101"},
		"exponent":     {"cycles": "1e2"},
		"not a choice": {"hook-order": "sideways"},
		"empty string": {"label": ""},
	} {
		if _, err := ResolveParams(testSpecs, overrides); err == nil {
			t.Errorf("%s: %v accepted", name, overrides)
		}
	}
}

func TestResolveReportsEveryError(t *testing.T) {
	_, err := ResolveParams(testSpecs, map[string]string{"nope": "1", "cycles": "0"})
	if err == nil || !strings.Contains(err.Error(), `unknown parameter "nope"`) || !strings.Contains(err.Error(), "outside 1..100") {
		t.Fatalf("got %v", err)
	}
}

func TestEmptyParams(t *testing.T) {
	p, err := ResolveParams(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if v := p.Values(); v == nil || len(v) != 0 {
		t.Fatalf("values %#v", v)
	}
	if _, err := ResolveParams(nil, map[string]string{"cycles": "1"}); err == nil {
		t.Fatal("override of an undeclared parameter accepted")
	}
}

func TestAccessorPanicsOnUndeclared(t *testing.T) {
	p, _ := ResolveParams(testSpecs, nil)
	for name, f := range map[string]func(){
		"int undeclared":    func() { p.Int("nope") },
		"int of string":     func() { p.Int("label") },
		"string of int":     func() { _ = p.String("cycles") },
		"string undeclared": func() { _ = p.String("nope") },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s: no panic", name)
				}
			}()
			f()
		}()
	}
}

func TestParamNames(t *testing.T) {
	for name, want := range map[string]bool{
		"cycles": true, "prefix-bytes": true, "a1": true,
		"": false, "Cycles": false, "1a": false, "a_b": false, "a.b": false, "a-": false,
	} {
		if got := validParamName(name); got != want {
			t.Errorf("%q: %v, want %v", name, got, want)
		}
	}
}
