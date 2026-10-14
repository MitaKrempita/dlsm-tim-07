// Owner: Fića.
//
// params.go holds the scenario parameters the staff may change (spec §30;
// CLAUDE.md §10-K11). A scenario declares each one with a default, so the
// §32 commands work without --param, and the runner records the value of
// every declared parameter in the report, overridden or not. An override
// of a parameter that no selected scenario declares is an error before
// anything runs, never a silently ignored value.

package scenarios

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
)

// ParamKind is the type of a parameter value.
type ParamKind int

const (
	// IntParam is a decimal int64 within [Min, Max].
	IntParam ParamKind = iota + 1
	// StringParam is a non-empty string, one of Choices when Choices is
	// not empty.
	StringParam
)

// ParamSpec declares one parameter of a scenario.
type ParamSpec struct {
	// Name is lower-case kebab-case, e.g. "cycles".
	Name string
	Kind ParamKind
	// Default is the value used without --param; it must be valid.
	Default string
	// Min and Max bound an IntParam (inclusive).
	Min, Max int64
	// Choices restricts a StringParam; empty means any non-empty value.
	Choices []string
	// Help names the spec §30 variation the parameter stands for.
	Help string
}

// validParamName reports whether s is lower-case kebab-case starting with
// a letter.
func validParamName(s string) bool {
	if s == "" || s[0] < 'a' || s[0] > 'z' || s[len(s)-1] == '-' {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
			return false
		}
	}
	return true
}

// Check validates value against the spec.
func (p ParamSpec) Check(value string) error {
	switch p.Kind {
	case IntParam:
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return fmt.Errorf("parameter %s: %q is not a decimal integer", p.Name, value)
		}
		if n < p.Min || n > p.Max {
			return fmt.Errorf("parameter %s: %d is outside %d..%d", p.Name, n, p.Min, p.Max)
		}
	case StringParam:
		if value == "" {
			return fmt.Errorf("parameter %s: empty value", p.Name)
		}
		if len(p.Choices) > 0 && !slices.Contains(p.Choices, value) {
			return fmt.Errorf("parameter %s: %q is not one of %v", p.Name, value, p.Choices)
		}
	default:
		return fmt.Errorf("parameter %s: unknown kind %d", p.Name, p.Kind)
	}
	return nil
}

// validateSpecs checks a scenario's declarations: valid unique names, a
// sane range and a valid default.
func validateSpecs(specs []ParamSpec) error {
	seen := map[string]bool{}
	var errs []error
	for _, p := range specs {
		if !validParamName(p.Name) {
			errs = append(errs, fmt.Errorf("parameter name %q is not kebab-case", p.Name))
			continue
		}
		if seen[p.Name] {
			errs = append(errs, fmt.Errorf("parameter %s declared twice", p.Name))
		}
		seen[p.Name] = true
		if p.Kind == IntParam && p.Min > p.Max {
			errs = append(errs, fmt.Errorf("parameter %s: Min %d > Max %d", p.Name, p.Min, p.Max))
		}
		if err := p.Check(p.Default); err != nil {
			errs = append(errs, fmt.Errorf("default: %w", err))
		}
	}
	return errors.Join(errs...)
}

// Params are the resolved values of one scenario's parameters.
type Params struct {
	specs  map[string]ParamSpec
	values map[string]string
}

// ResolveParams applies overrides (name → value) to the defaults of specs.
// Every override must name a declared parameter and pass its check.
func ResolveParams(specs []ParamSpec, overrides map[string]string) (Params, error) {
	if err := validateSpecs(specs); err != nil {
		return Params{}, err
	}
	p := Params{specs: map[string]ParamSpec{}, values: map[string]string{}}
	for _, s := range specs {
		p.specs[s.Name] = s
		p.values[s.Name] = s.Default
	}
	var errs []error
	for _, name := range slices.Sorted(maps.Keys(overrides)) {
		s, ok := p.specs[name]
		if !ok {
			errs = append(errs, fmt.Errorf("unknown parameter %q", name))
			continue
		}
		if err := s.Check(overrides[name]); err != nil {
			errs = append(errs, err)
			continue
		}
		p.values[name] = overrides[name]
	}
	if err := errors.Join(errs...); err != nil {
		return Params{}, err
	}
	return p, nil
}

// Has reports whether name is declared.
func (p Params) Has(name string) bool {
	_, ok := p.specs[name]
	return ok
}

// Int returns an IntParam. It panics on an undeclared name or another
// kind: that is a bug in the scenario, not an input error.
func (p Params) Int(name string) int64 {
	s, ok := p.specs[name]
	if !ok || s.Kind != IntParam {
		panic(fmt.Sprintf("scenarios: no int parameter %q", name))
	}
	n, err := strconv.ParseInt(p.values[name], 10, 64)
	if err != nil {
		panic(err) // checked in ResolveParams
	}
	return n
}

// String returns a StringParam; it panics like Int.
func (p Params) String(name string) string {
	s, ok := p.specs[name]
	if !ok || s.Kind != StringParam {
		panic(fmt.Sprintf("scenarios: no string parameter %q", name))
	}
	return p.values[name]
}

// Values returns every declared parameter with its value, for the report.
// It is never nil, so it encodes as {} rather than null.
func (p Params) Values() map[string]string {
	out := make(map[string]string, len(p.values))
	maps.Copy(out, p.values)
	return out
}
