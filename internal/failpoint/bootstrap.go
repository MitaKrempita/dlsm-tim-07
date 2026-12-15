// Owner: Fića.
//
// bootstrap.go parses DLSM_TEST_BOOTSTRAP_FAILPOINTS_B64 (spec §26.3, File
// 01 §21.2): standard Base64 with padding of a UTF-8 JSON array of rules,
// each the PUT body plus a required token. cmd/dlsm parses it before
// recovery and before any file is touched; an error stops startup with a
// test configuration error (not lifecycle FAILED). The value is test
// configuration, never stored on the volume.

package failpoint

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"unicode/utf8"
)

// BootstrapEnv is the environment variable holding bootstrap rules.
const BootstrapEnv = "DLSM_TEST_BOOTSTRAP_FAILPOINTS_B64"

// TokenRule is one bootstrap rule with its token.
type TokenRule struct {
	Token string
	Rule  Rule
}

// ParseBootstrap parses the value of DLSM_TEST_BOOTSTRAP_FAILPOINTS_B64.
// An unset or empty value means no rules, also without TEST_MODE
// (DESIGN.md). A non-empty value outside TEST_MODE, invalid Base64
// (including line breaks), invalid UTF-8 or JSON, a value that is not an
// array, a rule that fails ParseRule, a missing or invalid token and a
// duplicate token are all errors. "[]" is a valid empty set.
func ParseBootstrap(value string, testMode bool) ([]TokenRule, error) {
	return parseBootstrap(value, testMode, maxPrefixBytes)
}

// ParseClusterBootstrap also permits strict prefixes of WAL v2 frames.
func ParseClusterBootstrap(value string, testMode bool) ([]TokenRule, error) {
	return parseBootstrap(value, testMode, maxReplicaPrefixBytes)
}

func parseBootstrap(value string, testMode bool, prefixLimit int) ([]TokenRule, error) {
	if value == "" {
		return nil, nil
	}
	if !testMode {
		return nil, invalid(BootstrapEnv, "is set but TEST_MODE is not true")
	}
	if strings.ContainsAny(value, "\r\n") {
		return nil, invalid(BootstrapEnv, "contains a line break")
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(value)
	if err != nil {
		return nil, invalid(BootstrapEnv, "invalid standard Base64: %v", err)
	}
	if !utf8.Valid(raw) {
		return nil, invalid(BootstrapEnv, "decoded value is not UTF-8")
	}
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil || items == nil {
		return nil, invalid(BootstrapEnv, "decoded value is not a JSON array of rules")
	}
	rules := make([]TokenRule, 0, len(items))
	seen := make(map[string]bool, len(items))
	for i, item := range items {
		// Exact, case-sensitive keys as in ParseRule: "Token" is not token.
		m, err := DecodeObject(item, "rule")
		if err != nil {
			return nil, invalid(BootstrapEnv, "rule %d: %v", i, err)
		}
		var token *string
		if v, ok := m["token"]; ok {
			if err := json.Unmarshal(v, &token); err != nil {
				return nil, invalid(BootstrapEnv, "rule %d: token must be a string", i)
			}
		}
		if token == nil {
			return nil, invalid(BootstrapEnv, "rule %d: token is required", i)
		}
		if err := ValidateToken(*token); err != nil {
			return nil, invalid(BootstrapEnv, "rule %d: %v", i, err)
		}
		if seen[*token] {
			return nil, invalid(BootstrapEnv, "rule %d: duplicate token %q", i, *token)
		}
		seen[*token] = true
		r, err := parseRule(item, prefixLimit)
		if err != nil {
			return nil, invalid(BootstrapEnv, "rule %d (token %s): %v", i, *token, err)
		}
		rules = append(rules, TokenRule{Token: *token, Rule: r})
	}
	return rules, nil
}

// Install arms bootstrap rules in order. They behave exactly like rules
// armed through the API and are visible through the same token status.
func (r *Registry) Install(rules []TokenRule) error {
	for _, tr := range rules {
		if _, err := r.Put(tr.Token, tr.Rule); err != nil {
			return err
		}
	}
	return nil
}
