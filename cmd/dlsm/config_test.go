// Owner: Fića.

package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "cluster.json")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadPortsReadsTheRepositoryConfig(t *testing.T) {
	p, err := loadPorts(filepath.Join("..", "..", "config", "cluster.json"))
	if err != nil {
		t.Fatal(err)
	}
	if p.Public != 8080 || p.Admin != 8082 {
		t.Fatalf("ports = %+v, want public 8080 and admin 8082 (PI §17.1)", p)
	}
}

func TestLoadPortsIgnoresEverythingElse(t *testing.T) {
	path := writeConfig(t, `{"standalone":{"nodeId":"x","dataDir":"/y","publicPort":18080,"adminPort":18082,"extra":true},"cluster":{}}`)
	p, err := loadPorts(path)
	if err != nil {
		t.Fatal(err)
	}
	if p.Public != 18080 || p.Admin != 18082 {
		t.Fatalf("ports = %+v", p)
	}
}

func TestLoadPortsRefusesInvalidConfigs(t *testing.T) {
	cases := []struct {
		name, content, want string
	}{
		{"not JSON", `{`, "not a JSON object"},
		{"array", `[]`, "not a JSON object"},
		{"null", `null`, "not a JSON object"},
		{"trailing data", `{"standalone":{"publicPort":1,"adminPort":2}} {}`, "not a JSON object"},
		{"no standalone", `{"cluster":{}}`, "standalone is missing"},
		{"standalone null", `{"standalone":null}`, "standalone is not an object"},
		{"standalone array", `{"standalone":[]}`, "standalone is not an object"},
		{"no public port", `{"standalone":{"adminPort":8082}}`, "standalone.publicPort is missing"},
		{"no admin port", `{"standalone":{"publicPort":8080}}`, "standalone.adminPort is missing"},
		{"wrong case", `{"standalone":{"PublicPort":8080,"adminPort":8082}}`, "standalone.publicPort is missing"},
		{"string port", `{"standalone":{"publicPort":"8080","adminPort":8082}}`, "standalone.publicPort is not an integer"},
		{"fraction", `{"standalone":{"publicPort":8080.5,"adminPort":8082}}`, "standalone.publicPort is not an integer"},
		{"null port", `{"standalone":{"publicPort":8080,"adminPort":null}}`, "standalone.adminPort is not an integer"},
		{"zero", `{"standalone":{"publicPort":0,"adminPort":8082}}`, "outside 1..65535"},
		{"too large", `{"standalone":{"publicPort":8080,"adminPort":65536}}`, "outside 1..65535"},
		{"negative", `{"standalone":{"publicPort":-1,"adminPort":8082}}`, "outside 1..65535"},
		{"same port", `{"standalone":{"publicPort":8080,"adminPort":8080}}`, "are both 8080"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := loadPorts(writeConfig(t, tc.content))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want it to contain %q", err, tc.want)
			}
		})
	}
}

func TestLoadPortsRefusesMissingAndOversizedFiles(t *testing.T) {
	dir := t.TempDir()
	_, err := loadPorts(filepath.Join(dir, "absent.json"))
	if err == nil || !strings.Contains(err.Error(), "config absent.json: open: ") {
		t.Fatalf("err = %v, want the base name and the cause", err)
	}
	// The log carries no absolute path (CLAUDE.md §10-A15).
	if strings.Contains(err.Error(), dir) {
		t.Fatalf("err = %v contains the directory", err)
	}
	big := `{"standalone":{"publicPort":8080,"adminPort":8082},"pad":"` + strings.Repeat("x", maxConfigBytes) + `"}`
	_, err = loadPorts(writeConfig(t, big))
	if err == nil || !strings.Contains(err.Error(), "larger than") {
		t.Fatalf("err = %v, want a size error", err)
	}
}
