package main

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"dlsm/internal/manifest"
)

// manifestTableValidator, when set, replaces the SSTable validator for
// every reference (tests). nil means the real one: Dimi's streaming
// validator with each file checked against its manifest entry
// (manifestTableValidatorFor, inspect_sstable.go).
var manifestTableValidator manifest.TableValidator

func init() {
	registerInspector(inspectManifest, inspectManifestFile)
}

func inspectManifestFile(req InspectRequest) int {
	m, err := manifest.Load(req.DataDir)
	if err == nil {
		validate := manifestTableValidator
		if validate == nil {
			validate = manifestTableValidatorFor(m)
		}
		err = manifest.ValidateReferences(req.DataDir, m, validate)
	}
	if err != nil {
		code, exitCode := "STORAGE_IO", exitFail
		var categorized interface{ Category() string }
		if errors.As(err, &categorized) {
			code = categorized.Category()
		}
		_ = json.NewEncoder(req.Stderr).Encode(struct {
			Status  string `json:"status"`
			Code    string `json:"code"`
			Message string `json:"message"`
		}{"ERROR", code, err.Error()})
		return exitCode
	}
	slices.SortFunc(m.SSTables, func(a, b manifest.Table) int {
		return cmp.Compare(a.TableID, b.TableID)
	})
	if err := json.NewEncoder(req.Stdout).Encode(m); err != nil {
		fmt.Fprintln(req.Stderr, err)
		return exitFail
	}
	return exitOK
}
