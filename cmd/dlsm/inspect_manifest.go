package main

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"dlsm/internal/manifest"
)

var errTableValidatorUnavailable = errors.New("SSTable validator is not linked; complete reference validation is unavailable")

// Wired once with Dimi's complete streaming validator when the SSTable format is available.
var manifestTableValidator manifest.TableValidator

func init() {
	registerInspector(inspectManifest, inspectManifestFile)
}

func inspectManifestFile(req InspectRequest) int {
	m, err := manifest.Load(req.DataDir)
	if err == nil {
		err = manifest.ValidateReferences(req.DataDir, m, inspectManifestTable)
	}
	if err != nil {
		code, exitCode := "STORAGE_IO", exitFail
		var invalid *manifest.ValidationError
		if errors.As(err, &invalid) {
			code = invalid.Category()
		}
		if errors.Is(err, errTableValidatorUnavailable) {
			code = "VALIDATOR_UNAVAILABLE"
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

func inspectManifestTable(path string) (manifest.Table, error) {
	if manifestTableValidator == nil {
		return manifest.Table{}, errTableValidatorUnavailable
	}
	return manifestTableValidator(path)
}
