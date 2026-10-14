//go:build !unix

// Owner: Fića.

package harness

// lockHeld has no flock outside Unix; only the harness registry applies.
// The suite runs in a Linux container (CLAUDE.md §10-A19).
func lockHeld(string) (bool, error) { return false, nil }
