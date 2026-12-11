package cli_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// cli.AddDataFlags gives a command --count, but nothing makes the command
// honour it. A command that accepts the flag and ignores it does not fail or
// warn -- it prints the ordinary records, so the caller believes they asked
// for a count and reads the first field of the first record as one. That is
// how 26 of these shipped: the flag was declared centrally and implemented
// per command, and only the whole-core dumps were ever wired up.
//
// Exceptions are listed rather than inferred, so a command that opts out has
// to come here and say why.
func TestEveryDataCommandHandlesCount(t *testing.T) {
	const cmdRoot = "../../cmd"

	// Commands that take the data flags but deliberately do not act on
	// --count. Empty today: every command that offers the flag honours it.
	exempt := map[string]string{}

	entries, err := os.ReadDir(cmdRoot)
	if err != nil {
		t.Fatalf("reading %s: %v", cmdRoot, err)
	}

	var checked int
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		cmd := e.Name()
		src, err := os.ReadFile(filepath.Join(cmdRoot, cmd, "main.go"))
		if err != nil {
			continue // not every cmd dir is a single main.go
		}
		text := string(src)

		// Only commands that expose the flag are in scope.
		if !strings.Contains(text, "AddDataFlags") {
			continue
		}
		checked++

		// Reading the field is the seam: every implementation branches on it,
		// whether it calls client.Count, tallies a batch result or counts the
		// rows it would have emitted.
		honours := strings.Contains(text, "dataOpts.Count") ||
			strings.Contains(text, "opts.Count")

		if why, ok := exempt[cmd]; ok {
			if honours {
				t.Errorf("%s: listed as exempt (%s) but does read the Count field -- remove it from the list", cmd, why)
			}
			continue
		}
		if !honours {
			t.Errorf("%s: offers --count via AddDataFlags but never reads it, so the flag is silently ignored "+
				"and the command prints records where the caller asked for a count", cmd)
		}
	}

	if checked == 0 {
		t.Fatalf("scanned %s but found no command using AddDataFlags; the check is not looking at anything", cmdRoot)
	}
	t.Logf("checked %d commands offering --count", checked)
}
