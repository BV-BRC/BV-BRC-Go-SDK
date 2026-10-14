package cliroot_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// notYetResumable are the commands that stream pages through
// api.QueryCallback but do not yet checkpoint. They all take their keys from
// stdin, which is Phase 2 of PLAN-go-cli-resumable-downloads.md: resuming one
// means replaying the input to a batch and key offset, and refusing to resume
// at all when the input is a pipe.
//
// Deleting a name from this list is how a command opts in. Adding one is
// almost always wrong -- a new whole-core dump should use the cli.Dump seam.
var notYetResumable = map[string]string{
	"p3-find-features":                  "shape B: keyword search over keys read from stdin",
	"p3-find-genomes":                   "shape B: keyword search over keys read from stdin",
	"p3-genus-species":                  "bounded lookup, not a bulk dump",
	"p3-get-drug-genomes":               "shape B: keys from stdin",
	"p3-get-family-features":            "shape B: keys from stdin",
	"p3-get-feature-protein-regions":    "shape B: keys from stdin",
	"p3-get-feature-protein-structures": "shape B: keys from stdin",
	"p3-get-feature-subsystems":         "shape B: keys from stdin",
	"p3-get-genome-contigs":             "shape B: keys from stdin",
	"p3-get-genome-drugs":               "shape B: keys from stdin",
	"p3-get-genome-expression":          "shape B: keys from stdin",
	"p3-get-genome-features":            "shape B: keys from stdin",
	"p3-get-genome-protein-regions":     "shape B: keys from stdin",
	"p3-get-genome-protein-structures":  "shape B: keys from stdin",
	"p3-get-genome-refseq-features":     "shape B: keys from stdin",
	"p3-get-genome-sp-genes":            "shape B: keys from stdin",
	"p3-get-genome-subsystems":          "shape B: keys from stdin",
	"p3-get-subsystem-features":         "shape B: keys from stdin",
}

// TestEveryDataCommandSupportsResume is the counterpart of
// TestEveryCommandDeclaresAProduct and TestEveryCommandUsesTheSharedRoot: a
// bulk-dump command that forgets the resume seam still builds and still works,
// it just quietly throws away hours of work when the connection drops. Only a
// test catches that -- and the p3-*-only packaging glob is the precedent for
// what happens without one.
//
// The rule: if a command streams pages through api.QueryCallback, it must open
// its output with cli.OpenDump and checkpoint each page, unless it is on the
// list above.
func TestEveryDataCommandSupportsResume(t *testing.T) {
	const cmdRoot = "../../cmd"

	entries, err := os.ReadDir(cmdRoot)
	if err != nil {
		t.Fatalf("reading %s: %v", cmdRoot, err)
	}

	seen := map[string]bool{}
	var streaming int

	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		name := e.Name()
		src, err := os.ReadFile(filepath.Join(cmdRoot, name, "main.go"))
		if err != nil {
			continue // not every cmd dir is laid out this way
		}
		text := string(src)

		if !strings.Contains(text, "QueryCallback(") {
			continue // not a streaming dump
		}
		streaming++

		if why, excused := notYetResumable[name]; excused {
			seen[name] = true
			// An excused command that has grown the seam should come off the
			// list, or the list stops meaning anything.
			if strings.Contains(text, "cli.OpenDump(") {
				t.Errorf("%s uses cli.OpenDump but is still listed as not resumable (%q); remove it from notYetResumable", name, why)
			}
			continue
		}

		for _, want := range []struct{ needle, why string }{
			{"cli.AddResumeFlags(", "so the command advertises --resume and --state"},
			{"cli.OpenDump(", "so the output can be rolled back to a checkpoint"},
			{"dump.ApplyTo(", "so a resumed run starts at the saved cursor mark"},
			{"dump.CommitPage(", "so each page is checkpointed once its rows are durable"},
			{"dump.Finish(", "so a completed dump is not silently re-downloaded"},
		} {
			if !strings.Contains(text, want.needle) {
				t.Errorf("%s: missing %s -- %s. Add the seam, or list the command in notYetResumable with a reason.",
					name, want.needle, want.why)
			}
		}
	}

	for name := range notYetResumable {
		if !seen[name] {
			t.Errorf("notYetResumable lists %q, which no longer streams pages through QueryCallback; delete the entry", name)
		}
	}

	// Guard the guard: if the scan stops finding commands, it silently passes.
	if streaming < 20 {
		t.Fatalf("only found %d streaming commands; the layout changed and this guard is not looking at anything", streaming)
	}
}
