package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/BV-BRC/BV-BRC-Go-SDK/v2/api"
)

// --- a cursor-paging API good enough to dump from -------------------------

// cursorServer serves a fixed number of synthetic cursor pages, and can be
// told to fail from a given page onwards so a test can simulate the process
// dying mid-dump.
type cursorServer struct {
	pages    int // number of pages to serve
	rows     int // rows per page
	failFrom int // first page (0-based) to answer with a 500; -1 to never fail

	requests int
}

var cursorRE = regexp.MustCompile(`cursor\(([^)]*)\)`)

// pageOf maps the cursor mark a request carried back to a page index. Marks
// are "*" for the first page and "mN" for page N.
func pageOf(t *testing.T, body string) int {
	t.Helper()
	m := cursorRE.FindStringSubmatch(body)
	if m == nil {
		t.Fatalf("request carried no cursor() clause: %s", body)
	}
	mark, err := url.QueryUnescape(m[1])
	if err != nil {
		t.Fatalf("cursor mark %q is not percent-decodable: %v", m[1], err)
	}
	if mark == "*" {
		return 0
	}
	var n int
	if _, err := fmt.Sscanf(mark, "m%d", &n); err != nil {
		t.Fatalf("unrecognised cursor mark %q", mark)
	}
	return n
}

func (s *cursorServer) start(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		page := pageOf(t, string(body))
		s.requests++

		if s.failFrom >= 0 && page >= s.failFrom {
			w.WriteHeader(http.StatusInternalServerError)
			io.WriteString(w, "synthetic failure")
			return
		}

		records := make([]map[string]any, 0, s.rows)
		for i := 0; i < s.rows; i++ {
			id := page*s.rows + i
			records = append(records, map[string]any{
				"genome_id":   fmt.Sprintf("%d.%d", 1000+id, id),
				"genome_name": fmt.Sprintf("Synthetic organism %d", id),
			})
		}

		total := s.pages * s.rows
		start := page * s.rows
		// Solr signals the end by handing back the mark it was given.
		next := fmt.Sprintf("m%d", page+1)
		if page+1 >= s.pages {
			next = "m" + fmt.Sprint(page)
			if page == 0 {
				next = "*"
			}
		}
		w.Header().Set("X-Cursor-Mark", next)
		w.Header().Set("Content-Range", fmt.Sprintf("items %d-%d/%d", start, start+s.rows, total))
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(records)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// runDump performs one attempt at dumping the server's rows into outPath,
// exactly as a wired p3-all-* command does. It returns the error the attempt
// produced, if any.
func runDump(t *testing.T, srv *httptest.Server, outPath string, opts ResumeOptions) error {
	t.Helper()

	client := api.NewClient(
		api.WithBaseURL(srv.URL),
		api.WithMaxRetries(0), // fail fast; the backoff is not under test
	)

	fields := []string{"genome_id", "genome_name"}
	q := api.NewQuery()
	q.Select(fields...)
	q.Eq("genus", "Synthetica")

	dump, err := OpenDump(outPath, opts, DumpSignature(client.BaseURL, "genome", q, fields))
	if err != nil {
		return err
	}
	defer dump.Close()

	dump.ApplyTo(q)
	if dump.Complete() {
		return nil
	}
	if !dump.Resumed() {
		if err := dump.Writer().WriteHeaders(fields); err != nil {
			return err
		}
	}

	var pageErr error
	err = client.QueryCallback(context.Background(), "genome", q,
		func(records []map[string]any, info *api.ChunkInfo) bool {
			for _, rec := range records {
				if err := dump.Writer().WriteRow(FormatRecord(rec, fields, "::")...); err != nil {
					pageErr = err
					return false
				}
			}
			if err := dump.CommitPage(info, len(records)); err != nil {
				pageErr = err
				return false
			}
			return true
		})
	if err != nil {
		return err
	}
	if pageErr != nil {
		return pageErr
	}
	return dump.Finish()
}

func read(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return string(b)
}

// --- the property the whole feature rests on ------------------------------

// TestResumeProducesIdenticalOutput is the Go counterpart of the check run by
// hand against production for the shell prototype: a dump interrupted and
// resumed must be byte-for-byte the same as one that ran straight through.
// Anything less means rows were lost or duplicated at the seam.
func TestResumeProducesIdenticalOutput(t *testing.T) {
	dir := t.TempDir()

	// One server throughout: the endpoint is part of the dump signature, so
	// resuming against a different port would (correctly) be refused.
	srv := &cursorServer{pages: 6, rows: 25, failFrom: -1}
	ts := srv.start(t)

	// Reference: one uninterrupted run.
	refPath := filepath.Join(dir, "reference.tsv")
	if err := runDump(t, ts, refPath, ResumeOptions{}); err != nil {
		t.Fatalf("reference run: %v", err)
	}
	want := read(t, refPath)
	if lines := strings.Count(want, "\n"); lines != 151 { // 150 rows + header
		t.Fatalf("reference has %d lines, want 151", lines)
	}

	// Interrupted: the same dump, dying at page 3.
	outPath := filepath.Join(dir, "resumed.tsv")
	opts := ResumeOptions{Resume: true}
	srv.failFrom = 3
	if err := runDump(t, ts, outPath, opts); err == nil {
		t.Fatal("expected the interrupted run to fail, it did not")
	}

	partial := read(t, outPath)
	if partial == want {
		t.Fatal("the interrupted run wrote everything; the test is not testing resume")
	}

	// Resume once the server is healthy again.
	srv.failFrom = -1
	if err := runDump(t, ts, outPath, opts); err != nil {
		t.Fatalf("resumed run: %v", err)
	}

	if got := read(t, outPath); got != want {
		t.Errorf("resumed output differs from the uninterrupted run\n got %d bytes\nwant %d bytes",
			len(got), len(want))
	}

	// And a third run is a no-op rather than a re-download.
	before := read(t, outPath)
	if err := runDump(t, ts, outPath, opts); err != nil {
		t.Fatalf("re-run of a completed dump: %v", err)
	}
	if after := read(t, outPath); after != before {
		t.Errorf("re-running a completed dump changed the output (%d -> %d bytes)",
			len(before), len(after))
	}
}

// TestResumeRollsBackUncommittedRows covers the ordering invariant from the
// other side: rows that reached the file but whose page was never committed
// must be discarded, because the saved cursor has not advanced past them and
// the resumed query will deliver them again.
func TestResumeRollsBackUncommittedRows(t *testing.T) {
	dir := t.TempDir()

	srv := &cursorServer{pages: 4, rows: 10, failFrom: -1}
	ts := srv.start(t)

	refPath := filepath.Join(dir, "reference.tsv")
	if err := runDump(t, ts, refPath, ResumeOptions{}); err != nil {
		t.Fatalf("reference run: %v", err)
	}
	want := read(t, refPath)

	outPath := filepath.Join(dir, "out.tsv")
	opts := ResumeOptions{Resume: true}
	srv.failFrom = 2
	if err := runDump(t, ts, outPath, opts); err == nil {
		t.Fatal("expected the interrupted run to fail")
	}

	// Simulate a page that was written and flushed but never checkpointed --
	// the crash window CommitPage's ordering is designed around.
	f, err := os.OpenFile(outPath, os.O_WRONLY|os.O_APPEND, 0o666)
	if err != nil {
		t.Fatalf("opening output: %v", err)
	}
	if _, err := io.WriteString(f, "9999.9\tUncommitted junk\n"); err != nil {
		t.Fatalf("appending: %v", err)
	}
	f.Close()

	srv.failFrom = -1
	if err := runDump(t, ts, outPath, opts); err != nil {
		t.Fatalf("resumed run: %v", err)
	}

	got := read(t, outPath)
	if strings.Contains(got, "Uncommitted junk") {
		t.Error("uncommitted bytes survived the resume; the rollback did not happen")
	}
	if got != want {
		t.Errorf("resumed output differs from the uninterrupted run after rollback")
	}
}

// TestCommitPageOrdering pins the invariant directly: a checkpoint must never
// name a position whose rows are not yet on disk, or a crash loses them
// silently and permanently.
func TestCommitPageOrdering(t *testing.T) {
	dir := t.TempDir()
	outPath := filepath.Join(dir, "out.tsv")
	statePath := outPath + ".state"

	dump, err := OpenDump(outPath, ResumeOptions{Resume: true}, "sig")
	if err != nil {
		t.Fatalf("OpenDump: %v", err)
	}

	if err := dump.Writer().WriteRow("a", "b"); err != nil {
		t.Fatalf("WriteRow: %v", err)
	}

	// Before the commit, the buffered row is invisible and there is no
	// checkpoint at all.
	if _, err := os.Stat(statePath); !os.IsNotExist(err) {
		t.Error("a checkpoint exists before the first CommitPage")
	}

	if err := dump.CommitPage(&api.ChunkInfo{CursorMark: "m1", Count: 100}, 1); err != nil {
		t.Fatalf("CommitPage: %v", err)
	}
	dump.Close()

	ckpt, err := LoadCheckpoint(statePath)
	if err != nil || ckpt == nil {
		t.Fatalf("LoadCheckpoint: %v (ckpt=%v)", err, ckpt)
	}

	fi, err := os.Stat(outPath)
	if err != nil {
		t.Fatalf("stat output: %v", err)
	}
	if ckpt.Bytes != fi.Size() {
		t.Errorf("checkpoint records %d bytes, file holds %d: the commit ran before the flush",
			ckpt.Bytes, fi.Size())
	}
	if ckpt.Rows != 1 || ckpt.Pages != 1 || ckpt.Cursor != "m1" {
		t.Errorf("checkpoint = %+v, want rows=1 pages=1 cursor=m1", ckpt)
	}
}

// TestCommitPageMarksTheLastPageDone covers the narrow window between the
// final page's commit and Finish: Solr ends a walk by returning the mark it
// was given, and recording that as a position would make a resume in that
// window re-deliver the last page.
func TestCommitPageMarksTheLastPageDone(t *testing.T) {
	for _, tc := range []struct {
		name string
		mark string
	}{
		{"unchanged mark", "m1"},
		{"absent mark", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			outPath := filepath.Join(dir, "out.tsv")

			dump, err := OpenDump(outPath, ResumeOptions{Resume: true}, "sig")
			if err != nil {
				t.Fatalf("OpenDump: %v", err)
			}
			defer dump.Close()

			// Page 1 advances the cursor to m1 ...
			if err := dump.CommitPage(&api.ChunkInfo{CursorMark: "m1"}, 10); err != nil {
				t.Fatalf("CommitPage: %v", err)
			}
			// ... and page 2 comes back with no new position.
			if err := dump.CommitPage(&api.ChunkInfo{CursorMark: tc.mark}, 10); err != nil {
				t.Fatalf("CommitPage: %v", err)
			}

			ckpt, err := LoadCheckpoint(outPath + ".state")
			if err != nil {
				t.Fatalf("LoadCheckpoint: %v", err)
			}
			if ckpt.Cursor != DoneMark {
				t.Errorf("cursor = %q, want %q", ckpt.Cursor, DoneMark)
			}
		})
	}
}

// --- guards ---------------------------------------------------------------

func TestResumeRequiresAnOutputFile(t *testing.T) {
	for _, out := range []string{"", "-"} {
		if _, err := OpenDump(out, ResumeOptions{Resume: true}, "sig"); err == nil {
			t.Errorf("OpenDump(%q, --resume) succeeded; a pipe cannot be rolled back", out)
		} else if !strings.Contains(err.Error(), "-o FILE") {
			t.Errorf("error for %q does not say what to do: %v", out, err)
		}
	}
}

func TestStateWithoutResumeIsRejected(t *testing.T) {
	dir := t.TempDir()
	_, err := OpenDump(filepath.Join(dir, "out.tsv"),
		ResumeOptions{State: filepath.Join(dir, "s.state")}, "sig")
	if err == nil {
		t.Fatal("--state without --resume was accepted")
	}
}

func TestSignatureMismatchIsRefused(t *testing.T) {
	dir := t.TempDir()
	outPath := filepath.Join(dir, "out.tsv")

	dump, err := OpenDump(outPath, ResumeOptions{Resume: true}, "signature-one")
	if err != nil {
		t.Fatalf("OpenDump: %v", err)
	}
	_ = dump.Writer().WriteRow("a")
	if err := dump.CommitPage(&api.ChunkInfo{CursorMark: "m1"}, 1); err != nil {
		t.Fatalf("CommitPage: %v", err)
	}
	dump.Close()

	_, err = OpenDump(outPath, ResumeOptions{Resume: true}, "signature-two")
	if err == nil {
		t.Fatal("resuming with a different query signature was allowed")
	}
	if !strings.Contains(err.Error(), "different query") {
		t.Errorf("unhelpful error: %v", err)
	}
}

// A shorter-than-checkpointed output means committed rows have gone missing.
// Appending would leave a hole where they were, so the only safe move is to
// refuse -- the opposite of the too-long case, which is rolled back.
func TestShortOutputIsRefused(t *testing.T) {
	dir := t.TempDir()
	outPath := filepath.Join(dir, "out.tsv")

	dump, err := OpenDump(outPath, ResumeOptions{Resume: true}, "sig")
	if err != nil {
		t.Fatalf("OpenDump: %v", err)
	}
	_ = dump.Writer().WriteRow("some", "row")
	if err := dump.CommitPage(&api.ChunkInfo{CursorMark: "m1"}, 1); err != nil {
		t.Fatalf("CommitPage: %v", err)
	}
	dump.Close()

	if err := os.Truncate(outPath, 2); err != nil {
		t.Fatalf("truncating: %v", err)
	}
	if _, err := OpenDump(outPath, ResumeOptions{Resume: true}, "sig"); err == nil {
		t.Fatal("resuming onto a truncated output was allowed")
	}
}

func TestCompletedCheckpointShortCircuits(t *testing.T) {
	dir := t.TempDir()
	outPath := filepath.Join(dir, "out.tsv")

	dump, err := OpenDump(outPath, ResumeOptions{Resume: true}, "sig")
	if err != nil {
		t.Fatalf("OpenDump: %v", err)
	}
	_ = dump.Writer().WriteRow("a")
	if err := dump.CommitPage(&api.ChunkInfo{CursorMark: "m1"}, 1); err != nil {
		t.Fatalf("CommitPage: %v", err)
	}
	if err := dump.Finish(); err != nil {
		t.Fatalf("Finish: %v", err)
	}
	dump.Close()

	again, err := OpenDump(outPath, ResumeOptions{Resume: true}, "sig")
	if err != nil {
		t.Fatalf("reopening a completed dump: %v", err)
	}
	defer again.Close()
	if !again.Complete() {
		t.Error("a completed dump did not report Complete()")
	}
}

// No checkpoint means nothing was committed, so --resume starts clean. The
// output is truncated, which is what -o does anyway.
func TestResumeWithoutCheckpointStartsClean(t *testing.T) {
	dir := t.TempDir()
	outPath := filepath.Join(dir, "out.tsv")
	if err := os.WriteFile(outPath, []byte("stale content from an earlier run\n"), 0o666); err != nil {
		t.Fatalf("seeding output: %v", err)
	}

	dump, err := OpenDump(outPath, ResumeOptions{Resume: true}, "sig")
	if err != nil {
		t.Fatalf("OpenDump: %v", err)
	}
	defer dump.Close()

	if dump.Resumed() {
		t.Error("Resumed() is true with no checkpoint on disk")
	}
	if got := read(t, outPath); got != "" {
		t.Errorf("stale output survived: %q", got)
	}
}

// --limit means N rows in total, not N rows per attempt.
func TestApplyToChargesRowsAgainstLimit(t *testing.T) {
	dir := t.TempDir()
	outPath := filepath.Join(dir, "out.tsv")

	dump, err := OpenDump(outPath, ResumeOptions{Resume: true}, "sig")
	if err != nil {
		t.Fatalf("OpenDump: %v", err)
	}
	_ = dump.Writer().WriteRow("a")
	if err := dump.CommitPage(&api.ChunkInfo{CursorMark: "m1"}, 400); err != nil {
		t.Fatalf("CommitPage: %v", err)
	}
	dump.Close()

	resumed, err := OpenDump(outPath, ResumeOptions{Resume: true}, "sig")
	if err != nil {
		t.Fatalf("reopening: %v", err)
	}
	defer resumed.Close()

	q := api.NewQuery()
	q.Eq("genus", "Synthetica")
	q.Limit(1000)
	resumed.ApplyTo(q)

	if q.LimitValue != 600 {
		t.Errorf("limit = %d, want 600 (1000 asked for, 400 already written)", q.LimitValue)
	}
	if q.CursorMark != "m1" {
		t.Errorf("cursor mark = %q, want m1", q.CursorMark)
	}

	// A limit already satisfied leaves nothing to do.
	q2 := api.NewQuery()
	q2.Eq("genus", "Synthetica")
	q2.Limit(400)
	resumed.ApplyTo(q2)
	if !resumed.Complete() {
		t.Error("a satisfied --limit did not report Complete()")
	}
}

// DumpSignature must change when anything that changes the rows changes, and
// must not change when only the cursor position does -- it is computed before
// the resume mark is applied, and a mark-sensitive signature would make every
// page mismatch the last.
func TestDumpSignature(t *testing.T) {
	base := func() *api.Query {
		q := api.NewQuery()
		q.Select("genome_id")
		q.Eq("genus", "Brucella")
		return q
	}
	fields := []string{"genome_id"}

	sig := DumpSignature("https://example.org/api", "genome", base(), fields)

	same := DumpSignature("https://example.org/api", "genome", base(), fields)
	if sig != same {
		t.Error("the same query produced two signatures")
	}

	differing := map[string]string{
		"different endpoint": DumpSignature("https://other.org/api", "genome", base(), fields),
		"different core":     DumpSignature("https://example.org/api", "genome_feature", base(), fields),
		"different columns":  DumpSignature("https://example.org/api", "genome", base(), []string{"genome_id", "genome_name"}),
	}
	q := base()
	q.Eq("genus", "Salmonella")
	differing["different filter"] = DumpSignature("https://example.org/api", "genome", q, fields)

	for what, other := range differing {
		if other == sig {
			t.Errorf("%s produced the same signature", what)
		}
	}
}

func TestCheckpointRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.state")

	if ckpt, err := LoadCheckpoint(path); err != nil || ckpt != nil {
		t.Fatalf("missing checkpoint: got (%v, %v), want (nil, nil)", ckpt, err)
	}

	want := &Checkpoint{
		Version:   CheckpointVersion,
		Signature: "abc",
		Bytes:     123,
		Rows:      456,
		Pages:     7,
		Cursor:    "AoE/ElBBVFJJQy4x",
	}
	if err := want.Save(path); err != nil {
		t.Fatalf("Save: %v", err)
	}

	got, err := LoadCheckpoint(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if *got != *want {
		t.Errorf("round trip: got %+v, want %+v", got, want)
	}

	// Save leaves no temp files behind.
	entries, _ := os.ReadDir(filepath.Dir(path))
	if len(entries) != 1 {
		names := make([]string, len(entries))
		for i, e := range entries {
			names[i] = e.Name()
		}
		t.Errorf("Save left %v in the directory, want just the state file", names)
	}
}

func TestCheckpointVersionIsChecked(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.state")
	if err := os.WriteFile(path, []byte(`{"version":99,"cursor":"m1"}`), 0o666); err != nil {
		t.Fatalf("writing: %v", err)
	}
	if _, err := LoadCheckpoint(path); err == nil {
		t.Fatal("a checkpoint from a future version was accepted")
	}
}

// Without --resume the dump must behave exactly as the OpenOutput +
// NewTabWriter pair it replaced: truncate, write, no state file.
func TestNonResumableDumpIsUnchangedBehaviour(t *testing.T) {
	dir := t.TempDir()
	outPath := filepath.Join(dir, "out.tsv")
	if err := os.WriteFile(outPath, []byte("old\n"), 0o666); err != nil {
		t.Fatalf("seeding: %v", err)
	}

	dump, err := OpenDump(outPath, ResumeOptions{}, "sig")
	if err != nil {
		t.Fatalf("OpenDump: %v", err)
	}
	if err := dump.Writer().WriteRow("new", "row"); err != nil {
		t.Fatalf("WriteRow: %v", err)
	}
	// CommitPage is a no-op here, not an error.
	if err := dump.CommitPage(&api.ChunkInfo{CursorMark: "m1"}, 1); err != nil {
		t.Fatalf("CommitPage without --resume: %v", err)
	}
	if err := dump.Finish(); err != nil {
		t.Fatalf("Finish: %v", err)
	}
	dump.Close()

	if got := read(t, outPath); got != "new\trow\n" {
		t.Errorf("output = %q, want %q", got, "new\trow\n")
	}
	if _, err := os.Stat(outPath + ".state"); !os.IsNotExist(err) {
		t.Error("a state file was written without --resume")
	}
}
