package cli

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/BV-BRC/BV-BRC-Go-SDK/v2/api"
	"github.com/spf13/cobra"
)

// CheckpointVersion is the on-disk format version of the sidecar state file.
// Load refuses anything else rather than guessing at the layout.
const CheckpointVersion = 1

// DoneMark is the sentinel stored in Checkpoint.Cursor once a dump has run to
// completion. It cannot collide with a real Solr cursorMark, which is always
// base64 and never this string. Without it a finished dump would be
// indistinguishable from one interrupted on its last page, and re-running with
// --resume would silently re-download everything.
const DoneMark = "done"

// startMark is the cursorMark Solr understands as "from the beginning". It is
// also what a fresh checkpoint records, so Checkpoint.Cursor always names the
// mark that was *sent* for the page about to be committed -- see CommitPage,
// which relies on that to recognise the final page.
const startMark = "*"

// Checkpoint is the durable record of how far a resumable dump has got. It
// lives in a sidecar JSON file next to the output and is rewritten, atomically,
// once per page by Dump.CommitPage -- the only thing in this package allowed to
// write one.
type Checkpoint struct {
	Version int `json:"version"`

	// Signature identifies the query this checkpoint belongs to. A resume
	// against a different query would interleave two result sets in one file,
	// so a mismatch is refused rather than reconciled.
	Signature string `json:"signature"`

	// Bytes is the size of the output file as of the last committed page. It
	// is the rollback point: anything past it was written but never committed.
	Bytes int64 `json:"bytes"`

	// Rows and Pages are progress counters, and Rows also adjusts --limit
	// across a resume.
	Rows  int64 `json:"rows"`
	Pages int   `json:"pages"`

	// Cursor is the mark to start the next page from, or DoneMark when the
	// dump is complete.
	Cursor string `json:"cursor"`
}

// LoadCheckpoint reads a checkpoint file. A missing file is not an error: it
// means "nothing committed yet", and the caller starts from the beginning.
func LoadCheckpoint(path string) (*Checkpoint, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading checkpoint %s: %w", path, err)
	}

	var c Checkpoint
	if err := json.Unmarshal(data, &c); err != nil {
		return nil, fmt.Errorf("parsing checkpoint %s: %w", path, err)
	}
	if c.Version != CheckpointVersion {
		return nil, fmt.Errorf("checkpoint %s has version %d, this build understands version %d",
			path, c.Version, CheckpointVersion)
	}
	return &c, nil
}

// Save writes the checkpoint atomically: a temp file in the same directory,
// fsynced, then renamed over the target. A torn checkpoint would be worse than
// no checkpoint at all -- it would name a cursor position whose rows may never
// have reached the output.
func (c *Checkpoint) Save(path string) error {
	data, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return fmt.Errorf("encoding checkpoint: %w", err)
	}
	data = append(data, '\n')

	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, filepath.Base(path)+".tmp*")
	if err != nil {
		return fmt.Errorf("creating temp checkpoint in %s: %w", dir, err)
	}
	tmpName := tmp.Name()

	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		return fmt.Errorf("writing checkpoint: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		return fmt.Errorf("syncing checkpoint: %w", err)
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return fmt.Errorf("closing checkpoint: %w", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		os.Remove(tmpName)
		return fmt.Errorf("installing checkpoint %s: %w", path, err)
	}
	return nil
}

// DumpSignature derives the identity of a dump from everything that determines
// its rows and their order. Resuming is only sound when the continuation query
// is the same query, so the signature covers the endpoint, the core, the built
// RQL (filters, field selection, sort and limit) and the output columns.
//
// Call it before applying a resume mark: the mark is part of Build() and would
// make every page's signature differ from the last.
func DumpSignature(baseURL, core string, q *api.Query, fields []string) string {
	h := sha256.New()
	for _, part := range []string{baseURL, core, q.Build(), strings.Join(fields, ",")} {
		io.WriteString(h, part)
		io.WriteString(h, "|")
	}
	return hex.EncodeToString(h.Sum(nil))
}

// ResumeOptions holds the resume flags. Only the shape-A bulk-dump commands --
// one query, no key input -- register them; see AddResumeFlags.
type ResumeOptions struct {
	// Resume turns on checkpointing and continues from an existing checkpoint.
	Resume bool

	// State overrides the checkpoint path (default: <output>.state).
	State string
}

// AddResumeFlags adds --resume and --state to a bulk-dump command.
//
// These are deliberately *not* part of AddIOFlags: every command would then
// advertise a flag that only twelve implement, and a user passing --resume to
// one of the others would get silence rather than an error.
func AddResumeFlags(cmd *cobra.Command, opts *ResumeOptions) {
	flags := cmd.Flags()

	flags.BoolVar(&opts.Resume, "resume", false,
		"checkpoint progress to <output>.state and continue an interrupted dump (requires -o)")
	flags.StringVar(&opts.State, "state", "",
		"checkpoint file for --resume (default: <output>.state)")
}

// Dump is the output seam shared by the bulk-dump commands: a TabWriter over
// the output, plus -- when --resume is in effect -- the checkpoint that makes
// an interrupted run continuable.
//
// Without --resume it behaves exactly as the OpenOutput + NewTabWriter pair it
// replaces, so the commands have a single code path.
type Dump struct {
	w      *TabWriter
	closer io.Closer

	// file and ckpt are non-nil only in resumable mode.
	file      *os.File
	ckpt      *Checkpoint
	statePath string

	resumed  bool
	complete bool

	// Progress reporting, on stderr, only in resumable mode.
	progress  bool
	tty       bool
	startTime time.Time
	startRows int64
	wroteBar  bool
}

// OpenDump opens the output for a bulk dump.
//
// With opts.Resume set it requires a real file, loads any existing checkpoint,
// verifies the signature, and rolls the output back to the last committed byte.
// Without it, the output is created (and truncated) exactly as before and no
// state file is involved.
func OpenDump(outPath string, opts ResumeOptions, signature string) (*Dump, error) {
	if !opts.Resume {
		if opts.State != "" {
			return nil, errors.New("--state is only meaningful with --resume")
		}
		wc, err := OpenOutput(outPath)
		if err != nil {
			return nil, fmt.Errorf("opening output: %w", err)
		}
		return &Dump{w: NewTabWriter(wc), closer: wc}, nil
	}

	// A resume rolls the output back to a byte offset. A pipe cannot be rolled
	// back, and its consumer has already seen the rows.
	if outPath == "" || outPath == "-" {
		return nil, errors.New("--resume requires an output file (-o FILE): stdout cannot be rolled back to a checkpoint")
	}

	statePath := opts.State
	if statePath == "" {
		statePath = outPath + ".state"
	}

	ckpt, err := LoadCheckpoint(statePath)
	if err != nil {
		return nil, err
	}

	d := &Dump{
		statePath: statePath,
		progress:  true,
		startTime: time.Now(),
	}
	if fi, err := os.Stderr.Stat(); err == nil {
		d.tty = fi.Mode()&os.ModeCharDevice != 0
	}

	if ckpt == nil {
		// Nothing committed yet. Start clean -- truncating here matches what
		// -o does today, and no committed work can be lost because a
		// checkpoint is only ever written after its rows are durable.
		f, err := os.OpenFile(outPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o666)
		if err != nil {
			return nil, fmt.Errorf("opening output: %w", err)
		}
		d.file = f
		d.closer = f
		d.w = NewTabWriter(f)
		d.ckpt = &Checkpoint{
			Version:   CheckpointVersion,
			Signature: signature,
			Cursor:    startMark,
		}
		return d, nil
	}

	if ckpt.Signature != signature {
		return nil, fmt.Errorf(`checkpoint %s belongs to a different query
  saved: %s
  now:   %s
Delete %s (and %s) to start over, or dump to a different --output.`,
			statePath, ckpt.Signature, signature, statePath, outPath)
	}

	if ckpt.Cursor == DoneMark {
		fmt.Fprintf(os.Stderr, "%s is already complete: %d rows in %d pages\n",
			outPath, ckpt.Rows, ckpt.Pages)
		d.ckpt = ckpt
		d.complete = true
		d.resumed = true
		d.w = NewTabWriter(io.Discard)
		return d, nil
	}

	f, err := os.OpenFile(outPath, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o666)
	if err != nil {
		return nil, fmt.Errorf("opening output: %w", err)
	}

	fi, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("stat %s: %w", outPath, err)
	}

	switch {
	case fi.Size() > ckpt.Bytes:
		// A page was appended but the run died before committing it. The
		// cursor has not advanced past those rows, so discarding them is what
		// makes the resumed output identical to an uninterrupted one.
		fmt.Fprintf(os.Stderr, "rolling back %d uncommitted bytes in %s\n",
			fi.Size()-ckpt.Bytes, outPath)
		if err := f.Truncate(ckpt.Bytes); err != nil {
			f.Close()
			return nil, fmt.Errorf("rolling back %s: %w", outPath, err)
		}
	case fi.Size() < ckpt.Bytes:
		// Committed rows have gone missing. Appending here would leave a hole
		// where the lost rows were, so refuse instead.
		f.Close()
		return nil, fmt.Errorf("%s is %d bytes but checkpoint %s records %d committed; "+
			"refusing to append to a truncated or unrelated file",
			outPath, fi.Size(), statePath, ckpt.Bytes)
	}

	fmt.Fprintf(os.Stderr, "resuming %s at page %d, %d rows already written\n",
		outPath, ckpt.Pages, ckpt.Rows)

	d.file = f
	d.closer = f
	d.w = NewTabWriter(f)
	d.ckpt = ckpt
	d.resumed = true
	d.startRows = ckpt.Rows
	return d, nil
}

// Writer returns the writer the command should emit rows through.
func (d *Dump) Writer() *TabWriter { return d.w }

// Resumed reports whether this run picked up from an existing checkpoint. The
// header row is already in the file when it does, so the caller must not write
// one again.
func (d *Dump) Resumed() bool { return d.resumed }

// Complete reports that the checkpoint says there is nothing left to fetch.
// The caller should return without querying.
func (d *Dump) Complete() bool { return d.complete }

// Rows returns the number of rows committed so far, across all runs.
func (d *Dump) Rows() int64 {
	if d.ckpt == nil {
		return 0
	}
	return d.ckpt.Rows
}

// ApplyTo prepares the query for a resumed run: it starts the cursor at the
// saved mark and reduces --limit by the rows already written, so "--limit N"
// means N rows in total rather than N rows per attempt.
//
// It is a no-op on a fresh run, so callers can invoke it unconditionally. Call
// it after computing the signature.
func (d *Dump) ApplyTo(q *api.Query) {
	if !d.resumed || d.complete || d.ckpt == nil {
		return
	}
	if d.ckpt.Cursor != "" && d.ckpt.Cursor != startMark && d.ckpt.Cursor != DoneMark {
		q.Cursor(d.ckpt.Cursor)
	}
	if q.LimitValue > 0 {
		remaining := q.LimitValue - int(d.ckpt.Rows)
		if remaining <= 0 {
			d.complete = true
			return
		}
		q.Limit(remaining)
	}
}

// CommitPage makes a page of rows durable and records the position after it.
//
// The ordering here is the whole correctness argument and it is easy to get
// backwards: rows -> TabWriter.Flush -> File.Sync -> checkpoint. TabWriter
// buffers, so a mark recorded at callback time can name a page whose rows are
// still in userspace. Committing before the data is durable loses those rows on
// a crash and -- because the mark has advanced past them -- loses them silently
// and permanently. The opposite order costs only a re-fetched page, which the
// rollback in OpenDump then discards.
//
// Call it once per page, after writing that page's rows and before returning
// true from the query callback. It is a no-op when --resume is off.
func (d *Dump) CommitPage(info *api.ChunkInfo, rows int) error {
	if d.ckpt == nil {
		return nil
	}

	if err := d.w.Flush(); err != nil {
		return fmt.Errorf("flushing output: %w", err)
	}
	if err := d.file.Sync(); err != nil {
		return fmt.Errorf("syncing output: %w", err)
	}
	size, err := d.file.Seek(0, io.SeekEnd)
	if err != nil {
		return fmt.Errorf("measuring output: %w", err)
	}

	// The response's X-Cursor-Mark is the mark for the *next* page. An empty
	// or unchanged mark is Solr saying this was the last one -- record that as
	// done rather than as a position, or a crash in the window before Finish
	// would resume at a mark that re-delivers the final page.
	next := ""
	if info != nil {
		next = info.CursorMark
	}
	if next == "" || next == d.ckpt.Cursor {
		next = DoneMark
	}

	d.ckpt.Bytes = size
	d.ckpt.Rows += int64(rows)
	d.ckpt.Pages++
	d.ckpt.Cursor = next

	if err := d.ckpt.Save(d.statePath); err != nil {
		return err
	}

	// The API only signals exhaustion with an empty page, so the last request
	// of a walk carries no rows. Committing it is right; reporting it would
	// just repeat the previous line.
	if rows > 0 {
		var total int64
		if info != nil {
			total = int64(info.Count)
		}
		d.reportProgress(total)
	}
	return nil
}

// Finish flushes the output and marks the dump complete, so that re-running
// with --resume is a no-op instead of a silent re-download.
func (d *Dump) Finish() error {
	if err := d.w.Flush(); err != nil {
		return fmt.Errorf("flushing output: %w", err)
	}
	d.endProgress()

	if d.ckpt == nil || d.complete {
		return nil
	}
	if err := d.file.Sync(); err != nil {
		return fmt.Errorf("syncing output: %w", err)
	}
	size, err := d.file.Seek(0, io.SeekEnd)
	if err != nil {
		return fmt.Errorf("measuring output: %w", err)
	}
	d.ckpt.Bytes = size
	d.ckpt.Cursor = DoneMark
	return d.ckpt.Save(d.statePath)
}

// Close flushes and closes the output. It is safe to defer alongside an
// explicit Finish.
func (d *Dump) Close() error {
	err := d.w.Flush()
	if d.closer != nil {
		if cerr := d.closer.Close(); err == nil {
			err = cerr
		}
		d.closer = nil
	}
	return err
}

func (d *Dump) reportProgress(total int64) {
	if !d.progress {
		return
	}

	done := d.ckpt.Rows
	msg := fmt.Sprintf("%d rows", done)
	if total > 0 {
		msg += fmt.Sprintf("/%d (%.1f%%)", total, 100*float64(done)/float64(total))
	}

	elapsed := time.Since(d.startTime).Seconds()
	if elapsed > 0 {
		if rate := float64(done-d.startRows) / elapsed; rate > 0 {
			msg += fmt.Sprintf(", %.0f rows/s", rate)
			if total > done {
				eta := time.Duration(float64(total-done)/rate) * time.Second
				msg += fmt.Sprintf(", ETA %s", eta.Round(time.Second))
			}
		}
	}

	if d.tty {
		fmt.Fprintf(os.Stderr, "\r\033[K%s", msg)
	} else {
		fmt.Fprintln(os.Stderr, msg)
	}
	d.wroteBar = true
}

func (d *Dump) endProgress() {
	if d.progress && d.tty && d.wroteBar {
		fmt.Fprintln(os.Stderr)
		d.wroteBar = false
	}
}
