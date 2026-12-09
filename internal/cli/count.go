package cli

import (
	"strconv"
)

// This file carries the shared pieces of --count support for the key-driven
// data commands (the p3-get-*/p3-find-*/p3-role-features family).
//
// The whole-core dumps (p3-all-*) answer --count with a single bare number,
// because they have no input keys to attribute counts to. The key-driven
// commands instead echo each input row with a count column appended, one row
// per input key, matching Perl P3Utils::_process_entries.
//
// Perl computes that count by retrieving every matching record (narrowed to
// the ID column) and counting the rows client-side, one query per input key.
// We issue the same one-query-per-key, but ask the API for the count directly
// via api.Client.Count, which sends limit(1) and reads the total out of the
// Content-Range header. Same number of requests as Perl, O(1) rows instead of
// O(matches): counting the features of a large subsystem drops from several
// million transferred rows to one.

// CountHeaders builds the header row for --count mode: the input headers,
// followed by a "<object>.count" column.
//
// defaultKeyHeader names the key column when the input had no header line of
// its own (--nohead), mirroring what the command would have emitted for the
// key in normal mode.
func CountHeaders(inputHeaders []string, defaultKeyHeader, object string) []string {
	out := make([]string, 0, len(inputHeaders)+2)
	switch {
	case len(inputHeaders) > 0:
		out = append(out, inputHeaders...)
	case defaultKeyHeader != "":
		// Commands that name a key column when the input is headerless
		// synthesize it here too, so --count --nohead still labels the key.
		out = append(out, defaultKeyHeader)
	}
	return append(out, object+".count")
}

// WriteCountRow emits one --count row: the input row with the count appended.
func WriteCountRow(w *TabWriter, inputRow []string, n int) error {
	row := make([]string, 0, len(inputRow)+1)
	row = append(row, inputRow...)
	row = append(row, strconv.Itoa(n))
	return w.WriteRow(row...)
}
