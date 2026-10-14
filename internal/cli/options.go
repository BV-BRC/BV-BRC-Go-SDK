// Package cli provides utilities for building BV-BRC command-line tools.
//
// This package provides standardized option handling, tab-delimited I/O,
// and batch processing utilities that mirror the patterns in the Perl P3Utils module.
package cli

import (
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/BV-BRC/BV-BRC-Go-SDK/v2/api"
	"github.com/spf13/cobra"
)

// typedValueIsPattern reports whether a value a person typed on the command
// line should be sent as a wildcard pattern rather than a quoted literal.
//
// RQL_VALUES.md forbids this guess in a general value encoder, and rightly:
// data is full of literal asterisks ("Proposed precorrin-5*
// (C1)-methyltransferase" is a product name), so treating one as a wildcard
// would silently change what the caller asked for. It allows the guess for
// "interactive tools where a person types the pattern, such as the CLI",
// provided the pattern checks still apply. Two of those checks need no
// knowledge of the field type: there has to be a wildcard, and a pattern is
// a single token, so it cannot contain whitespace.
func typedValueIsPattern(v string) bool {
	return strings.ContainsAny(v, "*?") && !strings.ContainsAny(v, " \t\n")
}

// warnStrandedWildcard reports a wildcard that cannot act as one because the
// value has whitespace. Quoted, the analyzer simply drops it, and the query
// returns exactly the rows of the same phrase without it -- it looks like a
// working prefix search and is not, so say so rather than let it pass.
func warnStrandedWildcard(field, v string) {
	if strings.ContainsAny(v, "*?") && strings.ContainsAny(v, " \t\n") {
		fmt.Fprintf(os.Stderr,
			"warning: %s: a wildcard only works in a value with no spaces; %q is matched as a literal phrase and the wildcard is ignored\n",
			field, v)
	}
}

// addTypedEq applies the above to one user-typed constraint.
func addTypedEq(q *api.Query, op, field, value string) {
	pattern := typedValueIsPattern(value)
	if !pattern {
		warnStrandedWildcard(field, value)
	}
	switch {
	case op == "ne" && pattern:
		q.NePattern(field, value)
	case op == "ne":
		q.Ne(field, value)
	case pattern:
		q.EqPattern(field, value)
	default:
		q.Eq(field, value)
	}
}

// addTypedIn builds an in() list, letting each value be a literal or a
// pattern independently: in(feature_type,(%2ARNA,%22CDS%22)).
func addTypedIn(q *api.Query, field string, values []string) {
	vals := make([]api.Value, len(values))
	for i, v := range values {
		if typedValueIsPattern(v) {
			vals[i] = api.Pat(v)
		} else {
			warnStrandedWildcard(field, v)
			vals[i] = api.Lit(v)
		}
	}
	q.InValues(field, vals...)
}

// DataOptions contains the standard data query options.
type DataOptions struct {
	// Attr specifies field names to return (can be repeated)
	Attr []string

	// Count if true, returns count instead of records
	Count bool

	// Fields if true, lists available field names and exits
	Fields bool

	// Equal contains equality constraints in "field,value" format
	Equal []string

	// Lt contains less-than constraints in "field,value" format
	Lt []string

	// Le contains less-or-equal constraints in "field,value" format
	Le []string

	// Gt contains greater-than constraints in "field,value" format
	Gt []string

	// Ge contains greater-or-equal constraints in "field,value" format
	Ge []string

	// Ne contains not-equal constraints in "field,value" format
	Ne []string

	// In contains any-value constraints in "field,value1,value2,..." format
	In []string

	// Required specifies fields that must have values
	Required []string

	// Keyword is a search phrase
	Keyword string

	// Limit is maximum records to return (0 = unlimited)
	Limit int

	// Debug enables debug output
	Debug bool

	// Cursor is accepted and ignored: pagination is always cursor-based.
	//
	// Deprecated: kept so existing scripts and pipelines keep working. Nothing
	// reads it.
	Cursor bool

	// APIURL overrides the default API URL
	APIURL string

	// MaxRetries is the maximum number of retry attempts for failed requests
	MaxRetries int

	// Verbose enables verbose output (retry messages to stderr)
	Verbose bool

	// UserAgent overrides the User-Agent header sent to the data API
	UserAgent string

	// Sort specifies field(s) to sort by (prefix with - for descending)
	Sort []string

	// Timeout bounds a single HTTP request (0 = use the client default)
	Timeout time.Duration
}

// AddDataFlags adds the standard data query flags to a cobra command.
func AddDataFlags(cmd *cobra.Command, opts *DataOptions) {
	flags := cmd.Flags()

	flags.StringSliceVarP(&opts.Attr, "attr", "a", nil,
		"field(s) to return (can be repeated or comma-separated)")
	flags.BoolVarP(&opts.Count, "count", "K", false,
		"return count of records instead of the records themselves")
	flags.BoolVar(&opts.Fields, "fields", false,
		"list available field names")
	// Use StringArrayVarP for filters - these contain commas in their values
	flags.StringArrayVarP(&opts.Equal, "eq", "e", nil,
		"equality constraint in field,value format (can be repeated)")
	flags.StringArrayVar(&opts.Lt, "lt", nil,
		"less-than constraint in field,value format")
	flags.StringArrayVar(&opts.Le, "le", nil,
		"less-or-equal constraint in field,value format")
	flags.StringArrayVar(&opts.Gt, "gt", nil,
		"greater-than constraint in field,value format")
	flags.StringArrayVar(&opts.Ge, "ge", nil,
		"greater-or-equal constraint in field,value format")
	flags.StringArrayVar(&opts.Ne, "ne", nil,
		"not-equal constraint in field,value format")
	flags.StringArrayVar(&opts.In, "in", nil,
		"any-value constraint in field,value1,value2,... format")
	flags.StringSliceVarP(&opts.Required, "required", "r", nil,
		"field(s) that must have values")
	flags.StringVar(&opts.Keyword, "keyword", "",
		"keyword or phrase to search in all fields")
	flags.IntVar(&opts.Limit, "limit", 0,
		"maximum number of records to return")
	flags.BoolVar(&opts.Debug, "debug", false,
		"enable debug output")
	// --cursor is a no-op: every query pages by cursor now. Hidden rather than
	// removed so the scripts and pipelines that already pass it keep running;
	// MarkDeprecated also makes cobra print a notice when it is used.
	flags.BoolVar(&opts.Cursor, "cursor", false,
		"deprecated: pagination is always cursor-based")
	_ = flags.MarkDeprecated("cursor", "pagination is always cursor-based; the flag does nothing")
	flags.StringVar(&opts.APIURL, "api-url", "",
		"override API URL (default: $P3_API_URL, else https://www.bv-brc.org/api)")
	flags.IntVar(&opts.MaxRetries, "max-retries", 0,
		"maximum retry attempts for failed requests (0 = use default)")
	flags.BoolVarP(&opts.Verbose, "verbose", "v", false,
		"print retry messages to stderr")
	flags.StringVar(&opts.UserAgent, "user-agent", "",
		"override the User-Agent header sent to the data API")
	flags.StringSliceVar(&opts.Sort, "sort", nil,
		"field(s) to sort by (prefix with - for descending, e.g. -genome_id)")
	flags.DurationVar(&opts.Timeout, "timeout", 0,
		"per-request timeout, e.g. 2m (default 30s)")

	// Add the equal alias
	flags.StringArrayVar(&opts.Equal, "equal", nil, "")
	_ = flags.MarkHidden("equal")
}

// BuildQuery creates an API query from the data options.
func (d *DataOptions) BuildQuery(defaultFields []string) (*api.Query, error) {
	q := api.NewQuery()

	// Add field selection
	if len(d.Attr) > 0 {
		q.Select(d.Attr...)
	} else if len(defaultFields) > 0 {
		q.Select(defaultFields...)
	}

	// Add equality filters
	for _, spec := range d.Equal {
		field, value, err := api.ParseFilterSpec(spec)
		if err != nil {
			return nil, err
		}
		addTypedEq(q, "eq", field, value)
	}

	// Add less-than filters
	for _, spec := range d.Lt {
		field, value, err := api.ParseFilterSpec(spec)
		if err != nil {
			return nil, err
		}
		q.Lt(field, value)
	}

	// Add less-or-equal filters
	for _, spec := range d.Le {
		field, value, err := api.ParseFilterSpec(spec)
		if err != nil {
			return nil, err
		}
		q.Le(field, value)
	}

	// Add greater-than filters
	for _, spec := range d.Gt {
		field, value, err := api.ParseFilterSpec(spec)
		if err != nil {
			return nil, err
		}
		q.Gt(field, value)
	}

	// Add greater-or-equal filters
	for _, spec := range d.Ge {
		field, value, err := api.ParseFilterSpec(spec)
		if err != nil {
			return nil, err
		}
		q.Ge(field, value)
	}

	// Add not-equal filters
	for _, spec := range d.Ne {
		field, value, err := api.ParseFilterSpec(spec)
		if err != nil {
			return nil, err
		}
		addTypedEq(q, "ne", field, value)
	}

	// Add in-filters
	for _, spec := range d.In {
		field, values, err := api.ParseInFilterSpec(spec)
		if err != nil {
			return nil, err
		}
		addTypedIn(q, field, values)
	}

	// Add required fields
	if len(d.Required) > 0 {
		q.Required(d.Required...)
	}

	// Add keyword
	if d.Keyword != "" {
		q.WithKeyword(d.Keyword)
	}

	// Add sort
	for _, s := range d.Sort {
		if strings.HasPrefix(s, "-") {
			q.Sort(s[1:], true) // descending
		} else {
			q.Sort(s, false) // ascending
		}
	}

	// Add limit
	if d.Limit > 0 {
		q.Limit(d.Limit)
	}

	return q, nil
}

// BuildQueryWithFields creates an API query from the data options with explicit fields.
// This is used when the caller needs to control which fields are selected.
func (d *DataOptions) BuildQueryWithFields(selectFields []string) (*api.Query, error) {
	q := api.NewQuery()

	// Add field selection from explicit fields
	if len(selectFields) > 0 {
		q.Select(selectFields...)
	}

	// Add equality filters
	for _, spec := range d.Equal {
		field, value, err := api.ParseFilterSpec(spec)
		if err != nil {
			return nil, err
		}
		addTypedEq(q, "eq", field, value)
	}

	// Add less-than filters
	for _, spec := range d.Lt {
		field, value, err := api.ParseFilterSpec(spec)
		if err != nil {
			return nil, err
		}
		q.Lt(field, value)
	}

	// Add less-or-equal filters
	for _, spec := range d.Le {
		field, value, err := api.ParseFilterSpec(spec)
		if err != nil {
			return nil, err
		}
		q.Le(field, value)
	}

	// Add greater-than filters
	for _, spec := range d.Gt {
		field, value, err := api.ParseFilterSpec(spec)
		if err != nil {
			return nil, err
		}
		q.Gt(field, value)
	}

	// Add greater-or-equal filters
	for _, spec := range d.Ge {
		field, value, err := api.ParseFilterSpec(spec)
		if err != nil {
			return nil, err
		}
		q.Ge(field, value)
	}

	// Add not-equal filters
	for _, spec := range d.Ne {
		field, value, err := api.ParseFilterSpec(spec)
		if err != nil {
			return nil, err
		}
		addTypedEq(q, "ne", field, value)
	}

	// Add in-filters
	for _, spec := range d.In {
		field, values, err := api.ParseInFilterSpec(spec)
		if err != nil {
			return nil, err
		}
		addTypedIn(q, field, values)
	}

	// Add required fields
	if len(d.Required) > 0 {
		q.Required(d.Required...)
	}

	// Add keyword
	if d.Keyword != "" {
		q.WithKeyword(d.Keyword)
	}

	// Add sort
	for _, s := range d.Sort {
		if strings.HasPrefix(s, "-") {
			q.Sort(s[1:], true) // descending
		} else {
			q.Sort(s, false) // ascending
		}
	}

	// Add limit
	if d.Limit > 0 {
		q.Limit(d.Limit)
	}

	return q, nil
}

// GetSelectFields returns the fields to select, using defaults if none specified.
// Empty field names are filtered out.
func (d *DataOptions) GetSelectFields(defaultFields []string) []string {
	if len(d.Attr) > 0 {
		// Filter out empty field names
		var validFields []string
		for _, f := range d.Attr {
			if f != "" {
				validFields = append(validFields, f)
			}
		}
		if len(validFields) > 0 {
			return validFields
		}
		return defaultFields
	}
	return defaultFields
}

// SelectIDCentricFields computes the output/select column list for the
// "id-centric" p3-all-* commands, mirroring Perl P3Utils::select_clause with
// idFlag=1:
//
//   - With no --attr, only the ID column is returned (e.g. p3-all-genomes
//     returns just genome_id).
//   - With --attr, comma-separated values are split and the ID column is
//     prepended to the front unless it is already present somewhere in the list.
//
// This guarantees the data type's ID is always emitted as the first column.
func (d *DataOptions) SelectIDCentricFields(idColumn string) []string {
	// Split comma-joined --attr values (Perl splits on /,/).
	var attrs []string
	for _, a := range d.Attr {
		for _, f := range strings.Split(a, ",") {
			if f != "" {
				attrs = append(attrs, f)
			}
		}
	}
	if len(attrs) == 0 {
		return []string{idColumn}
	}
	for _, f := range attrs {
		if f == idColumn {
			// Already requested explicitly; preserve the user's ordering.
			return attrs
		}
	}
	return append([]string{idColumn}, attrs...)
}

// ColOptions contains column selection options for input processing.
type ColOptions struct {
	// Col is the key column (1-based index or header name, 0 = last column)
	Col string

	// BatchSize is the number of rows to process at a time
	BatchSize int

	// NoHead indicates the input has no header row
	NoHead bool
}

// AddColFlags adds the column selection flags to a cobra command.
func AddColFlags(cmd *cobra.Command, opts *ColOptions, defaultBatchSize int) {
	if defaultBatchSize <= 0 {
		defaultBatchSize = 100
	}

	flags := cmd.Flags()

	flags.StringVarP(&opts.Col, "col", "c", "0",
		"key column (1-based index or header name, 0 = last)")
	flags.IntVarP(&opts.BatchSize, "batchSize", "b", defaultBatchSize,
		"number of rows to process at a time")
	flags.BoolVar(&opts.NoHead, "nohead", false,
		"input file has no header row")
}

// IOOptions contains input/output options.
type IOOptions struct {
	// Input is the input file path (empty = stdin)
	Input string

	// Output is the output file path (empty = stdout)
	Output string

	// Delim is the delimiter for multi-valued fields
	Delim string
}

// AddIOFlags adds the I/O flags to a cobra command.
func AddIOFlags(cmd *cobra.Command, opts *IOOptions) {
	flags := cmd.Flags()

	flags.StringVarP(&opts.Input, "input", "i", "",
		"input file (default: stdin)")
	flags.StringVarP(&opts.Output, "output", "o", "",
		"output file (default: stdout)")
	flags.StringVar(&opts.Delim, "delim", "::",
		"delimiter for multi-valued fields (::, tab, space, semi, comma)")
}

// GetDelimiter returns the actual delimiter string.
func (o *IOOptions) GetDelimiter() string {
	switch o.Delim {
	case "tab":
		return "\t"
	case "space":
		return " "
	case "semi":
		return "; "
	case "comma":
		return ","
	default:
		return o.Delim
	}
}
