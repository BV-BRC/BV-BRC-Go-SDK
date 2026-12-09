package api

import (
	"fmt"
	"net/url"
	"strings"
)

// FilterOp represents a filter operation type.
type FilterOp string

const (
	OpEq FilterOp = "eq" // Equality (substring for strings, exact for numbers)
	OpNe FilterOp = "ne" // Not equal
	OpLt FilterOp = "lt" // Less than
	OpLe FilterOp = "le" // Less than or equal
	OpGt FilterOp = "gt" // Greater than
	OpGe FilterOp = "ge" // Greater than or equal
	OpIn FilterOp = "in" // Any of the specified values
)

// Filter represents a query filter condition.
type Filter struct {
	Op     FilterOp
	Field  string
	Value  string   // For single-value operators
	Values []string // For multi-value operators (in)

	// Pattern marks Value as a wildcard pattern (RQL_VALUES.md rule A5)
	// rather than a literal: sent unquoted, with * as %2A and ? as %3F.
	// For OpIn see ValuePatterns.
	Pattern bool

	// ValuePatterns marks individual Values as patterns. Empty means every
	// value is a literal; otherwise it has the same length as Values. A list
	// may mix the two: in(feature_type,(%2ARNA,%22CDS%22)).
	ValuePatterns []bool
}

// Value is one value of an "in" list: a literal unless Pattern is set.
type Value struct {
	S       string
	Pattern bool
}

// Lit returns v as a literal value, which is quoted (rule A1).
func Lit(s string) Value { return Value{S: s} }

// Pat returns v as a wildcard pattern, which is not quoted (rule A5).
func Pat(s string) Value { return Value{S: s, Pattern: true} }

// SortSpec represents a sort specification.
type SortSpec struct {
	Field      string
	Descending bool
}

// Query represents a BV-BRC query with filters and field selection.
type Query struct {
	// SelectFields is the list of fields to return.
	SelectFields []string

	// Filters is the list of filter conditions.
	Filters []Filter

	// RequiredFields is the list of fields that must have non-empty values.
	RequiredFields []string

	// Keyword is a keyword/phrase to search across all fields.
	Keyword string

	// SortSpecs is the list of sort specifications.
	SortSpecs []SortSpec

	// LimitValue is the maximum number of records to return (0 = unlimited).
	LimitValue int

	// CursorMark is the cursor mark for cursor-based pagination.
	// Use "*" to start pagination, or pass the cursor from a previous response.
	CursorMark string
}

// NewQuery creates a new empty query.
func NewQuery() *Query {
	return &Query{}
}

// Select sets the fields to return.
func (q *Query) Select(fields ...string) *Query {
	q.SelectFields = append(q.SelectFields, fields...)
	return q
}

// Eq adds an equality filter.
func (q *Query) Eq(field, value string) *Query {
	q.Filters = append(q.Filters, Filter{Op: OpEq, Field: field, Value: value})
	return q
}

// Ne adds a not-equal filter.
func (q *Query) Ne(field, value string) *Query {
	q.Filters = append(q.Filters, Filter{Op: OpNe, Field: field, Value: value})
	return q
}

// Lt adds a less-than filter.
func (q *Query) Lt(field, value string) *Query {
	q.Filters = append(q.Filters, Filter{Op: OpLt, Field: field, Value: value})
	return q
}

// Le adds a less-than-or-equal filter.
func (q *Query) Le(field, value string) *Query {
	q.Filters = append(q.Filters, Filter{Op: OpLe, Field: field, Value: value})
	return q
}

// Gt adds a greater-than filter.
func (q *Query) Gt(field, value string) *Query {
	q.Filters = append(q.Filters, Filter{Op: OpGt, Field: field, Value: value})
	return q
}

// Ge adds a greater-than-or-equal filter.
func (q *Query) Ge(field, value string) *Query {
	q.Filters = append(q.Filters, Filter{Op: OpGe, Field: field, Value: value})
	return q
}

// EqPattern adds an equality filter whose value is a wildcard pattern
// (rule A5): it is sent unquoted, so * and ? keep their wildcard meaning.
// Use it only for a pattern the caller meant as one -- Eq is correct for a
// value that merely happens to contain an asterisk.
func (q *Query) EqPattern(field, pattern string) *Query {
	q.Filters = append(q.Filters, Filter{Op: OpEq, Field: field, Value: pattern, Pattern: true})
	return q
}

// NePattern adds a not-equal filter whose value is a wildcard pattern.
func (q *Query) NePattern(field, pattern string) *Query {
	q.Filters = append(q.Filters, Filter{Op: OpNe, Field: field, Value: pattern, Pattern: true})
	return q
}

// In adds an any-value filter whose values are all literals.
func (q *Query) In(field string, values ...string) *Query {
	q.Filters = append(q.Filters, Filter{Op: OpIn, Field: field, Values: values})
	return q
}

// InValues adds an any-value filter whose values may mix literals and
// wildcard patterns: in(feature_type,(%2ARNA,%22CDS%22)).
func (q *Query) InValues(field string, values ...Value) *Query {
	strs := make([]string, len(values))
	pats := make([]bool, len(values))
	for i, v := range values {
		strs[i], pats[i] = v.S, v.Pattern
	}
	q.Filters = append(q.Filters, Filter{Op: OpIn, Field: field, Values: strs, ValuePatterns: pats})
	return q
}

// Required adds a field that must have a non-empty value.
func (q *Query) Required(fields ...string) *Query {
	q.RequiredFields = append(q.RequiredFields, fields...)
	return q
}

// WithKeyword sets a keyword/phrase to search across all fields.
func (q *Query) WithKeyword(keyword string) *Query {
	q.Keyword = keyword
	return q
}

// Sort adds a sort specification.
func (q *Query) Sort(field string, descending bool) *Query {
	q.SortSpecs = append(q.SortSpecs, SortSpec{Field: field, Descending: descending})
	return q
}

// Limit sets the maximum number of records to return.
func (q *Query) Limit(n int) *Query {
	q.LimitValue = n
	return q
}

// Cursor sets the cursor mark for cursor-based pagination.
// Use "*" to start pagination, or pass the cursor from a previous response.
func (q *Query) Cursor(mark string) *Query {
	q.CursorMark = mark
	return q
}

// Build generates the query string for the API.
func (q *Query) Build() string {
	var parts []string

	// Add select clause (filter out empty field names)
	if len(q.SelectFields) > 0 {
		var validFields []string
		for _, f := range q.SelectFields {
			if f != "" {
				validFields = append(validFields, f)
			}
		}
		if len(validFields) > 0 {
			parts = append(parts, fmt.Sprintf("select(%s)", strings.Join(validFields, ",")))
		}
	}

	// Add filters
	for _, f := range q.Filters {
		var part string
		switch f.Op {
		case OpIn:
			var encodedValues []string
			for i, v := range f.Values {
				if i < len(f.ValuePatterns) && f.ValuePatterns[i] {
					encodedValues = append(encodedValues, encodeRQLPattern(v))
				} else {
					encodedValues = append(encodedValues, encodeRQLValue(v))
				}
			}
			part = fmt.Sprintf("in(%s,(%s))", f.Field, strings.Join(encodedValues, ","))
		default:
			if f.Pattern {
				part = fmt.Sprintf("%s(%s,%s)", f.Op, f.Field, encodeRQLPattern(f.Value))
			} else {
				part = fmt.Sprintf("%s(%s,%s)", f.Op, f.Field, encodeRQLValue(f.Value))
			}
		}
		parts = append(parts, part)
	}

	// Add required fields (field must have a value)
	for _, field := range q.RequiredFields {
		if field != "" {
			parts = append(parts, fmt.Sprintf("eq(%s,*)", field))
		}
	}

	// Add keyword search
	if q.Keyword != "" {
		parts = append(parts, fmt.Sprintf("keyword(%s)", encodeRQLValue(q.Keyword)))
	}

	// Add sort
	if len(q.SortSpecs) > 0 {
		var sortFields []string
		for _, s := range q.SortSpecs {
			prefix := "+"
			if s.Descending {
				prefix = "-"
			}
			sortFields = append(sortFields, prefix+s.Field)
		}
		parts = append(parts, fmt.Sprintf("sort(%s)", strings.Join(sortFields, ",")))
	}

	// Add cursor.
	//
	// The mark is base64 and the API percent-decodes the request body (a mark
	// sent as %2F...%3D returns the same row as the raw form), so encode it.
	// Raw happens to work today -- a literal '+' reaches Solr intact rather
	// than being read as a space -- but that depends on a decoder rule we do
	// not control, and a mark containing '+' would break silently if it ever
	// changed. QueryEscape maps '*' to %2A, which the API accepts identically.
	if q.CursorMark != "" {
		parts = append(parts, fmt.Sprintf("cursor(%s)", url.QueryEscape(q.CursorMark)))
	}

	return strings.Join(parts, "&")
}

// HasFilters returns true if the query has any filter constraints.
func (q *Query) HasFilters() bool {
	return len(q.Filters) > 0 || len(q.RequiredFields) > 0 || q.Keyword != ""
}

// encodeRQLBytes applies RQL_VALUES.md rule A2: percent-encode every byte
// outside A-Za-z0-9-_.~. url.QueryEscape does exactly that, including ( ) ' !
// and *, which is stricter than JavaScript's encodeURIComponent and is what
// the rule asks for.
func encodeRQLBytes(s string) string {
	encoded := url.QueryEscape(s)
	// QueryEscape encodes spaces as +, but RQL expects %20. A literal + is
	// already %2B by this point, so only spaces are rewritten.
	return strings.ReplaceAll(encoded, "+", "%20")
}

// encodeRQLPattern encodes a wildcard pattern (rule A5). It is the A2
// encoding with no quotes, so the wildcards survive as %2A and %3F and keep
// their meaning. Everything else is encoded, so punctuation is safe on a
// string field.
func encodeRQLPattern(s string) string {
	return encodeRQLBytes(s)
}

// encodeRQLValue encodes a literal value for use in an RQL query (rule A1).
func encodeRQLValue(s string) string {
	encoded := encodeRQLBytes(s)
	// Quote the value (RQL_VALUES.md rule A1). An unquoted multi-word value
	// is not a syntax error -- it is split into one term per word and ANDed,
	// so it silently matches the wrong rows: eq(product,hypothetical%20protein)
	// becomes product:hypothetical AND product:protein. Measured, quoting
	// "Transcriptional regulator, AcrR family" gives 44 rows where the
	// unquoted form gives 51.
	//
	// Single-word values are quoted too, deliberately. It changes nothing
	// today -- IDs and numbers return identical counts either way, including
	// through gt/lt -- but it keeps one code path for every value, so a field
	// whose data later grows a space does not quietly start over-matching.
	//
	// The exception is the wildcard: a quoted value is a literal, so quoting
	// would turn eq(feature_type,*rna) into a hunt for a type spelled with an
	// asterisk. Measured, that drops 2 rows to 0, and the "has a value" form
	// eq(gene,*) drops 3381 to 0.
	//
	// url.QueryEscape above already implements rule A2 exactly: it escapes
	// everything outside A-Za-z0-9-_.~, including ( ) ' ! *, which is
	// stricter than JavaScript's encodeURIComponent and is what that rule
	// asks for.
	// Quoted unconditionally, with no inspection of the contents. A value
	// that happens to contain an asterisk is a literal asterisk: deciding
	// "contains * therefore it is a pattern" would silently turn data into a
	// wildcard, and real data has them -- "Proposed precorrin-5*
	// (C1)-methyltransferase" is a product name. A caller that means a
	// pattern says so with EqPattern or api.Pat.
	return "%22" + encoded + "%22"
}

// Clone creates a copy of the query.
func (q *Query) Clone() *Query {
	newQ := &Query{
		SelectFields:   make([]string, len(q.SelectFields)),
		Filters:        make([]Filter, len(q.Filters)),
		RequiredFields: make([]string, len(q.RequiredFields)),
		Keyword:        q.Keyword,
		SortSpecs:      make([]SortSpec, len(q.SortSpecs)),
		LimitValue:     q.LimitValue,
		CursorMark:     q.CursorMark,
	}
	copy(newQ.SelectFields, q.SelectFields)
	copy(newQ.Filters, q.Filters)
	copy(newQ.RequiredFields, q.RequiredFields)
	copy(newQ.SortSpecs, q.SortSpecs)
	return newQ
}

// ParseFilterSpec parses a filter specification in the form "field,value".
func ParseFilterSpec(spec string) (field, value string, err error) {
	parts := strings.SplitN(spec, ",", 2)
	if len(parts) != 2 {
		return "", "", fmt.Errorf("invalid filter specification: %q (expected field,value)", spec)
	}
	return parts[0], parts[1], nil
}

// ParseInFilterSpec parses an "in" filter specification in the form "field,value1,value2,...".
func ParseInFilterSpec(spec string) (field string, values []string, err error) {
	parts := strings.Split(spec, ",")
	if len(parts) < 2 {
		return "", nil, fmt.Errorf("invalid in-filter specification: %q (expected field,value1,value2,...)", spec)
	}
	return parts[0], parts[1:], nil
}
