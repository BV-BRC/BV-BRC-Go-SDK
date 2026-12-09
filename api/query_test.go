package api

import (
	"testing"
)

func TestNewQuery(t *testing.T) {
	q := NewQuery()
	if q == nil {
		t.Fatal("NewQuery() returned nil")
	}
	if len(q.SelectFields) != 0 {
		t.Errorf("SelectFields should be empty, got %d", len(q.SelectFields))
	}
	if len(q.Filters) != 0 {
		t.Errorf("Filters should be empty, got %d", len(q.Filters))
	}
}

func TestQuery_Select(t *testing.T) {
	q := NewQuery().Select("field1", "field2").Select("field3")

	if len(q.SelectFields) != 3 {
		t.Errorf("len(SelectFields) = %d, want 3", len(q.SelectFields))
	}
	if q.SelectFields[0] != "field1" {
		t.Errorf("SelectFields[0] = %q, want field1", q.SelectFields[0])
	}
}

func TestQuery_Filters(t *testing.T) {
	q := NewQuery().
		Eq("name", "value").
		Ne("status", "deleted").
		Lt("age", "100").
		Le("score", "50").
		Gt("count", "0").
		Ge("level", "1")

	if len(q.Filters) != 6 {
		t.Errorf("len(Filters) = %d, want 6", len(q.Filters))
	}

	// Check filter types
	expected := []FilterOp{OpEq, OpNe, OpLt, OpLe, OpGt, OpGe}
	for i, f := range q.Filters {
		if f.Op != expected[i] {
			t.Errorf("Filters[%d].Op = %q, want %q", i, f.Op, expected[i])
		}
	}
}

func TestQuery_In(t *testing.T) {
	q := NewQuery().In("status", "active", "pending", "review")

	if len(q.Filters) != 1 {
		t.Fatalf("len(Filters) = %d, want 1", len(q.Filters))
	}

	f := q.Filters[0]
	if f.Op != OpIn {
		t.Errorf("Op = %q, want %q", f.Op, OpIn)
	}
	if f.Field != "status" {
		t.Errorf("Field = %q, want status", f.Field)
	}
	if len(f.Values) != 3 {
		t.Errorf("len(Values) = %d, want 3", len(f.Values))
	}
}

func TestQuery_Required(t *testing.T) {
	q := NewQuery().Required("field1", "field2")

	if len(q.RequiredFields) != 2 {
		t.Errorf("len(RequiredFields) = %d, want 2", len(q.RequiredFields))
	}
}

func TestQuery_Keyword(t *testing.T) {
	q := NewQuery().WithKeyword("search term")

	if q.Keyword != "search term" {
		t.Errorf("Keyword = %q, want %q", q.Keyword, "search term")
	}
}

func TestQuery_Sort(t *testing.T) {
	q := NewQuery().
		Sort("name", false).
		Sort("date", true)

	if len(q.SortSpecs) != 2 {
		t.Fatalf("len(SortSpecs) = %d, want 2", len(q.SortSpecs))
	}

	if q.SortSpecs[0].Field != "name" || q.SortSpecs[0].Descending {
		t.Error("First sort should be name ascending")
	}
	if q.SortSpecs[1].Field != "date" || !q.SortSpecs[1].Descending {
		t.Error("Second sort should be date descending")
	}
}

func TestQuery_Limit(t *testing.T) {
	q := NewQuery().Limit(100)

	if q.LimitValue != 100 {
		t.Errorf("LimitValue = %d, want 100", q.LimitValue)
	}
}

func TestQuery_Build(t *testing.T) {
	tests := []struct {
		name  string
		query *Query
		want  string
	}{
		{
			name:  "empty query",
			query: NewQuery(),
			want:  "",
		},
		{
			name:  "select only",
			query: NewQuery().Select("field1", "field2"),
			want:  "select(field1,field2)",
		},
		{
			name:  "eq filter",
			query: NewQuery().Eq("name", "value"),
			want:  "eq(name,%22value%22)",
		},
		{
			name:  "in filter",
			query: NewQuery().In("status", "a", "b", "c"),
			want:  "in(status,(%22a%22,%22b%22,%22c%22))",
		},
		{
			name:  "required field",
			query: NewQuery().Required("field"),
			want:  "eq(field,*)",
		},
		{
			name:  "keyword",
			query: NewQuery().WithKeyword("test"),
			want:  "keyword(%22test%22)",
		},
		{
			name:  "sort ascending",
			query: NewQuery().Sort("name", false),
			want:  "sort(+name)",
		},
		{
			name:  "sort descending",
			query: NewQuery().Sort("date", true),
			want:  "sort(-date)",
		},
		{
			name: "complex query",
			query: NewQuery().
				Select("genome_id", "genome_name").
				Eq("genus", "Streptomyces").
				Required("genome_name").
				Sort("genome_name", false),
			want: "select(genome_id,genome_name)&eq(genus,%22Streptomyces%22)&eq(genome_name,*)&sort(+genome_name)",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.query.Build()
			if got != tt.want {
				t.Errorf("Build() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestQuery_Clone(t *testing.T) {
	original := NewQuery().
		Select("field1", "field2").
		Eq("name", "value").
		Required("field1").
		WithKeyword("test").
		Sort("name", false).
		Limit(100)

	clone := original.Clone()

	// Verify clone is equal
	if len(clone.SelectFields) != len(original.SelectFields) {
		t.Error("Clone SelectFields length mismatch")
	}
	if len(clone.Filters) != len(original.Filters) {
		t.Error("Clone Filters length mismatch")
	}
	if clone.Keyword != original.Keyword {
		t.Error("Clone Keyword mismatch")
	}
	if clone.LimitValue != original.LimitValue {
		t.Error("Clone LimitValue mismatch")
	}

	// Verify clone is independent
	clone.SelectFields[0] = "modified"
	if original.SelectFields[0] == "modified" {
		t.Error("Modifying clone affected original")
	}
}

func TestParseFilterSpec(t *testing.T) {
	tests := []struct {
		spec      string
		wantField string
		wantValue string
		wantErr   bool
	}{
		{"field,value", "field", "value", false},
		{"name,test value", "name", "test value", false},
		{"field,value,with,commas", "field", "value,with,commas", false},
		{"nocomma", "", "", true},
		{"", "", "", true},
	}

	for _, tt := range tests {
		t.Run(tt.spec, func(t *testing.T) {
			field, value, err := ParseFilterSpec(tt.spec)
			if (err != nil) != tt.wantErr {
				t.Errorf("ParseFilterSpec() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if field != tt.wantField {
				t.Errorf("field = %q, want %q", field, tt.wantField)
			}
			if value != tt.wantValue {
				t.Errorf("value = %q, want %q", value, tt.wantValue)
			}
		})
	}
}

func TestParseInFilterSpec(t *testing.T) {
	tests := []struct {
		spec       string
		wantField  string
		wantValues []string
		wantErr    bool
	}{
		{"field,a,b,c", "field", []string{"a", "b", "c"}, false},
		{"status,active", "status", []string{"active"}, false},
		{"nocomma", "", nil, true},
	}

	for _, tt := range tests {
		t.Run(tt.spec, func(t *testing.T) {
			field, values, err := ParseInFilterSpec(tt.spec)
			if (err != nil) != tt.wantErr {
				t.Errorf("ParseInFilterSpec() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if field != tt.wantField {
				t.Errorf("field = %q, want %q", field, tt.wantField)
			}
			if len(values) != len(tt.wantValues) {
				t.Errorf("len(values) = %d, want %d", len(values), len(tt.wantValues))
			}
		})
	}
}

func TestQuery_Cursor(t *testing.T) {
	q := NewQuery().Cursor("*")

	if q.CursorMark != "*" {
		t.Errorf("CursorMark = %q, want %q", q.CursorMark, "*")
	}

	// Test with actual cursor value
	q2 := NewQuery().Cursor("AoEoODMzMzIuMTI=")
	if q2.CursorMark != "AoEoODMzMzIuMTI=" {
		t.Errorf("CursorMark = %q, want %q", q2.CursorMark, "AoEoODMzMzIuMTI=")
	}
}

func TestQuery_Build_WithCursor(t *testing.T) {
	// The mark is percent-encoded: the API decodes the request body, and a
	// base64 mark can contain +, / and =. %2A and * are accepted alike.
	tests := []struct {
		name  string
		query *Query
		want  string
	}{
		{
			name:  "cursor only",
			query: NewQuery().Cursor("*"),
			want:  "cursor(%2A)",
		},
		{
			name:  "cursor with base64 value",
			query: NewQuery().Cursor("AoEoODMzMzIuMTI="),
			want:  "cursor(AoEoODMzMzIuMTI%3D)",
		},
		{
			name: "complete query with cursor",
			query: NewQuery().
				Select("genome_id", "genome_name").
				Eq("genome_id", "83332.12").
				Cursor("*").
				Limit(100),
			want: "select(genome_id,genome_name)&eq(genome_id,%2283332.12%22)&cursor(%2A)",
		},
		{
			name: "cursor with sort",
			query: NewQuery().
				Eq("genus", "Mycobacterium").
				Sort("genome_id", false).
				Cursor("*"),
			want: "eq(genus,%22Mycobacterium%22)&sort(+genome_id)&cursor(%2A)",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.query.Build()
			if got != tt.want {
				t.Errorf("Build() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestQuery_Clone_WithCursor(t *testing.T) {
	original := NewQuery().
		Select("field1").
		Eq("name", "value").
		Cursor("AoEoODMzMzIuMTI=")

	clone := original.Clone()

	// Verify cursor is cloned
	if clone.CursorMark != original.CursorMark {
		t.Errorf("Clone CursorMark = %q, want %q", clone.CursorMark, original.CursorMark)
	}

	// Verify clone is independent
	clone.CursorMark = "different"
	if original.CursorMark == "different" {
		t.Error("Modifying clone cursor affected original")
	}
}

// Values must reach the API quoted (RQL_VALUES.md rule A1). An unquoted
// multi-word value is not an error: the API splits it into one term per word
// and ANDs them, so it silently matches the wrong rows. That is how
// --eq "superclass,Stress Response, Defense, Virulence" returned an empty
// result set.
func TestQuery_Build_QuotesValues(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  string
	}{
		{
			name:  "space is quoted",
			value: "Stress Response",
			want:  "eq(subclass,%22Stress%20Response%22)",
		},
		{
			name:  "embedded commas ride inside the quotes",
			value: "Stress Response, Defense, Virulence",
			want:  "eq(subclass,%22Stress%20Response%2C%20Defense%2C%20Virulence%22)",
		},
		{
			// Rule A1 quotes single words too. It changes nothing today, but
			// keeps one code path so a field whose data later grows a space
			// does not quietly start over-matching.
			name:  "single token is quoted too",
			value: "Metabolism",
			want:  "eq(subclass,%22Metabolism%22)",
		},
		{
			// There is no "looks already quoted, leave it alone" case: a
			// double quote in the value is data and is encoded as such.
			// Inspecting the value to decide how to encode it is the guess
			// that rule A5 warns against. (Such a value does not survive the
			// round trip today -- defect D3 -- but that is the API's bug, not
			// a reason for the client to send something else.)
			name:  "a double quote in the value is encoded, not honoured",
			value: `"Stress Response"`,
			want:  "eq(subclass,%22%22Stress%20Response%22%22)",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := NewQuery().Eq("subclass", tt.value).Build()
			if got != tt.want {
				t.Errorf("Build() = %q, want %q", got, tt.want)
			}
		})
	}
}

// Rule A5: a wildcard pattern is a different kind of value from a literal
// and is chosen by the caller, never guessed from the contents. Quoting a
// pattern destroys it -- eq(gene,*) drops from 3381 rows to 0 and
// eq(feature_type,*RNA) from 98 to 0 -- while treating a literal asterisk as
// a wildcard silently changes what was asked for, and real data has them
// ("Proposed precorrin-5* (C1)-methyltransferase" is a product name).
func TestQuery_Build_PatternsAreNotQuoted(t *testing.T) {
	tests := []struct {
		name string
		got  string
		want string
	}{
		{
			name: "bare wildcard as a pattern",
			got:  NewQuery().EqPattern("gene", "*").Build(),
			want: "eq(gene,%2A)",
		},
		{
			name: "leading wildcard as a pattern",
			got:  NewQuery().EqPattern("feature_type", "*RNA").Build(),
			want: "eq(feature_type,%2ARNA)",
		},
		{
			name: "single-char wildcard as a pattern",
			got:  NewQuery().EqPattern("feature_type", "?RNA").Build(),
			want: "eq(feature_type,%3FRNA)",
		},
		{
			name: "punctuation in a pattern is still encoded",
			got:  NewQuery().EqPattern("feature_id", "PATRIC.83332.12.NC_000962.CDS.1*").Build(),
			want: "eq(feature_id,PATRIC.83332.12.NC_000962.CDS.1%2A)",
		},
		{
			// The same text as a literal: quoted, so the asterisk matches
			// literally rather than acting as a wildcard.
			name: "an asterisk in a literal stays a literal",
			got:  NewQuery().Eq("product", "Proposed precorrin-5* (C1)-methyltransferase").Build(),
			want: "eq(product,%22Proposed%20precorrin-5%2A%20%28C1%29-methyltransferase%22)",
		},
		{
			name: "ne takes a pattern too",
			got:  NewQuery().NePattern("feature_type", "*RNA").Build(),
			want: "ne(feature_type,%2ARNA)",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.got != tt.want {
				t.Errorf("Build() = %q, want %q", tt.got, tt.want)
			}
		})
	}
}

// A list may mix the two kinds (RQL_VALUES.md rule A3 / 6.9).
func TestQuery_Build_InListMixesLiteralsAndPatterns(t *testing.T) {
	got := NewQuery().InValues("feature_type", Pat("*RNA"), Lit("CDS")).Build()
	want := "in(feature_type,(%2ARNA,%22CDS%22))"
	if got != want {
		t.Errorf("Build() = %q, want %q", got, want)
	}
}

// Rule A3: a list is built from encoded values; the list's own commas and
// parentheses are RQL syntax and stay bare.
func TestQuery_Build_InListQuotesEachValue(t *testing.T) {
	got := NewQuery().In("segment", "M; medium", "S RNA").Build()
	want := "in(segment,(%22M%3B%20medium%22,%22S%20RNA%22))"
	if got != want {
		t.Errorf("Build() = %q, want %q", got, want)
	}
}
