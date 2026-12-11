package main

import "testing"

// cleanValue is a port of Perl P3Utils::clean_value, minus its quoting:
// query.Eq quotes every literal, so adding quotes here would make them part
// of the role text. The parenthesis handling
// is not cosmetic: the API rejects a parenthesis in an eq() value with HTTP
// 400 no matter how it is encoded (raw, %28, backslash-escaped and
// double-encoded were all measured as 400), because the RQL layer decodes
// parens and parses them structurally before the value is ever quoted.
// Replacing them with spaces, as Perl does, is the only form that returns rows.
func TestCleanValue(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "spaces are preserved; query.Eq does the quoting",
			in:   "DnaJ-like protein DjlA",
			want: "DnaJ-like protein DjlA",
		},
		{
			name: "EC parens become spaces, then collapse",
			in:   "Histidine ammonia-lyase (EC 4.3.1.3)",
			want: "Histidine ammonia-lyase EC 4.3.1.3",
		},
		{
			name: "single token is left bare",
			in:   "Transporter",
			want: "Transporter",
		},
		{
			name: "runs of whitespace collapse and ends are trimmed",
			in:   "  Alpha   beta  ",
			want: "Alpha beta",
		},
		{
			// Perl's s/'// has no /g, so only the first apostrophe goes.
			name: "only the first apostrophe is dropped",
			in:   "5'-3' exonuclease",
			want: "5-3' exonuclease",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := cleanValue(tt.in); got != tt.want {
				t.Errorf("cleanValue(%q) = %q, want %q", tt.in, got, tt.want)
			}
		})
	}
}
