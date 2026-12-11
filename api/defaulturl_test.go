package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// The default endpoint is a deliberate choice, not an incidental constant:
// alpha has the RQL value-encoding fixes (RQL_VALUES.md D1/D2/D3) that www
// does not, and on www a value containing parentheses, an apostrophe, "&",
// "!" or "%" is a hard 400. Pin it so a change has to be made on purpose.
func TestDefaultBaseURLIsAlpha(t *testing.T) {
	const want = "https://alpha.bv-brc.org/api"
	if DefaultBaseURL != want {
		t.Errorf("DefaultBaseURL = %q, want %q", DefaultBaseURL, want)
	}
}

// A client built with no options must actually use it -- the constant being
// right is no use if NewClient does not read it.
func TestNewClientUsesTheDefaultBaseURL(t *testing.T) {
	if got := NewClient().BaseURL; got != DefaultBaseURL {
		t.Errorf("NewClient().BaseURL = %q, want %q", got, DefaultBaseURL)
	}
}

// WithBaseURL (and so --api-url) still wins, which is the escape hatch for
// anyone who needs production.
func TestWithBaseURLOverridesTheDefault(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Range", "items 0-0/0")
		_, _ = w.Write([]byte("[]"))
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL))
	if c.BaseURL != srv.URL {
		t.Fatalf("BaseURL = %q, want %q", c.BaseURL, srv.URL)
	}
	if strings.Contains(c.BaseURL, "bv-brc.org") {
		t.Errorf("override did not take effect: %q", c.BaseURL)
	}
}
