package libsqlhandler

import (
	"encoding/json"
	"testing"
)

// Text skips encoding/json when nothing needs escaping; both must agree.
func FuzzAppendText(f *testing.F) {
	for _, s := range []string{"", "plain text ~\x7f", `quo"te`, `back\slash`, "<a>&amp;", "\n\x00\x1f", "héllo", "\u2028", "\xff"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		enc, _ := json.Marshal(s)
		want := `{"type":"text","value":` + string(enc) + `}`
		if got := string(appendText(nil, s)); got != want {
			t.Fatalf("got %s, want %s", got, want)
		}
	})
}
