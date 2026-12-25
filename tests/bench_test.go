package tests

import (
	"bufio"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
)

// Benchmarks go through HTTP, like clients do: `go test -bench . -run XXX ./tests`.

func benchPost(b *testing.B, url, body string) {
	b.Helper()
	resp, err := http.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		b.Fatal(err)
	}
	defer resp.Body.Close()
	n, err := io.Copy(io.Discard, resp.Body)
	if err != nil || resp.StatusCode != http.StatusOK {
		b.Fatalf("status %d, %v", resp.StatusCode, err)
	}
	b.SetBytes(n)
}

// What @libsql/client sends for client.execute(): a stream per statement.
func BenchmarkOneShotSelect(b *testing.B) {
	e := newEnv(b, 100)
	e.stream().run(execSQL("CREATE TABLE t (x)"), closeReq)
	b.ReportAllocs()
	for b.Loop() {
		benchPost(b, e.srv.URL+"/v3/pipeline", `{"requests":[{"type":"execute","stmt":{"sql":"SELECT 1"}},{"type":"close"}]}`)
	}
}

func BenchmarkOneShotInsert(b *testing.B) {
	e := newEnv(b, 100)
	e.stream().run(execSQL("CREATE TABLE t (x)"), closeReq)
	b.ReportAllocs()
	for b.Loop() {
		benchPost(b, e.srv.URL+"/v3/pipeline", `{"requests":[{"type":"execute","stmt":{"sql":"INSERT INTO t VALUES (1)"}},{"type":"close"}]}`)
	}
}

const benchRows = `WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 10000) ` +
	`SELECT i, i * 1.5, 'some text value ' || i, NULL, x'00010203' FROM c`

func BenchmarkPipelineRows(b *testing.B) {
	e := newEnv(b, 100)
	b.ReportAllocs()
	for b.Loop() {
		benchPost(b, e.srv.URL+"/v3/pipeline", `{"requests":[{"type":"execute","stmt":{"sql":"`+benchRows+`"}},{"type":"close"}]}`)
	}
}

func BenchmarkCursorRows(b *testing.B) {
	e := newEnv(b, 100)
	body := `{"batch":{"steps":[{"stmt":{"sql":"` + benchRows + `"}}]}}`
	b.ReportAllocs()
	for b.Loop() {
		resp, err := http.Post(e.srv.URL+"/v3/cursor", "application/json", strings.NewReader(body))
		if err != nil {
			b.Fatal(err)
		}
		var head struct{ Baton *string }
		r := bufio.NewReader(resp.Body)
		line, _ := r.ReadBytes('\n')
		if err := json.Unmarshal(line, &head); err != nil {
			b.Fatal(err)
		}
		n, _ := io.Copy(io.Discard, r)
		resp.Body.Close()
		b.SetBytes(n)
		(&hstream{t: b, url: e.srv.URL, path: "/v3/pipeline", baton: head.Baton}).run(closeReq)
	}
}

func BenchmarkV1Rows(b *testing.B) {
	e := newEnv(b, 100)
	b.ReportAllocs()
	for b.Loop() {
		benchPost(b, e.srv.URL, `{"statements":["`+benchRows+`"]}`)
	}
}

func BenchmarkPipelineBulkArgs(b *testing.B) {
	e := newEnv(b, 100)
	e.stream().run(execSQL("CREATE TABLE t (a, b, c)"), closeReq)
	step := `{"stmt":{"sql":"INSERT INTO t VALUES (?, ?, ?)","args":[{"type":"integer","value":"123"},{"type":"text","value":"some text value"},{"type":"float","value":1.5}]}}`
	body := `{"requests":[{"type":"batch","batch":{"steps":[{"stmt":{"sql":"BEGIN"}}` + strings.Repeat(","+step, 1000) + `,{"stmt":{"sql":"COMMIT"}}]}},{"type":"close"}]}`
	b.ReportAllocs()
	for b.Loop() {
		benchPost(b, e.srv.URL+"/v3/pipeline", body)
	}
}
