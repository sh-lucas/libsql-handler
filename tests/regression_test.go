package tests

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	libsqlhandler "github.com/sh-lucas/libsql-handler"
)

// Regressions found in review; each test failed before its fix.

// An expired session with an open transaction used to be reported once: a
// second request with the same old cookie got a fresh session and its
// writes were autocommitted outside the lost transaction.
func TestLostSessionRejectsEveryRequestWithItsCookie(t *testing.T) {
	e := newEnv(t, 0, libsqlhandler.WithSessionTimeout(50*time.Millisecond))
	a := e.client(true)
	a.mustExec("CREATE TABLE t (x)")
	a.mustExec("BEGIN", "INSERT INTO t VALUES (1)")
	u, _ := http.NewRequest(http.MethodPost, e.srv.URL, nil)
	cookie := a.http.Jar.Cookies(u.URL)[0]
	time.Sleep(200 * time.Millisecond)

	for i := range 2 {
		req, _ := http.NewRequest(http.MethodPost, e.srv.URL, strings.NewReader(`{"statements": ["INSERT INTO t VALUES (2)", "COMMIT"]}`))
		req.AddCookie(cookie)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusConflict {
			t.Fatalf("request %d with the lost cookie: got %d", i, resp.StatusCode)
		}
		if c := resp.Cookies(); len(c) != 1 || c[0].Name != "session" || c[0].MaxAge >= 0 {
			t.Fatalf("request %d: the 409 must clear the cookie, got %+v", i, c)
		}
	}
	if got := e.client(false).scalar("SELECT count(*) FROM t"); got != 0.0 {
		t.Fatalf("a request with the lost cookie ran, count = %v", got)
	}

	// A cookie-keeping client drops the cookie and starts over.
	status, _ := a.post(`{"statements": ["SELECT 1"]}`)
	if status != http.StatusConflict {
		t.Fatalf("got %d", status)
	}
	if got := a.scalar("SELECT 1"); got != 1.0 {
		t.Fatalf("fresh session: %v", got)
	}
}

// A request the server cannot decode is a 4xx, after which the client
// considers the stream gone; it used to keep its transaction open.
func TestHranaMalformedRequestClosesItsStream(t *testing.T) {
	e := newEnv(t, 1)
	s := e.stream()
	s.run(execSQL("CREATE TABLE t (x)"), execSQL("BEGIN"), execSQL("INSERT INTO t VALUES (1)"))

	status, body := postJSON(t, e.srv.URL, "/v3/pipeline", map[string]any{"baton": *s.baton, "requests": []any{map[string]any{"type": "nope"}}})
	if status != http.StatusBadRequest {
		t.Fatalf("got %d %s", status, body)
	}
	if got := e.stream().scalar("SELECT count(*) FROM t").String(); got != `integer:"0"` {
		t.Fatalf("transaction survived: %s", got)
	}
	if status, _ := s.raw(execSQL("COMMIT")); status != http.StatusBadRequest {
		t.Fatalf("baton must be invalid, got %d", status)
	}
}

const endless = "WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c) SELECT count(*) FROM c"

// A client that gives up mid-request never sees the next baton; its stream
// used to stay open with the transaction holding the write lock.
func TestHranaCanceledRequestReleasesItsStream(t *testing.T) {
	e := newEnv(t, 0)
	s := e.stream()
	s.run(execSQL("CREATE TABLE t (x)"), execSQL("BEGIN"), execSQL("INSERT INTO t VALUES (1)"))

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, e.srv.URL+"/v3/pipeline",
		strings.NewReader(`{"baton": "`+*s.baton+`", "requests": [{"type": "execute", "stmt": {"sql": "`+endless+`"}}]}`))
	if resp, err := http.DefaultClient.Do(req); err == nil {
		resp.Body.Close()
		t.Fatal("the endless query returned")
	}

	// The write lock must come back promptly, with the transaction rolled back.
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, err := e.db.Exec("INSERT INTO t VALUES (2)")
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("write lock still held: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	var n int
	if err := e.db.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil || n != 1 {
		t.Fatalf("count = %d, err = %v (want only the outside row)", n, err)
	}
}

// The cursor header used to sit in a buffer until a slow step finished.
func TestHranaCursorSendsHeaderBeforeSlowStep(t *testing.T) {
	e := newEnv(t, 0)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, e.srv.URL+"/v3/cursor",
		strings.NewReader(`{"baton": null, "batch": {"steps": [{"stmt": {"sql": "SELECT 1"}}, {"stmt": {"sql": "`+endless+`"}}]}}`))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	lines := make(chan string, 8)
	go func() {
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			lines <- sc.Text()
		}
		close(lines)
	}()
	for _, want := range []string{`"baton":`, `"step_begin"`, `"row"`, `"step_end"`} {
		select {
		case line := <-lines:
			if !strings.Contains(line, want) {
				t.Fatalf("got %s, want %s", line, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("no %s line while a later step runs", want)
		}
	}
}

// Close used to wait for requests still uploading their body.
func TestCloseDoesNotWaitForSlowRequestBodies(t *testing.T) {
	e := newEnv(t, 0)
	for _, path := range []string{"/", "/v3/pipeline", "/v3/cursor"} {
		pr, pw := io.Pipe()
		defer pw.Close()
		go func() {
			resp, err := http.Post(e.srv.URL+path, "application/json", pr)
			if err == nil {
				resp.Body.Close()
			}
		}()
		if _, err := pw.Write([]byte(`{"baton": null, `)); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(100 * time.Millisecond) // let the handlers start reading

	closed := make(chan struct{})
	go func() { e.h.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("Close is waiting on unfinished request bodies")
	}
}

// Probing autocommit runs BEGIN/ROLLBACK, and ending a transaction resets
// PRAGMA defer_foreign_keys; the probe must not change it.
func TestAutocommitProbeKeepsDeferForeignKeys(t *testing.T) {
	e := newEnv(t, 0)
	s := e.stream()
	res := s.run(
		map[string]any{"type": "sequence", "sql": "PRAGMA defer_foreign_keys = ON"},
		map[string]any{"type": "get_autocommit"},
		batchReq(step(stmt("SELECT 1"), map[string]any{"type": "is_autocommit"})),
		execSQL("PRAGMA defer_foreign_keys"),
	)
	if got := row(execResult(t, res[3]).Rows[0]); got != `integer:"1"` {
		t.Fatalf("defer_foreign_keys = %s", got)
	}
}

// The origin check used to run after reading the body: a hostile page could
// make the server buffer an arbitrary upload before getting its 403. Raw TCP,
// since http.Client waits for its own upload.
func TestCrossOriginRejectedBeforeReadingBody(t *testing.T) {
	e := newEnv(t, 0)
	for _, path := range []string{"/", "/v3/pipeline", "/v3/cursor"} {
		conn, err := net.Dial("tcp", strings.TrimPrefix(e.srv.URL, "http://"))
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: x\r\nSec-Fetch-Site: cross-site\r\nContent-Type: application/json\r\nContent-Length: 1000000\r\n\r\n{\"baton\": null, ", path)
		conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		status, err := bufio.NewReader(conn).ReadString('\n')
		if err != nil || !strings.Contains(status, "403") {
			t.Errorf("%s: got %q, %v (the server is waiting on the body?)", path, status, err)
		}
	}
}

// A CTE named like a verb made a SELECT report the previous statement's
// changes() and last_insert_rowid as its own.
func TestHranaCTENamedLikeVerb(t *testing.T) {
	e := newEnv(t, 0)
	s := e.stream()
	s.run(execSQL("CREATE TABLE t (x)"), execSQL("INSERT INTO t VALUES (1), (2)"))
	r := s.exec("WITH replace AS (SELECT 1) SELECT * FROM replace")
	if r.AffectedRowCount != 0 || r.LastInsertRowid != nil {
		t.Fatalf("SELECT reported affected=%d rowid=%v", r.AffectedRowCount, r.LastInsertRowid)
	}
}

// The WAL checkpoint used to run with the DSN's busy timeout, waiting for open
// read transactions while holding the write lock: one idle reader (DBeaver in
// manual commit) made every other client's writes fail with SQLITE_BUSY.
func TestCheckpointDoesNotBlockWriters(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	e := newEnvDSN(t, "file:"+path+"?_pragma=busy_timeout(10000)", 0)
	writer, reader := e.client(true), e.client(true)
	writer.mustExec("CREATE TABLE t (x)")
	reader.mustExec("BEGIN", "SELECT * FROM t")
	for range 2 {
		writer.mustExec("INSERT INTO t VALUES (1)")
		time.Sleep(1200 * time.Millisecond) // the checkpoint starts after 1 s of silence
		start := time.Now()
		writer.mustExec("INSERT INTO t VALUES (2)")
		if d := time.Since(start); d > time.Second {
			t.Fatalf("a write waited %v for the checkpoint", d)
		}
	}

	// Without readers it still empties the WAL, and the pool's own connections
	// keep their timeout.
	reader.mustExec("COMMIT")
	deadline := time.Now().Add(10 * time.Second)
	for {
		if fi, err := os.Stat(path + "-wal"); err == nil && fi.Size() == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the WAL was never truncated")
		}
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond) // let the checkpoint return its connection
	var timeout int
	if err := e.db.QueryRow("PRAGMA busy_timeout").Scan(&timeout); err != nil || timeout != 10000 {
		t.Fatalf("busy_timeout = %d, err = %v", timeout, err)
	}
}

// A one-shot stream used to close the only open connection, so SQLite
// checkpointed and deleted the WAL on every request.
func TestOneShotStreamsKeepTheWALOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	e := newEnvDSN(t, path, 0)
	for i := range 5 {
		e.stream().run(execSQL("CREATE TABLE IF NOT EXISTS t (x)"), execSQL("INSERT INTO t VALUES (1)"), closeReq)
		if _, err := os.Stat(path + "-wal"); err != nil {
			t.Fatalf("after request %d: %v", i, err)
		}
	}
	if stats := e.db.Stats(); stats.InUse > 1 || stats.OpenConnections > 2 { // the checkpoint may be running
		t.Fatalf("connections leaked: %+v", stats)
	}
}

// A v1 client that gives up on its first request never got the session
// cookie, so the transaction it opened held the write lock until the timeout.
func TestV1CanceledFirstRequestReleasesItsSession(t *testing.T) {
	e := newEnv(t, 0)
	e.client(true).mustExec("CREATE TABLE t (x)")
	body := `{"statements": ["BEGIN IMMEDIATE", "INSERT INTO t VALUES (1)", "` + endless + `"]}`
	for range 2 {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, e.srv.URL, strings.NewReader(body))
		if resp, err := http.DefaultClient.Do(req); err == nil {
			resp.Body.Close()
			t.Fatal("the endless query returned")
		}
		// Waits up to busy_timeout (5 s) for the lock.
		if res := e.client(false).exec("INSERT INTO t VALUES (2)")[0]; res.Error != "" {
			t.Fatalf("write lock still held: %s", res.Error)
		}
	}
	if n := e.client(false).scalar("SELECT count(*) FROM t"); n != 2.0 {
		t.Fatalf("count = %v (want only the outside rows)", n)
	}
}

// With a timeout middleware around the handler the client is still there to read
// the response: it must not look like success, nor carry the dead session's cookie.
func TestV1TimedOutFirstRequestReportsTheRollback(t *testing.T) {
	e := newEnv(t, 0)
	e.client(true).mustExec("CREATE TABLE t (x)")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 200*time.Millisecond)
		defer cancel()
		e.h.ServeHTTP(w, r.WithContext(ctx))
	}))
	defer srv.Close()
	jar, _ := cookiejar.New(nil)
	post := func(body string) int {
		resp, err := (&http.Client{Jar: jar}).Post(srv.URL, "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if code := post(`{"statements": ["BEGIN IMMEDIATE", "INSERT INTO t VALUES (1)", "` + endless + `"]}`); code != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503: the transaction was rolled back", code)
	}
	u, _ := url.Parse(srv.URL)
	if c := jar.Cookies(u); len(c) != 0 {
		t.Errorf("the client kept the cookie of a dead session: %v", c)
	}
	if n := e.client(false).scalar("SELECT count(*) FROM t"); n != 0.0 {
		t.Errorf("count = %v, want 0", n)
	}
	// Nothing to lose without a transaction: the results and the session stay.
	if code := post(`{"statements": ["INSERT INTO t VALUES (2)", "` + endless + `"]}`); code != http.StatusOK {
		t.Errorf("status without a transaction = %d, want 200", code)
	}
	if c := jar.Cookies(u); len(c) != 1 {
		t.Errorf("session cookie missing: %v", c)
	}
}

// A disconnect goes unnoticed until the body is drained, and the end of a
// chunked body may come after the JSON, in its own packet.
func TestV1NoticesDisconnectAfterChunkedBody(t *testing.T) {
	e := newEnv(t, 0)
	e.client(true).mustExec("CREATE TABLE t (x)")
	conn, err := net.Dial("tcp", strings.TrimPrefix(e.srv.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	body := `{"statements": ["BEGIN IMMEDIATE", "` + endless + `"]}`
	fmt.Fprintf(conn, "POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n%x\r\n%s\r\n", len(body), body)
	time.Sleep(100 * time.Millisecond)
	io.WriteString(conn, "0\r\n\r\n")
	time.Sleep(100 * time.Millisecond) // let the query start
	conn.Close()
	if res := e.client(false).exec("INSERT INTO t VALUES (2)")[0]; res.Error != "" {
		e.h.Close() // interrupts the query, which the cleanup would wait for
		t.Fatalf("write lock still held: %s", res.Error)
	}
}

// Close used to hang on a client that stopped reading its response.
func TestCloseDoesNotWaitForStuckReaders(t *testing.T) {
	const query = "SELECT hex(zeroblob(20000000)) AS x" // too big for the socket buffers
	for path, body := range map[string]string{
		"/":            `{"statements": ["` + query + `"]}`,
		"/v3/pipeline": `{"requests": [{"type": "execute", "stmt": {"sql": "` + query + `"}}]}`,
		"/v3/cursor":   `{"batch": {"steps": [{"stmt": {"sql": "` + query + `"}}]}}`,
	} {
		t.Run(path, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t, 0)
			conn, err := net.Dial("tcp", strings.TrimPrefix(e.srv.URL, "http://"))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: x\r\nContent-Length: %d\r\n\r\n%s", path, len(body), body)
			// Once part of the value arrives, the handler is stuck writing the rest.
			for seen := ""; !strings.Contains(seen, "000000"); {
				buf := make([]byte, 1024)
				n, err := conn.Read(buf)
				if err != nil {
					t.Fatal(err)
				}
				seen += string(buf[:n])
			}

			closed := make(chan struct{})
			go func() { e.h.Close(); close(closed) }()
			select {
			case <-closed:
			case <-time.After(10 * time.Second):
				t.Fatal("Close is waiting on a client that does not read")
			}
		})
	}
}
