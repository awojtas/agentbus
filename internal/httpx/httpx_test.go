package httpx

import (
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/awojtas/agentbus/v3/wire"
)

// refusal reads the wire.Error a handler answered with, failing unless its status is want.
func refusal(t *testing.T, rec *httptest.ResponseRecorder, want int) wire.Error {
	t.Helper()
	if rec.Code != want {
		t.Fatalf("status = %d, want %d; body %s", rec.Code, want, rec.Body)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q", ct)
	}
	var e wire.Error
	if err := json.Unmarshal(rec.Body.Bytes(), &e); err != nil {
		t.Fatalf("body %q isn't a wire.Error: %v", rec.Body, err)
	}
	return e
}

// bodyCap is the 1 MiB bound on a request body, written out rather than read from maxBody so that
// raising the cap fails a test too.
const bodyCap = 1 << 20

type message struct {
	Text string `json:"text"`
}

func decode(body string) (*httptest.ResponseRecorder, message, bool) {
	rec := httptest.NewRecorder()
	var m message
	ok := Decode(rec, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body)), &m)
	return rec, m, ok
}

// bodyOf is a valid message body exactly n bytes long.
func bodyOf(t *testing.T, n int) string {
	t.Helper()
	const frame = len(`{"text":""}`)
	if n < frame {
		t.Fatalf("a body is at least %d bytes", frame)
	}
	return `{"text":"` + strings.Repeat("a", n-frame) + `"}`
}

func TestDecodeAcceptsABodyAtTheCap(t *testing.T) {
	rec, m, ok := decode(bodyOf(t, bodyCap))
	if !ok {
		t.Fatalf("a body of exactly the cap was refused: %d %s", rec.Code, rec.Body)
	}
	if len(m.Text) != bodyCap-len(`{"text":""}`) {
		t.Errorf("decoded %d bytes of text", len(m.Text))
	}
}

func TestDecodeRefusesABodyOverTheCap(t *testing.T) {
	rec, _, ok := decode(bodyOf(t, bodyCap+1))
	if ok {
		t.Fatal("a body one byte over the cap was accepted")
	}
	if e := refusal(t, rec, http.StatusRequestEntityTooLarge); e.Code != wire.ErrTooLarge {
		t.Errorf("code = %q, want %q", e.Code, wire.ErrTooLarge)
	}
}

func TestDecodeRefusesMalformedBodies(t *testing.T) {
	for name, body := range map[string]string{
		"unknown field":  `{"text":"hi","priority":1}`,
		"malformed JSON": `{"text":`,
		"wrong type":     `{"text":1}`,
		"trailing value": `{"text":"hi"}{"text":"again"}`,
		"trailing junk":  `{"text":"hi"} x`,
		"empty body":     ``,
	} {
		t.Run(name, func(t *testing.T) {
			rec, _, ok := decode(body)
			if ok {
				t.Fatalf("%q was accepted", body)
			}
			if e := refusal(t, rec, http.StatusBadRequest); e.Code != wire.ErrBadRequest {
				t.Errorf("code = %q, want %q", e.Code, wire.ErrBadRequest)
			}
		})
	}
}

func TestDecodeAcceptsAValidBody(t *testing.T) {
	for _, body := range []string{`{"text":"hi"}`, " {\"text\":\"hi\"}\n"} {
		rec, m, ok := decode(body)
		if !ok {
			t.Fatalf("%q was refused: %d %s", body, rec.Code, rec.Body)
		}
		if m.Text != "hi" {
			t.Errorf("%q decoded to %+v", body, m)
		}
		if rec.Body.Len() != 0 {
			t.Errorf("%q: Decode wrote %q on success", body, rec.Body)
		}
	}
}

func protocolRequest(t *testing.T, version string, set bool) (rec *httptest.ResponseRecorder, ran bool) {
	t.Helper()
	h := Protocol(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ran = true
		w.WriteHeader(http.StatusNoContent)
	}))
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	if set {
		r.Header.Set(wire.ProtocolHeader, version)
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, r)
	return rec, ran
}

func ourVersion(t *testing.T) (maj, min int) {
	t.Helper()
	a, b, _ := strings.Cut(wire.ProtocolVersion, ".")
	maj, err1 := strconv.Atoi(a)
	min, err2 := strconv.Atoi(b)
	if err1 != nil || err2 != nil {
		t.Fatalf("wire.ProtocolVersion %q isn't major.minor", wire.ProtocolVersion)
	}
	return maj, min
}

func TestProtocolRefusesAnIncompatibleVersion(t *testing.T) {
	maj, min := ourVersion(t)
	cases := map[string]struct {
		version string
		set     bool
	}{
		"missing":         {"", false},
		"empty":           {"", true},
		"1.0":             {"1.0", true},
		"garbage":         {"latest", true},
		"older major":     {fmt.Sprintf("%d.%d", maj-1, min), true},
		"newer major":     {fmt.Sprintf("%d.%d", maj+1, min), true},
		"newer minor":     {fmt.Sprintf("%d.%d", maj, min+1), true},
		"two minors back": {fmt.Sprintf("%d.%d", maj, min-2), true},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			rec, ran := protocolRequest(t, c.version, c.set)
			if ran {
				t.Fatal("the handler ran")
			}
			e := refusal(t, rec, http.StatusBadRequest)
			if e.Code != wire.ErrProtocol {
				t.Errorf("code = %q, want %q", e.Code, wire.ErrProtocol)
			}
			if !strings.Contains(e.Message, wire.ProtocolVersion) {
				t.Errorf("message %q doesn't name %s, the version this end speaks", e.Message, wire.ProtocolVersion)
			}
		})
	}
}

func TestProtocolPassesACompatibleVersion(t *testing.T) {
	maj, min := ourVersion(t)
	versions := []string{wire.ProtocolVersion}
	if min > 0 {
		versions = append(versions, fmt.Sprintf("%d.%d", maj, min-1))
	}
	for _, v := range versions {
		rec, ran := protocolRequest(t, v, true)
		if !ran || rec.Code != http.StatusNoContent {
			t.Errorf("%s: handler ran %v, status %d", v, ran, rec.Code)
		}
	}
}

func TestErrorKeepsAWireErrorsCode(t *testing.T) {
	e := &wire.Error{Code: wire.ErrUnknownTo, Message: "no session is titled x"}
	for name, err := range map[string]error{
		"bare":    e,
		"wrapped": fmt.Errorf("sending: %w", e),
	} {
		t.Run(name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			Error(rec, err)
			got := refusal(t, rec, http.StatusNotFound)
			if got.Code != e.Code || got.Message != e.Message {
				t.Errorf("answered %+v, want %+v", got, *e)
			}
		})
	}
}

func TestErrorHidesAnInternalErrorsDetail(t *testing.T) {
	const detail = "open /var/lib/agentbus/broker.db: permission denied"
	rec := httptest.NewRecorder()
	Error(rec, errors.New(detail))
	if e := refusal(t, rec, http.StatusInternalServerError); e.Code != wire.ErrInternal {
		t.Errorf("code = %q, want %q", e.Code, wire.ErrInternal)
	}
	if strings.Contains(rec.Body.String(), "permission denied") {
		t.Errorf("the answer leaks the error's detail: %s", rec.Body)
	}
}

func TestStatuses(t *testing.T) {
	for c, want := range map[wire.ErrorCode]int{
		wire.ErrBadRequest:    http.StatusBadRequest,
		wire.ErrProtocol:      http.StatusBadRequest,
		wire.ErrSelf:          http.StatusBadRequest,
		wire.ErrUnauthorized:  http.StatusUnauthorized,
		wire.ErrUnknownSender: http.StatusForbidden,
		wire.ErrUnknownTo:     http.StatusNotFound,
		wire.ErrUnknownThread: http.StatusNotFound,
		wire.ErrNotFound:      http.StatusNotFound,
		wire.ErrAmbiguous:     http.StatusConflict,
		wire.ErrThreadTurns:   http.StatusConflict,
		wire.ErrTooLarge:      http.StatusRequestEntityTooLarge,
		wire.ErrQueueFull:     http.StatusTooManyRequests,
		wire.ErrSenderRate:    http.StatusTooManyRequests,
		wire.ErrPairRate:      http.StatusTooManyRequests,
		wire.ErrUnsupported:   http.StatusNotImplemented,
		wire.ErrInternal:      http.StatusInternalServerError,
	} {
		if got := Status(c); got != want {
			t.Errorf("Status(%s) = %d, want %d", c, got, want)
		}
	}
}

// errorCodes is every wire.ErrorCode constant the wire package declares. The package keeps no list
// of them, so it is read from the source: a code added there is seen here without anyone
// remembering to add it.
func errorCodes(t *testing.T) map[string]wire.ErrorCode {
	t.Helper()
	dir := filepath.Join("..", "..", "wire")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	codes := map[string]wire.ErrorCode{}
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range f.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok || gen.Tok != token.CONST {
				continue
			}
			for _, spec := range gen.Specs {
				vs := spec.(*ast.ValueSpec)
				if typ, ok := vs.Type.(*ast.Ident); !ok || typ.Name != "ErrorCode" {
					continue
				}
				for i, id := range vs.Names {
					lit, ok := vs.Values[i].(*ast.BasicLit)
					if !ok || lit.Kind != token.STRING {
						t.Fatalf("wire.%s isn't a string literal; teach errorCodes to read it", id.Name)
					}
					v, _ := strconv.Unquote(lit.Value)
					codes[id.Name] = wire.ErrorCode(v)
				}
			}
		}
	}
	return codes
}

func TestEveryErrorCodeHasAStatus(t *testing.T) {
	codes := errorCodes(t)
	if codes["ErrBadRequest"] != wire.ErrBadRequest || codes["ErrInternal"] != wire.ErrInternal {
		t.Fatalf("read %v from the wire package; the reader has missed the codes", codes)
	}
	for name, c := range codes {
		if c == wire.ErrInternal {
			continue
		}
		if Status(c) == http.StatusInternalServerError {
			t.Errorf("wire.%s (%q) has no case in Status, so it is answered as a 500", name, c)
		}
	}
}

func TestSpeaksReadsProtocolsRefusal(t *testing.T) {
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Header.Set(wire.ProtocolHeader, "1.0")
	Protocol(http.NotFoundHandler()).ServeHTTP(w, r)
	var e wire.Error
	if err := json.Unmarshal(w.Body.Bytes(), &e); err != nil || Speaks(e.Message) != wire.ProtocolVersion {
		t.Errorf("Speaks(%q) = %q, want %q", e.Message, Speaks(e.Message), wire.ProtocolVersion)
	}
	for _, msg := range []string{"", "bad token", "this end speaks ", "this end speaks x.y"} {
		if v := Speaks(msg); v != "" {
			t.Errorf("Speaks(%q) = %q, want none", msg, v)
		}
	}
}

func TestOlder(t *testing.T) {
	for _, tc := range []struct {
		a, b string
		want bool
	}{
		{"2.9", "2.10", true}, {"2.10", "2.9", false}, {"2.10", "2.10", false}, {"1.12", "2.0", true}, {"3.0", "2.10", false},
		{"", "2.10", false}, {"2.10", "", false}, {"x", "2.0", false},
	} {
		if got := Older(tc.a, tc.b); got != tc.want {
			t.Errorf("Older(%q, %q) = %v, want %v", tc.a, tc.b, got, tc.want)
		}
	}
}
