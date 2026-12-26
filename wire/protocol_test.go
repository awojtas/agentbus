package wire_test

import (
	"encoding/json"
	"flag"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/internal/httpx"
	"github.com/awojtas/agentbus/v3/wire"
)

// -update writes the samples. It never rewrites a protocol version's request samples once they
// exist: those record what a sender at that version may send, so changing a request means a new
// version, not new samples.
var update = flag.Bool("update", false, "write the samples in testdata")

// Every type a request body is decoded into, by the broker's or the daemon's API.
var requests = map[string]any{
	"Registration":      wire.Registration{},
	"SendRequest":       wire.SendRequest{},
	"InboxRequest":      wire.InboxRequest{},
	"Report":            wire.Report{},
	"Post":              wire.Post{},
	"Lookup":            wire.Lookup{},
	"WithdrawRequest":   wire.WithdrawRequest{},
	"Withdrawal":        wire.Withdrawal{},
	"StateUpdate":       wire.StateUpdate{},
	"DeliveryPoll":      wire.DeliveryPoll{},
	"DeliveryResult":    wire.DeliveryResult{},
	"PersonPost":        wire.PersonPost{},
	"PersonPostRequest": wire.PersonPostRequest{},
	"Mute":              wire.Mute{},
	"MuteRequest":       wire.MuteRequest{},
}

// Every type an answer is encoded from.
var answers = map[string]any{
	"Config":     wire.Config{},
	"Session":    wire.Session{},
	"Message":    wire.Message{},
	"Error":      wire.Error{},
	"Delivery":   wire.Delivery{},
	"ThreadPage": wire.ThreadPage{},
	"ThreadView": wire.ThreadView{},
	"Stats":      wire.Stats{},
}

// The rules in docs/embedding.md, under Wire protocol.
const (
	ruleNewField = "docs/embedding.md, Wire protocol: a new optional field in a request needs the next minor " +
		"protocol, and a new required field the next major. Bump wire.ProtocolVersion, then run " +
		"go test ./wire -update to record the new version's samples."
	ruleRemoved = "docs/embedding.md, Wire protocol: a field no longer needed in a request is kept, accepted and " +
		"ignored, until the next major protocol; a field whose type or meaning changed needs the next major."
)

func TestRequestFieldsNeedProtocolChange(t *testing.T) {
	dir := filepath.Join("testdata", "protocol", wire.ProtocolVersion)
	for name, v := range requests {
		path := filepath.Join(dir, name+".json")
		sample := marshalSample(t, v)
		recorded, err := os.ReadFile(path)
		if os.IsNotExist(err) && *update {
			write(t, path, sample)
			continue
		}
		if err != nil {
			t.Errorf("%s has no sample for protocol %s: run go test ./wire -update (%v)", name, wire.ProtocolVersion, err)
			continue
		}
		if added := missing(keys(t, sample), keys(t, recorded)); len(added) > 0 {
			t.Errorf("%s has fields protocol %s didn't: %s.\n%s", name, wire.ProtocolVersion,
				strings.Join(added, ", "), ruleNewField)
		}
	}
}

func TestOlderRequestsStillDecode(t *testing.T) {
	major, _, _ := strings.Cut(wire.ProtocolVersion, ".")
	versions, err := os.ReadDir(filepath.Join("testdata", "protocol"))
	if err != nil {
		t.Fatal(err)
	}
	for _, ver := range versions {
		// A new major is free to refuse what the last one sent.
		if m, _, _ := strings.Cut(ver.Name(), "."); m != major {
			continue
		}
		for name, v := range requests {
			path := filepath.Join("testdata", "protocol", ver.Name(), name+".json")
			body, err := os.ReadFile(path)
			if os.IsNotExist(err) {
				continue
			}
			if err != nil {
				t.Fatal(err)
			}
			if msg, ok := decodeStrictly(body, reflect.TypeOf(v)); !ok {
				t.Errorf("a protocol %s %s is refused: %s\n%s", ver.Name(), name, msg, ruleRemoved)
			}
		}
	}
}

func TestAnswerSamples(t *testing.T) {
	for name, v := range answers {
		path := filepath.Join("testdata", "answers", name+".json")
		sample := marshalSample(t, v)
		if *update {
			write(t, path, sample)
			continue
		}
		recorded, err := os.ReadFile(path)
		if err != nil {
			t.Errorf("%s has no sample: run go test ./wire -update (%v)", name, err)
			continue
		}
		now, was := keys(t, sample), keys(t, recorded)
		if added := missing(now, was); len(added) > 0 {
			t.Errorf("%s has new fields: %s. A new field in an answer needs no protocol change (docs/embedding.md, "+
				"Wire protocol): run go test ./wire -update.", name, strings.Join(added, ", "))
		}
		if removed := missing(was, now); len(removed) > 0 {
			t.Errorf("%s lost fields: %s. An older client reads a removed field as empty, a change of meaning that "+
				"needs the next major protocol (docs/embedding.md, Wire protocol); then run go test ./wire -update.",
				name, strings.Join(removed, ", "))
		}
	}
}

// decodeStrictly decodes body into a new value of type typ the way the servers decode a request.
func decodeStrictly(body []byte, typ reflect.Type) (string, bool) {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(string(body)))
	if httpx.Decode(rec, req, reflect.New(typ).Interface()) {
		return "", true
	}
	return strings.TrimSpace(rec.Body.String()), false
}

func marshalSample(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.MarshalIndent(sample(reflect.TypeOf(v)).Interface(), "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	return append(b, '\n')
}

// sample is a value of typ with every field set, so that omitempty fields show in its JSON.
func sample(typ reflect.Type) reflect.Value {
	v := reflect.New(typ).Elem()
	switch {
	case typ == reflect.TypeOf(time.Time{}):
		v.Set(reflect.ValueOf(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)))
		return v
	case typ == reflect.TypeOf(time.Duration(0)):
		v.SetInt(int64(time.Second))
		return v
	}
	switch typ.Kind() {
	case reflect.String:
		v.SetString(strings.ToLower(typ.Name()))
	case reflect.Int, reflect.Int64:
		v.SetInt(1)
	case reflect.Float64:
		v.SetFloat(1.5)
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Struct:
		for i := range typ.NumField() {
			if typ.Field(i).IsExported() {
				v.Field(i).Set(sample(typ.Field(i).Type))
			}
		}
	case reflect.Slice:
		v.Set(reflect.Append(v, sample(typ.Elem())))
	case reflect.Map:
		v.Set(reflect.MakeMap(typ))
		v.SetMapIndex(sample(typ.Key()), sample(typ.Elem()))
	case reflect.Pointer:
		v.Set(sample(typ.Elem()).Addr())
	default:
		panic("no sample for " + typ.String())
	}
	return v
}

// keys lists the dotted path of every object key in a JSON document, sorted.
func keys(t *testing.T, doc []byte) []string {
	t.Helper()
	var v any
	if err := json.Unmarshal(doc, &v); err != nil {
		t.Fatal(err)
	}
	var out []string
	var walk func(prefix string, v any)
	walk = func(prefix string, v any) {
		switch v := v.(type) {
		case map[string]any:
			for k, e := range v {
				p := k
				if prefix != "" {
					p = prefix + "." + k
				}
				out = append(out, p)
				walk(p, e)
			}
		case []any:
			for _, e := range v {
				walk(prefix+"[]", e)
			}
		}
	}
	walk("", v)
	slices.Sort(out)
	return out
}

// missing lists what is in a and not in b.
func missing(a, b []string) []string {
	var out []string
	for _, k := range a {
		if !slices.Contains(b, k) {
			out = append(out, k)
		}
	}
	return out
}

func write(t *testing.T, path string, b []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
}
