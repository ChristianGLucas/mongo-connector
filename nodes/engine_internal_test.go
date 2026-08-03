package nodes

import (
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"christiangeorgelucas/mongo-connector/axiom"
	gen "christiangeorgelucas/mongo-connector/gen"
)

// fakeSecrets is a minimal axiom.Secrets for resolveURI's internal tests —
// this file is `package nodes` (needs unexported resolveURI/decodeDocument/
// etc.), so it can't reuse nodes_test's testContext fake from
// helpers_test.go.
type fakeSecrets map[string]string

func (s fakeSecrets) Get(name string) (string, bool) { v, ok := s[name]; return v, ok }

// fakeContext implements only the axiom.Context methods this package's
// engine helpers touch.
type fakeContext struct{ secrets fakeSecrets }

func (c fakeContext) Log() axiom.Logger            { return nil }
func (c fakeContext) Secrets() axiom.Secrets       { return c.secrets }
func (c fakeContext) ExecutionID() string          { return "" }
func (c fakeContext) FlowID() string               { return "" }
func (c fakeContext) TenantID() string             { return "" }
func (c fakeContext) Reflection() axiom.Reflection { return nil }
func (c fakeContext) Mutation() axiom.Mutation     { return nil }

// --- decodeDocument / EJSON round-trip -------------------------------------

// TestDecodeDocument_EmptyIsEmptyDoc pins "" and "{}" to the same "no
// filter" semantics used throughout this package.
func TestDecodeDocument_EmptyIsEmptyDoc(t *testing.T) {
	for _, s := range []string{"", "  ", "{}"} {
		doc, err := decodeDocument(s)
		if err != nil {
			t.Fatalf("decodeDocument(%q): unexpected error: %v", s, err)
		}
		if len(doc) != 0 {
			t.Fatalf("decodeDocument(%q) = %v, want empty document", s, doc)
		}
	}
}

// TestDecodeDocument_Malformed proves malformed input is a clean typed
// error, never a panic — the "bad filter JSON" oracle leg from the brief.
func TestDecodeDocument_Malformed(t *testing.T) {
	for _, s := range []string{
		`{"unterminated": `,
		`not json at all`,
		`{"a": }`,
		`[1,2,3]`, // a JSON array is not a document
	} {
		if _, err := decodeDocument(s); err == nil {
			t.Fatalf("decodeDocument(%q): expected error, got nil", s)
		}
	}
}

// TestDecodeDocument_PlainAndExtendedJSONMixFreely is THE design-trap test:
// ObjectId/date/int64-beyond-JSON-safe-range all parse correctly, mixed
// with ordinary plain JSON scalars in the same document, and canonical
// re-encoding round-trips every one of them without loss.
func TestDecodeDocument_PlainAndExtendedJSONMixFreely(t *testing.T) {
	oid := bson.NewObjectID()
	input := `{
		"_id": {"$oid": "` + oid.Hex() + `"},
		"name": "Ada Lovelace",
		"age": 36,
		"active": true,
		"created": {"$date": "2024-01-15T09:30:00Z"},
		"big": {"$numberLong": "9007199254740993"},
		"score": 3.14,
		"tags": ["a", "b"],
		"nested": {"x": 1}
	}`

	doc, err := decodeDocument(input)
	if err != nil {
		t.Fatalf("decodeDocument: unexpected error: %v", err)
	}

	var idVal bson.ObjectID
	var nameVal string
	var foundID, foundName bool
	for _, e := range doc {
		switch e.Key {
		case "_id":
			idVal, foundID = e.Value.(bson.ObjectID)
		case "name":
			nameVal, foundName = e.Value.(string)
		}
	}
	if !foundID || idVal != oid {
		t.Fatalf("_id decoded as %#v, want ObjectID %v", idVal, oid)
	}
	if !foundName || nameVal != "Ada Lovelace" {
		t.Fatalf("name decoded as %#v, want %q", nameVal, "Ada Lovelace")
	}

	// Re-encode canonically and confirm every special type round-trips
	// through the JSON text unambiguously.
	out, err := bson.MarshalExtJSON(doc, true, false)
	if err != nil {
		t.Fatalf("MarshalExtJSON: unexpected error: %v", err)
	}
	canonical := string(out)
	if !strings.Contains(canonical, `"$oid":"`+oid.Hex()+`"`) {
		t.Fatalf("canonical encoding missing $oid wrapper: %s", canonical)
	}
	if !strings.Contains(canonical, `"$date"`) {
		t.Fatalf("canonical encoding missing $date wrapper: %s", canonical)
	}
	if !strings.Contains(canonical, `"$numberLong":"9007199254740993"`) {
		t.Fatalf("canonical encoding missing $numberLong for big int: %s", canonical)
	}
}

// TestDecodePipeline_RequiresArray proves an empty pipeline and non-array
// JSON are both clean typed errors.
func TestDecodePipeline_RequiresArray(t *testing.T) {
	if _, err := decodePipeline(""); err == nil {
		t.Fatal("decodePipeline(\"\"): expected error, got nil")
	}
	if _, err := decodePipeline(`{"$match": {}}`); err == nil {
		t.Fatal("decodePipeline of a bare object (not an array): expected error, got nil")
	}
	pipeline, err := decodePipeline(`[{"$match": {"status": "active"}}, {"$limit": 10}]`)
	if err != nil {
		t.Fatalf("decodePipeline: unexpected error: %v", err)
	}
	if len(pipeline) != 2 {
		t.Fatalf("decodePipeline: got %d stages, want 2", len(pipeline))
	}
}

// --- rawToEJSON / valueToEJSON ----------------------------------------------

// TestRawToEJSON_RoundTrip decodes a real BSON-encoded document (the same
// path a cursor hands back) and confirms canonical Extended JSON output.
func TestRawToEJSON_RoundTrip(t *testing.T) {
	oid := bson.NewObjectID()
	doc := bson.D{{Key: "_id", Value: oid}, {Key: "n", Value: int32(7)}}
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatalf("bson.Marshal: unexpected error: %v", err)
	}

	out, err := rawToEJSON(raw)
	if err != nil {
		t.Fatalf("rawToEJSON: unexpected error: %v", err)
	}
	if !strings.Contains(out, oid.Hex()) {
		t.Fatalf("rawToEJSON output missing objectid hex: %s", out)
	}
	if !strings.Contains(out, `"$numberInt":"7"`) {
		t.Fatalf("rawToEJSON output missing canonical int32 wrapper: %s", out)
	}
}

// TestValueToEJSON_BareScalars proves a bare (non-document) BSON value —
// what an InsertedID / UpsertedID always is — encodes to canonical
// Extended JSON, which bson.MarshalExtJSON cannot do directly for a
// top-level scalar (verified empirically: it errors "positioned on a
// TopLevel"). This is the wrap-and-unwrap trick this package relies on for
// every inserted_id / upserted_id field.
func TestValueToEJSON_BareScalars(t *testing.T) {
	oid := bson.NewObjectID()
	cases := []struct {
		name string
		in   any
		want string
	}{
		{"objectid", oid, `{"$oid":"` + oid.Hex() + `"}`},
		{"string", "hello", `"hello"`},
		{"int64", int64(42), `{"$numberLong":"42"}`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := valueToEJSON(c.in)
			if err != nil {
				t.Fatalf("valueToEJSON(%v): unexpected error: %v", c.in, err)
			}
			if got != c.want {
				t.Fatalf("valueToEJSON(%v) = %s, want %s", c.in, got, c.want)
			}
		})
	}
}

// --- resolveURI --------------------------------------------------------

// TestResolveURI_Precedence is the independent oracle for the dual-mode
// connection input: a named secret wins over the raw uri field when both
// are set; the raw field works alone; an unconfigured secret name is a
// structured error (never silently falls back to the raw field); leaving
// both empty is a structured error.
func TestResolveURI_Precedence(t *testing.T) {
	ax := fakeContext{secrets: fakeSecrets{"MONGO_URI": "mongodb://from-secret/"}}

	uri, err := resolveURI(ax, &gen.Connection{UriSecretName: "MONGO_URI", Uri: "mongodb://from-raw/"})
	if err != nil || uri != "mongodb://from-secret/" {
		t.Errorf("both set: got (%q, %v), want the SECRET value to win", uri, err)
	}

	uri, err = resolveURI(ax, &gen.Connection{Uri: "mongodb://from-raw/"})
	if err != nil || uri != "mongodb://from-raw/" {
		t.Errorf("raw only: got (%q, %v), want the raw uri to be used", uri, err)
	}

	_, err = resolveURI(ax, &gen.Connection{UriSecretName: "NEVER_CONFIGURED", Uri: "mongodb://from-raw/"})
	if err == nil {
		t.Error("unconfigured secret name with a raw uri ALSO set: expected an error, not a silent fallback to uri")
	}

	_, err = resolveURI(ax, &gen.Connection{})
	if err == nil {
		t.Error("both empty: expected an error, got nil")
	}

	_, err = resolveURI(ax, &gen.Connection{UriSecretName: "   ", Uri: "   "})
	if err == nil {
		t.Error("both whitespace-only: expected an error (both trimmed to empty), got nil")
	}

	uri, err = resolveURI(ax, &gen.Connection{UriSecretName: "  MONGO_URI  "})
	if err != nil || uri != "mongodb://from-secret/" {
		t.Errorf("whitespace-padded secret name: got (%q, %v), want the trimmed name to still resolve", uri, err)
	}

	uri, err = resolveURI(ax, &gen.Connection{Uri: "  mongodb://from-raw/  "})
	if err != nil || uri != "mongodb://from-raw/" {
		t.Errorf("whitespace-padded raw uri: got (%q, %v), want it trimmed", uri, err)
	}

	// An empty-string secret VALUE (Get returns ok=true, value="") must be
	// treated the same as "not configured" — a clear error naming the
	// secret, not a silent success with an empty URI that fails confusingly
	// downstream.
	axEmpty := fakeContext{secrets: fakeSecrets{"EMPTY": ""}}
	_, err = resolveURI(axEmpty, &gen.Connection{UriSecretName: "EMPTY"})
	if err == nil {
		t.Error("secret resolves to an empty string: expected a not-configured error, got nil")
	}
}

// --- detectImplementation ------------------------------------------------

// TestDetectImplementation pins the real, empirically-verified buildInfo
// shapes for both implementations this package claims to support (see
// ping.go's doc comment: a first guess at "ferretdb_version" was wrong —
// the real distinguishing key is a nested "ferretdb" document).
func TestDetectImplementation(t *testing.T) {
	mongoBuildInfo := bson.M{"version": "7.0.39", "gitVersion": "636e201a5c0732b95e88bb011a72938ce01d290b"}
	if got := detectImplementation(mongoBuildInfo); got != "MongoDB" {
		t.Errorf("real MongoDB buildInfo: detectImplementation = %q, want %q", got, "MongoDB")
	}

	ferretBuildInfo := bson.M{"version": "7.0.77", "gitVersion": "0d5eb3343a50b800634cc08ace608bb6f3a3f74b", "ferretdb": bson.M{"version": "v2.7.0", "package": "docker-eval"}}
	if got := detectImplementation(ferretBuildInfo); got != "FerretDB" {
		t.Errorf("real FerretDB buildInfo: detectImplementation = %q, want %q", got, "FerretDB")
	}

	if got := detectImplementation(bson.M{}); got != "" {
		t.Errorf("empty buildInfo: detectImplementation = %q, want \"\" (undeterminable, never an error)", got)
	}
}
