// Package nodes' engine.go holds the shared connection/EJSON/error plumbing
// used by every node in this package. It is a helper file, not a node — it
// is not listed in axiom.yaml.
package nodes

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"

	"christiangeorgelucas/mongo-connector/axiom"
	gen "christiangeorgelucas/mongo-connector/gen"
)

// connectTimeout bounds how long establishing + validating a connection may
// take, so an unreachable deployment fails with a clean typed error instead
// of hanging indefinitely.
const connectTimeout = 15 * time.Second

// opTimeout bounds a single unary CRUD/introspection call end-to-end once
// connected. StreamFind deliberately does not use this — its cursor
// iteration runs under the platform's own pipeline stream ceiling instead,
// so a legitimately large stream isn't cut off by a fixed node-side
// timeout.
const opTimeout = 30 * time.Second

// resolveURI implements Connection's two-way precedence: a named secret
// wins over the raw `uri` field when both are set; leaving both empty is a
// structured error. This node is a kind:generic template — this function
// never runs against caller-chosen input directly; the Instance that binds
// this template to a real deployment pins Connection itself (a literal
// `uri` constant for a public/demo deployment, or a `uri_secret_name`
// matching a name the Instance declares in its own required_secrets for a
// private one) — see Connection's doc comment for why a bare, undeclared
// secret name would not be deliverable outside that structure.
func resolveURI(ax axiom.Context, conn *gen.Connection) (string, error) {
	name := strings.TrimSpace(conn.GetUriSecretName())
	if name != "" {
		uri, ok := ax.Secrets().Get(name)
		// An empty resolved value is treated the same as "not configured" —
		// a clear, actionable error naming the secret, rather than falling
		// through into an opaque URI-parse failure from downstream.
		if !ok || uri == "" {
			return "", fmt.Errorf("required secret %q is not configured", name)
		}
		return uri, nil
	}
	if raw := strings.TrimSpace(conn.GetUri()); raw != "" {
		return raw, nil
	}
	return "", fmt.Errorf("connection.uri_secret_name or connection.uri is required")
}

// openClient resolves the connection's URI (secret or raw, see resolveURI),
// opens a FRESH *mongo.Client for this invocation, and validates
// reachability with a bounded timeout. Nodes are stateless — no client pool
// is kept across invocations, so the caller must Disconnect when done
// (every node does, via defer, immediately after this returns
// successfully).
func openClient(ctx context.Context, ax axiom.Context, conn *gen.Connection) (*mongo.Client, error) {
	uri, err := resolveURI(ax, conn)
	if err != nil {
		return nil, err
	}

	// SetConnectTimeout/SetServerSelectionTimeout run AFTER ApplyURI, so
	// this node's own connectTimeout always wins over any
	// connectTimeoutMS/serverSelectionTimeoutMS a caller's URI sets (the
	// driver applies option setters in call order) — a deliberate bound,
	// not a bug, but worth knowing before assuming a URI-embedded timeout
	// will be honored.
	opts := options.Client().ApplyURI(uri).SetConnectTimeout(connectTimeout).SetServerSelectionTimeout(connectTimeout)
	if err := opts.Validate(); err != nil {
		// Deliberately NOT wrapping the underlying validation error: it may
		// echo the offending URI verbatim (as net/url-style parse errors
		// do), which would leak a secret-sourced connection string —
		// credentials and all — into this node's returned error, and from
		// there into logs/execution history.
		return nil, fmt.Errorf("invalid connection URI: malformed or unsupported")
	}

	client, err := mongo.Connect(opts)
	if err != nil {
		return nil, fmt.Errorf("opening MongoDB connection: %w", mapConnError(err))
	}

	pingCtx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	if err := client.Ping(pingCtx, readpref.Primary()); err != nil {
		_ = client.Disconnect(context.Background())
		return nil, fmt.Errorf("connecting to MongoDB deployment: %w", mapConnError(err))
	}
	return client, nil
}

// mapConnError classifies a connection/ping-time error into a stable,
// credential-free category. Connection errors from the driver's topology
// layer do not embed the URI (unlike a raw url.Parse error), so wrapping
// them directly is safe — this exists to give a clean, discriminable
// message rather than a raw driver stack.
func mapConnError(err error) error {
	switch {
	case mongo.IsTimeout(err):
		return fmt.Errorf("timed out: %w", err)
	case mongo.IsNetworkError(err):
		return fmt.Errorf("network error: %w", err)
	default:
		return err
	}
}

// mapOpError classifies an error from a CRUD/aggregation/introspection call
// into a stable, typed category a caller can branch on by message content,
// without ever leaking connection details (operation errors, unlike
// connection-string parse errors, do not carry the URI).
func mapOpError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case mongo.IsDuplicateKeyError(err):
		return fmt.Errorf("duplicate key: a document with this _id (or a unique-indexed field) already exists: %w", err)
	case mongo.IsTimeout(err):
		return fmt.Errorf("timed out: %w", err)
	case mongo.IsNetworkError(err):
		return fmt.Errorf("network error: %w", err)
	default:
		return err
	}
}

// decodeDocument parses a caller-supplied JSON string (plain JSON or
// MongoDB Extended JSON, freely mixed — see messages.proto for the accepted
// syntax) into an ordered bson.D. An empty or whitespace-only string
// decodes to an empty document ({}), matching "no filter" / "no
// projection" semantics used throughout this package. canonicalOnly=false
// (relaxed reader) is used deliberately: it accepts plain JSON scalars
// AND canonical Extended JSON type wrappers in the same document, which is
// exactly the syntax this package's fields document — a canonicalOnly=true
// reader would reject a document with a bare JSON number or boolean in it.
func decodeDocument(s string) (bson.D, error) {
	s = strings.TrimSpace(s)
	if s == "" || s == "{}" {
		return bson.D{}, nil
	}
	var doc bson.D
	if err := bson.UnmarshalExtJSON([]byte(s), false, &doc); err != nil {
		return nil, fmt.Errorf("malformed JSON/Extended JSON: %w", err)
	}
	return doc, nil
}

// decodePipeline parses a caller-supplied JSON array of aggregation stage
// documents into a bson.A (ordered slice of ordered documents). Aggregate
// pipeline STAGE ORDER is semantically load-bearing (each stage consumes
// the previous stage's output), so — like decodeDocument — this preserves
// field and element order throughout.
func decodePipeline(s string) (bson.A, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, fmt.Errorf("pipeline is required (a JSON array of aggregation stages, e.g. [{\"$match\": {...}}])")
	}
	var pipeline bson.A
	if err := bson.UnmarshalExtJSON([]byte(s), false, &pipeline); err != nil {
		return nil, fmt.Errorf("malformed pipeline JSON: expected a JSON array of stage documents: %w", err)
	}
	return pipeline, nil
}

// rawToEJSON converts one raw BSON document (as read off a cursor or a
// SingleResult) into a canonical Extended JSON string — the wire format
// this package returns every document in, so ObjectId/date/int64/decimal128
// values round-trip through the JSON envelope without ambiguity. Decoding
// into an intermediate bson.D (rather than re-marshaling the bson.Raw bytes
// directly) is deliberate: it is the documented, unambiguous path through
// the driver's codec registry for producing canonical Extended JSON from an
// arbitrary document, independent of whichever internal representation the
// cursor happened to hand back.
func rawToEJSON(raw bson.Raw) (string, error) {
	var doc bson.D
	if err := bson.Unmarshal(raw, &doc); err != nil {
		return "", fmt.Errorf("decoding result document: %w", err)
	}
	out, err := bson.MarshalExtJSON(doc, true, false)
	if err != nil {
		return "", fmt.Errorf("encoding result document as Extended JSON: %w", err)
	}
	return string(out), nil
}

// valueToEJSON converts a single scalar BSON value (an _id, which may be an
// ObjectId, string, integer, or any other BSON-representable type the
// caller chose) into canonical Extended JSON text. bson.MarshalExtJSON
// cannot marshal a bare scalar directly (the Extended JSON writer requires
// a document or array at the top level) — this wraps the value as the sole
// field of a throwaway single-key document, marshals THAT, then lifts the
// one field's JSON text back out, giving the same canonical encoding a
// bare value would have if Extended JSON supported one.
func valueToEJSON(v any) (string, error) {
	wrapped, err := bson.MarshalExtJSON(bson.D{{Key: "v", Value: v}}, true, false)
	if err != nil {
		return "", fmt.Errorf("encoding value as Extended JSON: %w", err)
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(wrapped, &m); err != nil {
		return "", fmt.Errorf("encoding value as Extended JSON: %w", err)
	}
	return string(m["v"]), nil
}
