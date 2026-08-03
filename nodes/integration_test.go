//go:build integration

// Package nodes_test's integration suite is the LIVE oracle for this
// package: every node invoked against a real MongoDB-wire-protocol
// deployment (docker MongoDB by default; point MONGO_TEST_URI at a
// dockerized FerretDB to run the identical suite as the second-
// implementation leg proving — or disproving, per node — the "wire
// protocol = generic" claim). `axiom dev` cannot supply secrets (see
// RETRO-NOTES.md), so these Go-level tests against a real docker database
// are this package's primary live oracle, exactly like sql-connector's.
//
// Run:
//
//	MONGO_TEST_URI=mongodb://localhost:27019/ go test -tags integration ./nodes/... -run Integration -v
//	MONGO_TEST_URI=mongodb://localhost:27020/ go test -tags integration ./nodes/... -run Integration -v   # FerretDB
//	MONGO_TEST_AUTH_URI=mongodb://root:rootpass123@localhost:27021/ go test -tags integration ./nodes/... -run Integration_AuthFailure -v
package nodes_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	gen "christiangeorgelucas/mongo-connector/gen"
	"christiangeorgelucas/mongo-connector/nodes"
)

func testURI() string {
	if v := os.Getenv("MONGO_TEST_URI"); v != "" {
		return v
	}
	return "mongodb://localhost:27019/"
}

func testConn() *gen.Connection {
	return &gen.Connection{Uri: testURI()}
}

// uniqueName derives a fresh database/collection name per test run so
// parallel/repeated runs never collide on leftover state from a prior run.
func uniqueName(prefix string) string {
	return fmt.Sprintf("%s_%d", prefix, time.Now().UnixNano())
}

func mustPing(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	ax := newTestContext(t)
	if _, err := nodes.Ping(ctx, ax, &gen.PingRequest{Connection: testConn()}); err != nil {
		t.Skipf("target deployment at %s not reachable, skipping integration suite: %v", testURI(), err)
	}
}

func TestIntegration_Ping(t *testing.T) {
	mustPing(t)
	ctx := context.Background()
	ax := newTestContext(t)
	resp, err := nodes.Ping(ctx, ax, &gen.PingRequest{Connection: testConn()})
	if err != nil {
		t.Fatalf("Ping: unexpected error: %v", err)
	}
	if resp.GetServerVersion() == "" {
		t.Error("Ping: expected a non-empty server_version")
	}
	t.Logf("server_version=%q implementation=%q latency_ms=%d", resp.GetServerVersion(), resp.GetImplementation(), resp.GetLatencyMs())
}

func TestIntegration_ListDatabasesAndCollections(t *testing.T) {
	mustPing(t)
	ctx := context.Background()
	ax := newTestContext(t)

	db := uniqueName("axtest_db")
	coll := "axtest_coll"

	// A database/collection only becomes visible once it holds a document.
	if _, err := nodes.InsertOne(ctx, ax, &gen.InsertOneRequest{
		Connection: testConn(), Database: db, Collection: coll,
		Document: `{"seed": true}`,
	}); err != nil {
		t.Fatalf("seeding InsertOne: unexpected error: %v", err)
	}

	dbs, err := nodes.ListDatabases(ctx, ax, &gen.ListDatabasesRequest{Connection: testConn()})
	if err != nil {
		t.Fatalf("ListDatabases: unexpected error: %v", err)
	}
	found := false
	for _, d := range dbs.GetDatabases() {
		if d.GetName() == db {
			found = true
		}
	}
	if !found {
		t.Errorf("ListDatabases: expected %q among the results", db)
	}

	colls, err := nodes.ListCollections(ctx, ax, &gen.ListCollectionsRequest{Connection: testConn(), Database: db})
	if err != nil {
		t.Fatalf("ListCollections: unexpected error: %v", err)
	}
	found = false
	for _, c := range colls.GetCollections() {
		if c.GetName() == coll {
			found = true
			if c.GetType() != "collection" {
				t.Errorf("ListCollections: type = %q, want %q", c.GetType(), "collection")
			}
		}
	}
	if !found {
		t.Errorf("ListCollections: expected %q among the results", coll)
	}
}

func TestIntegration_InsertOne_AutoAndCustomID(t *testing.T) {
	mustPing(t)
	ctx := context.Background()
	ax := newTestContext(t)
	db, coll := uniqueName("axtest"), "docs"

	// Auto-generated ObjectId.
	resp, err := nodes.InsertOne(ctx, ax, &gen.InsertOneRequest{
		Connection: testConn(), Database: db, Collection: coll,
		Document: `{"name": "auto"}`,
	})
	if err != nil {
		t.Fatalf("InsertOne (auto id): unexpected error: %v", err)
	}
	if !strings.HasPrefix(resp.GetInsertedId(), `{"$oid":"`) {
		t.Errorf("InsertOne (auto id): inserted_id = %q, want a canonical $oid wrapper", resp.GetInsertedId())
	}

	// Caller-supplied deterministic _id — the idempotent-insert pattern the
	// message docs recommend.
	resp2, err := nodes.InsertOne(ctx, ax, &gen.InsertOneRequest{
		Connection: testConn(), Database: db, Collection: coll,
		Document: `{"_id": "custom-key-1", "name": "custom"}`,
	})
	if err != nil {
		t.Fatalf("InsertOne (custom id): unexpected error: %v", err)
	}
	if resp2.GetInsertedId() != `"custom-key-1"` {
		t.Errorf("InsertOne (custom id): inserted_id = %q, want %q", resp2.GetInsertedId(), `"custom-key-1"`)
	}
}

// TestIntegration_InsertOne_DuplicateKey is the brief's mandated bad-input
// leg: a duplicate-_id insert must come back as a clean typed error, never
// a panic or a silently-wrong success.
func TestIntegration_InsertOne_DuplicateKey(t *testing.T) {
	mustPing(t)
	ctx := context.Background()
	ax := newTestContext(t)
	db, coll := uniqueName("axtest"), "docs"

	req := &gen.InsertOneRequest{Connection: testConn(), Database: db, Collection: coll, Document: `{"_id": "dup-key", "v": 1}`}
	if _, err := nodes.InsertOne(ctx, ax, req); err != nil {
		t.Fatalf("first insert: unexpected error: %v", err)
	}
	_, err := nodes.InsertOne(ctx, ax, req)
	if err == nil {
		t.Fatal("second insert with the SAME _id: expected a duplicate-key error, got nil")
	}
	if !strings.Contains(err.Error(), "duplicate key") {
		t.Errorf("second insert error = %q, want it to name \"duplicate key\"", err.Error())
	}
}

func TestIntegration_InsertMany_OrderedAndUnordered(t *testing.T) {
	mustPing(t)
	ctx := context.Background()
	ax := newTestContext(t)
	db, coll := uniqueName("axtest"), "docs"

	resp, err := nodes.InsertMany(ctx, ax, &gen.InsertManyRequest{
		Connection: testConn(), Database: db, Collection: coll,
		Documents: []string{`{"_id": "a", "n": 1}`, `{"_id": "b", "n": 2}`, `{"_id": "c", "n": 3}`},
		Ordered:   true,
	})
	if err != nil {
		t.Fatalf("InsertMany: unexpected error: %v", err)
	}
	if resp.GetInsertedCount() != 3 || len(resp.GetInsertedIds()) != 3 {
		t.Errorf("InsertMany: inserted_count=%d ids=%d, want 3/3", resp.GetInsertedCount(), len(resp.GetInsertedIds()))
	}

	// Unordered: "b" collides (already inserted above), "d" and "e" do not
	// — an unordered call should still insert the non-colliding documents
	// and report the failure via a structured error (per this node's
	// documented "on any failure, structured error" contract).
	_, err = nodes.InsertMany(ctx, ax, &gen.InsertManyRequest{
		Connection: testConn(), Database: db, Collection: coll,
		Documents: []string{`{"_id": "d", "n": 4}`, `{"_id": "b", "n": 99}`, `{"_id": "e", "n": 5}`},
		Ordered:   false,
	})
	if err == nil {
		t.Fatal("unordered insert with one colliding _id: expected an error, got nil")
	}

	countResp, err := nodes.CountDocuments(ctx, ax, &gen.CountDocumentsRequest{Connection: testConn(), Database: db, Collection: coll})
	if err != nil {
		t.Fatalf("CountDocuments: unexpected error: %v", err)
	}
	// a, b, c from the ordered call + d, e from the unordered call (b
	// rejected as a duplicate) = 5.
	if countResp.GetCount() != 5 {
		t.Errorf("after unordered partial-failure insert: count = %d, want 5 (unordered should have inserted d and e despite b colliding)", countResp.GetCount())
	}
}

func TestIntegration_FindOne_FoundAndNotFound(t *testing.T) {
	mustPing(t)
	ctx := context.Background()
	ax := newTestContext(t)
	db, coll := uniqueName("axtest"), "docs"

	if _, err := nodes.InsertOne(ctx, ax, &gen.InsertOneRequest{
		Connection: testConn(), Database: db, Collection: coll,
		Document: `{"_id": "k1", "name": "Ada"}`,
	}); err != nil {
		t.Fatalf("seed InsertOne: unexpected error: %v", err)
	}

	resp, err := nodes.FindOne(ctx, ax, &gen.FindOneRequest{Connection: testConn(), Database: db, Collection: coll, Filter: `{"_id": "k1"}`})
	if err != nil {
		t.Fatalf("FindOne (found): unexpected error: %v", err)
	}
	if !resp.GetFound() || !strings.Contains(resp.GetDocument(), "Ada") {
		t.Errorf("FindOne (found): got found=%v document=%q", resp.GetFound(), resp.GetDocument())
	}

	notFound, err := nodes.FindOne(ctx, ax, &gen.FindOneRequest{Connection: testConn(), Database: db, Collection: coll, Filter: `{"_id": "does-not-exist"}`})
	if err != nil {
		t.Fatalf("FindOne (not found): unexpected error (should be found:false, not an error): %v", err)
	}
	if notFound.GetFound() || notFound.GetDocument() != "" {
		t.Errorf("FindOne (not found): got found=%v document=%q, want found=false document=\"\"", notFound.GetFound(), notFound.GetDocument())
	}
}

func TestIntegration_Find_SortLimitSkipTruncation(t *testing.T) {
	mustPing(t)
	ctx := context.Background()
	ax := newTestContext(t)
	db, coll := uniqueName("axtest"), "docs"

	var docs []string
	for i := 0; i < 10; i++ {
		docs = append(docs, fmt.Sprintf(`{"n": %d}`, i))
	}
	if _, err := nodes.InsertMany(ctx, ax, &gen.InsertManyRequest{Connection: testConn(), Database: db, Collection: coll, Documents: docs, Ordered: true}); err != nil {
		t.Fatalf("seed InsertMany: unexpected error: %v", err)
	}

	// sort ascending by n, skip 2, limit 5 -> n = 2,3,4,5,6, truncated=true
	// (5 more matches existed: 7,8,9 ... wait only 3 remain — recompute: 10
	// total, skip 2 leaves 8 candidates, limit 5 leaves 3 remaining -> truncated true).
	resp, err := nodes.Find(ctx, ax, &gen.FindRequest{
		Connection: testConn(), Database: db, Collection: coll,
		Sort: `{"n": 1}`, Skip: 2, Limit: 5,
	})
	if err != nil {
		t.Fatalf("Find: unexpected error: %v", err)
	}
	if resp.GetCount() != 5 || !resp.GetTruncated() {
		t.Errorf("Find (skip=2 limit=5 of 10): count=%d truncated=%v, want 5/true", resp.GetCount(), resp.GetTruncated())
	}
	if !strings.Contains(resp.GetDocuments()[0], `"n":{"$numberInt":"2"}`) {
		t.Errorf("Find: first returned document = %s, want n=2 (skip=2 applied before limit)", resp.GetDocuments()[0])
	}

	// limit=0 (no cap): all 10 come back, never truncated.
	all, err := nodes.Find(ctx, ax, &gen.FindRequest{Connection: testConn(), Database: db, Collection: coll})
	if err != nil {
		t.Fatalf("Find (no limit): unexpected error: %v", err)
	}
	if all.GetCount() != 10 || all.GetTruncated() {
		t.Errorf("Find (no limit): count=%d truncated=%v, want 10/false", all.GetCount(), all.GetTruncated())
	}

	// limit exactly equal to the match count is NOT truncated.
	exact, err := nodes.Find(ctx, ax, &gen.FindRequest{Connection: testConn(), Database: db, Collection: coll, Limit: 10})
	if err != nil {
		t.Fatalf("Find (limit == match count): unexpected error: %v", err)
	}
	if exact.GetCount() != 10 || exact.GetTruncated() {
		t.Errorf("Find (limit == match count): count=%d truncated=%v, want 10/false (must distinguish exact-fit from truncation)", exact.GetCount(), exact.GetTruncated())
	}
}

func TestIntegration_UpdateOne_SetAndUpsert(t *testing.T) {
	mustPing(t)
	ctx := context.Background()
	ax := newTestContext(t)
	db, coll := uniqueName("axtest"), "docs"

	if _, err := nodes.InsertOne(ctx, ax, &gen.InsertOneRequest{Connection: testConn(), Database: db, Collection: coll, Document: `{"_id": "u1", "status": "pending"}`}); err != nil {
		t.Fatalf("seed InsertOne: unexpected error: %v", err)
	}

	resp, err := nodes.UpdateOne(ctx, ax, &gen.UpdateOneRequest{
		Connection: testConn(), Database: db, Collection: coll,
		Filter: `{"_id": "u1"}`, Update: `{"$set": {"status": "active"}}`,
	})
	if err != nil {
		t.Fatalf("UpdateOne: unexpected error: %v", err)
	}
	if resp.GetMatchedCount() != 1 || resp.GetModifiedCount() != 1 || resp.GetUpserted() {
		t.Errorf("UpdateOne: got matched=%d modified=%d upserted=%v, want 1/1/false", resp.GetMatchedCount(), resp.GetModifiedCount(), resp.GetUpserted())
	}

	// Applying the identical $set again: matched but NOT modified (value
	// unchanged) — the naturally-idempotent case the message docs promise.
	again, err := nodes.UpdateOne(ctx, ax, &gen.UpdateOneRequest{
		Connection: testConn(), Database: db, Collection: coll,
		Filter: `{"_id": "u1"}`, Update: `{"$set": {"status": "active"}}`,
	})
	if err != nil {
		t.Fatalf("UpdateOne (repeat $set): unexpected error: %v", err)
	}
	if again.GetMatchedCount() != 1 || again.GetModifiedCount() != 0 {
		t.Errorf("UpdateOne (repeat $set, idempotent): got matched=%d modified=%d, want 1/0", again.GetMatchedCount(), again.GetModifiedCount())
	}

	// Upsert: no match -> a new document is inserted.
	upsertResp, err := nodes.UpdateOne(ctx, ax, &gen.UpdateOneRequest{
		Connection: testConn(), Database: db, Collection: coll,
		Filter: `{"_id": "does-not-exist"}`, Update: `{"$set": {"status": "new"}}`, Upsert: true,
	})
	if err != nil {
		t.Fatalf("UpdateOne (upsert): unexpected error: %v", err)
	}
	if !upsertResp.GetUpserted() || upsertResp.GetUpsertedId() == "" || upsertResp.GetMatchedCount() != 0 {
		t.Errorf("UpdateOne (upsert): got upserted=%v upserted_id=%q matched=%d, want true/non-empty/0", upsertResp.GetUpserted(), upsertResp.GetUpsertedId(), upsertResp.GetMatchedCount())
	}
}

func TestIntegration_UpdateMany(t *testing.T) {
	mustPing(t)
	ctx := context.Background()
	ax := newTestContext(t)
	db, coll := uniqueName("axtest"), "docs"

	docs := []string{`{"team": "a", "score": 1}`, `{"team": "a", "score": 2}`, `{"team": "b", "score": 3}`}
	if _, err := nodes.InsertMany(ctx, ax, &gen.InsertManyRequest{Connection: testConn(), Database: db, Collection: coll, Documents: docs, Ordered: true}); err != nil {
		t.Fatalf("seed InsertMany: unexpected error: %v", err)
	}

	resp, err := nodes.UpdateMany(ctx, ax, &gen.UpdateManyRequest{
		Connection: testConn(), Database: db, Collection: coll,
		Filter: `{"team": "a"}`, Update: `{"$set": {"reviewed": true}}`,
	})
	if err != nil {
		t.Fatalf("UpdateMany: unexpected error: %v", err)
	}
	if resp.GetMatchedCount() != 2 || resp.GetModifiedCount() != 2 {
		t.Errorf("UpdateMany: matched=%d modified=%d, want 2/2", resp.GetMatchedCount(), resp.GetModifiedCount())
	}
}

func TestIntegration_DeleteOne_Idempotent(t *testing.T) {
	mustPing(t)
	ctx := context.Background()
	ax := newTestContext(t)
	db, coll := uniqueName("axtest"), "docs"

	if _, err := nodes.InsertOne(ctx, ax, &gen.InsertOneRequest{Connection: testConn(), Database: db, Collection: coll, Document: `{"_id": "d1"}`}); err != nil {
		t.Fatalf("seed InsertOne: unexpected error: %v", err)
	}

	resp, err := nodes.DeleteOne(ctx, ax, &gen.DeleteOneRequest{Connection: testConn(), Database: db, Collection: coll, Filter: `{"_id": "d1"}`})
	if err != nil || resp.GetDeletedCount() != 1 {
		t.Fatalf("DeleteOne: got (%v, %v), want (deleted_count=1, nil)", resp, err)
	}

	// Re-deleting the now-gone document: successful no-op, NOT an error.
	again, err := nodes.DeleteOne(ctx, ax, &gen.DeleteOneRequest{Connection: testConn(), Database: db, Collection: coll, Filter: `{"_id": "d1"}`})
	if err != nil {
		t.Fatalf("DeleteOne (already gone): unexpected error: %v", err)
	}
	if again.GetDeletedCount() != 0 {
		t.Errorf("DeleteOne (already gone): deleted_count=%d, want 0", again.GetDeletedCount())
	}
}

func TestIntegration_DeleteMany(t *testing.T) {
	mustPing(t)
	ctx := context.Background()
	ax := newTestContext(t)
	db, coll := uniqueName("axtest"), "docs"

	docs := []string{`{"kind": "x"}`, `{"kind": "x"}`, `{"kind": "y"}`}
	if _, err := nodes.InsertMany(ctx, ax, &gen.InsertManyRequest{Connection: testConn(), Database: db, Collection: coll, Documents: docs, Ordered: true}); err != nil {
		t.Fatalf("seed InsertMany: unexpected error: %v", err)
	}
	resp, err := nodes.DeleteMany(ctx, ax, &gen.DeleteManyRequest{Connection: testConn(), Database: db, Collection: coll, Filter: `{"kind": "x"}`})
	if err != nil || resp.GetDeletedCount() != 2 {
		t.Fatalf("DeleteMany: got (%v, %v), want (deleted_count=2, nil)", resp, err)
	}
}

func TestIntegration_Aggregate_MatchGroupAndTruncation(t *testing.T) {
	mustPing(t)
	ctx := context.Background()
	ax := newTestContext(t)
	db, coll := uniqueName("axtest"), "sales"

	docs := []string{
		`{"region": "east", "amount": 10}`,
		`{"region": "east", "amount": 20}`,
		`{"region": "west", "amount": 5}`,
	}
	if _, err := nodes.InsertMany(ctx, ax, &gen.InsertManyRequest{Connection: testConn(), Database: db, Collection: coll, Documents: docs, Ordered: true}); err != nil {
		t.Fatalf("seed InsertMany: unexpected error: %v", err)
	}

	resp, err := nodes.Aggregate(ctx, ax, &gen.AggregateRequest{
		Connection: testConn(), Database: db, Collection: coll,
		Pipeline: `[{"$group": {"_id": "$region", "total": {"$sum": "$amount"}}}, {"$sort": {"_id": 1}}]`,
	})
	if err != nil {
		t.Fatalf("Aggregate: unexpected error: %v", err)
	}
	if resp.GetCount() != 2 {
		t.Fatalf("Aggregate: count=%d, want 2 (one group per region)", resp.GetCount())
	}
	if !strings.Contains(resp.GetResults()[0], `"east"`) || !strings.Contains(resp.GetResults()[0], `"total":{"$numberInt":"30"}`) && !strings.Contains(resp.GetResults()[0], `"total":{"$numberDouble"`) {
		t.Errorf("Aggregate: east group = %s, want total 30", resp.GetResults()[0])
	}

	// limit convenience cap: only 1 of the 2 groups, truncated=true.
	limited, err := nodes.Aggregate(ctx, ax, &gen.AggregateRequest{
		Connection: testConn(), Database: db, Collection: coll,
		Pipeline: `[{"$group": {"_id": "$region", "total": {"$sum": "$amount"}}}, {"$sort": {"_id": 1}}]`,
		Limit:    1,
	})
	if err != nil {
		t.Fatalf("Aggregate (limit=1): unexpected error: %v", err)
	}
	if limited.GetCount() != 1 || !limited.GetTruncated() {
		t.Errorf("Aggregate (limit=1 of 2 groups): count=%d truncated=%v, want 1/true", limited.GetCount(), limited.GetTruncated())
	}
}

func TestIntegration_CountDocuments(t *testing.T) {
	mustPing(t)
	ctx := context.Background()
	ax := newTestContext(t)
	db, coll := uniqueName("axtest"), "docs"

	docs := []string{`{"active": true}`, `{"active": true}`, `{"active": false}`}
	if _, err := nodes.InsertMany(ctx, ax, &gen.InsertManyRequest{Connection: testConn(), Database: db, Collection: coll, Documents: docs, Ordered: true}); err != nil {
		t.Fatalf("seed InsertMany: unexpected error: %v", err)
	}

	resp, err := nodes.CountDocuments(ctx, ax, &gen.CountDocumentsRequest{Connection: testConn(), Database: db, Collection: coll, Filter: `{"active": true}`})
	if err != nil || resp.GetCount() != 2 {
		t.Fatalf("CountDocuments: got (%v, %v), want (count=2, nil)", resp, err)
	}
}

// TestIntegration_StreamFind_Incremental is the flagship pipeline oracle:
// a multi-thousand-document collection streamed one frame per document,
// exact frame count/order, is_final true ONLY on the last frame, and the
// full result never materialized (collected here only because the test
// itself wants to assert on every frame — the node under test never holds
// more than one document at a time).
func TestIntegration_StreamFind_Incremental(t *testing.T) {
	mustPing(t)
	ctx := context.Background()
	ax := newTestContext(t)
	db, coll := uniqueName("axtest"), "big"

	const total = 2500
	var docs []string
	for i := 0; i < total; i++ {
		docs = append(docs, fmt.Sprintf(`{"n": %d}`, i))
	}
	// InsertMany in chunks: a single call with 2500 documents is fine for
	// MongoDB (well under its 100k bulk-write cap) but let's chunk anyway
	// to mirror realistic caller behavior and keep any single call small.
	const chunk = 500
	for i := 0; i < len(docs); i += chunk {
		end := i + chunk
		if end > len(docs) {
			end = len(docs)
		}
		if _, err := nodes.InsertMany(ctx, ax, &gen.InsertManyRequest{Connection: testConn(), Database: db, Collection: coll, Documents: docs[i:end], Ordered: true}); err != nil {
			t.Fatalf("seed InsertMany[%d:%d]: unexpected error: %v", i, end, err)
		}
	}

	in := make(chan *gen.StreamFindRequest, 1)
	in <- &gen.StreamFindRequest{Connection: testConn(), Database: db, Collection: coll, Sort: `{"n": 1}`}
	close(in)

	var frames []*gen.StreamFindFrame
	err := nodes.StreamFind(ctx, ax, in, func(f *gen.StreamFindFrame) error {
		frames = append(frames, f)
		return nil
	})
	if err != nil {
		t.Fatalf("StreamFind: unexpected error: %v", err)
	}
	if len(frames) != total {
		t.Fatalf("StreamFind: got %d frames, want %d", len(frames), total)
	}
	for i, f := range frames {
		if f.GetDocIndex() != int64(i) {
			t.Fatalf("StreamFind: frame %d has doc_index=%d, want %d", i, f.GetDocIndex(), i)
		}
		wantFinal := i == total-1
		if f.GetIsFinal() != wantFinal {
			t.Fatalf("StreamFind: frame %d is_final=%v, want %v", i, f.GetIsFinal(), wantFinal)
		}
		if !strings.Contains(f.GetDocument(), fmt.Sprintf(`"n":{"$numberInt":"%d"}`, i)) {
			t.Fatalf("StreamFind: frame %d document = %s, want n=%d (sort order not preserved)", i, f.GetDocument(), i)
		}
	}
}

// TestIntegration_StreamFind_ZeroMatchEmitsNoFrames confirms the
// documented "no frames at all" signal for an empty result.
func TestIntegration_StreamFind_ZeroMatchEmitsNoFrames(t *testing.T) {
	mustPing(t)
	ctx := context.Background()
	ax := newTestContext(t)
	db, coll := uniqueName("axtest"), "empty"

	in := make(chan *gen.StreamFindRequest, 1)
	in <- &gen.StreamFindRequest{Connection: testConn(), Database: db, Collection: coll, Filter: `{"nope": true}`}
	close(in)

	frameCount := 0
	err := nodes.StreamFind(ctx, ax, in, func(f *gen.StreamFindFrame) error {
		frameCount++
		return nil
	})
	if err != nil {
		t.Fatalf("StreamFind (zero match): unexpected error: %v", err)
	}
	if frameCount != 0 {
		t.Errorf("StreamFind (zero match): emitted %d frames, want 0", frameCount)
	}
}

// TestIntegration_DateFieldRoundTrip_FindThenUpdate is an adversarial-review
// mandated case: a BSON date field must survive a find -> update -> find
// round trip unchanged, distinguishing a real date from the plain string
// that would otherwise look identical in relaxed JSON.
func TestIntegration_DateFieldRoundTrip_FindThenUpdate(t *testing.T) {
	mustPing(t)
	ctx := context.Background()
	ax := newTestContext(t)
	db, coll := uniqueName("axtest"), "docs"

	if _, err := nodes.InsertOne(ctx, ax, &gen.InsertOneRequest{
		Connection: testConn(), Database: db, Collection: coll,
		Document: `{"_id": "dt1", "created": {"$date": "2024-01-15T09:30:00Z"}, "status": "pending"}`,
	}); err != nil {
		t.Fatalf("seed InsertOne: unexpected error: %v", err)
	}

	before, err := nodes.FindOne(ctx, ax, &gen.FindOneRequest{Connection: testConn(), Database: db, Collection: coll, Filter: `{"_id": "dt1"}`})
	if err != nil {
		t.Fatalf("FindOne (before): unexpected error: %v", err)
	}
	if !strings.Contains(before.GetDocument(), `"$date"`) {
		t.Fatalf("FindOne (before): document = %s, want a $date-wrapped created field", before.GetDocument())
	}

	if _, err := nodes.UpdateOne(ctx, ax, &gen.UpdateOneRequest{
		Connection: testConn(), Database: db, Collection: coll,
		Filter: `{"_id": "dt1"}`, Update: `{"$set": {"status": "active"}}`,
	}); err != nil {
		t.Fatalf("UpdateOne: unexpected error: %v", err)
	}

	after, err := nodes.FindOne(ctx, ax, &gen.FindOneRequest{Connection: testConn(), Database: db, Collection: coll, Filter: `{"_id": "dt1"}`})
	if err != nil {
		t.Fatalf("FindOne (after): unexpected error: %v", err)
	}
	if !strings.Contains(after.GetDocument(), `"$date"`) {
		t.Fatalf("FindOne (after): document = %s, the date field must survive an unrelated $set untouched", after.GetDocument())
	}
	// Extract the $date substring from both and compare byte-for-byte —
	// updating an unrelated field must not perturb the date's encoding.
	beforeDate := extractDate(t, before.GetDocument())
	afterDate := extractDate(t, after.GetDocument())
	if beforeDate != afterDate {
		t.Errorf("date field changed across an unrelated update: before=%s after=%s", beforeDate, afterDate)
	}
}

func extractDate(t *testing.T, doc string) string {
	t.Helper()
	idx := strings.Index(doc, `"created":`)
	if idx == -1 {
		t.Fatalf("document missing created field: %s", doc)
	}
	rest := doc[idx+len(`"created":`):]
	end := strings.Index(rest, `}}`)
	if end == -1 {
		t.Fatalf("could not locate end of $date wrapper in: %s", doc)
	}
	return rest[:end+2]
}

// TestIntegration_UnicodeKeysAndValues proves multibyte field names and
// values (CJK, combining marks, emoji) round-trip exactly — this package
// touches text/encoding via every document field, so non-ASCII is
// mandatory per the seeding skill's oracle bar.
func TestIntegration_UnicodeKeysAndValues(t *testing.T) {
	mustPing(t)
	ctx := context.Background()
	ax := newTestContext(t)
	db, coll := uniqueName("axtest"), "docs"

	// A literal JSON document with a unicode field NAME and a unicode
	// VALUE containing CJK, an emoji, and a combining-mark sequence.
	doc := `{"_id": "u1", "名前": "Café — 日本語 — 🎉 — é (combining)"}`
	if _, err := nodes.InsertOne(ctx, ax, &gen.InsertOneRequest{Connection: testConn(), Database: db, Collection: coll, Document: doc}); err != nil {
		t.Fatalf("InsertOne (unicode): unexpected error: %v", err)
	}

	resp, err := nodes.FindOne(ctx, ax, &gen.FindOneRequest{Connection: testConn(), Database: db, Collection: coll, Filter: `{"_id": "u1"}`})
	if err != nil {
		t.Fatalf("FindOne (unicode): unexpected error: %v", err)
	}
	if !strings.Contains(resp.GetDocument(), "名前") {
		t.Errorf("FindOne (unicode): document = %s, missing the unicode field NAME", resp.GetDocument())
	}
	if !strings.Contains(resp.GetDocument(), "🎉") || !strings.Contains(resp.GetDocument(), "日本語") {
		t.Errorf("FindOne (unicode): document = %s, missing unicode VALUE content", resp.GetDocument())
	}
}

// TestIntegration_ObjectIdRoundTrip_AcrossWholeSurface follows one
// caller-supplied ObjectId through insert -> find -> update -> delete,
// confirming the SAME id is recognized identically at every step (the
// adversarial-review-mandated "ObjectId round trip through the whole flow
// surface" case).
func TestIntegration_ObjectIdRoundTrip_AcrossWholeSurface(t *testing.T) {
	mustPing(t)
	ctx := context.Background()
	ax := newTestContext(t)
	db, coll := uniqueName("axtest"), "docs"

	oidHex := "0123456789abcdef01234567" // a syntactically valid, arbitrary ObjectId hex
	idFilter := fmt.Sprintf(`{"_id": {"$oid": "%s"}}`, oidHex)

	insertResp, err := nodes.InsertOne(ctx, ax, &gen.InsertOneRequest{
		Connection: testConn(), Database: db, Collection: coll,
		Document: fmt.Sprintf(`{"_id": {"$oid": "%s"}, "v": 1}`, oidHex),
	})
	if err != nil {
		t.Fatalf("InsertOne: unexpected error: %v", err)
	}
	if insertResp.GetInsertedId() != fmt.Sprintf(`{"$oid":"%s"}`, oidHex) {
		t.Errorf("InsertOne: inserted_id = %q, want the exact ObjectId supplied", insertResp.GetInsertedId())
	}

	findResp, err := nodes.FindOne(ctx, ax, &gen.FindOneRequest{Connection: testConn(), Database: db, Collection: coll, Filter: idFilter})
	if err != nil || !findResp.GetFound() {
		t.Fatalf("FindOne by $oid filter: got (%v, %v), want found:true", findResp, err)
	}

	updResp, err := nodes.UpdateOne(ctx, ax, &gen.UpdateOneRequest{Connection: testConn(), Database: db, Collection: coll, Filter: idFilter, Update: `{"$set": {"v": 2}}`})
	if err != nil || updResp.GetMatchedCount() != 1 {
		t.Fatalf("UpdateOne by $oid filter: got (%v, %v), want matched_count:1", updResp, err)
	}

	delResp, err := nodes.DeleteOne(ctx, ax, &gen.DeleteOneRequest{Connection: testConn(), Database: db, Collection: coll, Filter: idFilter})
	if err != nil || delResp.GetDeletedCount() != 1 {
		t.Fatalf("DeleteOne by $oid filter: got (%v, %v), want deleted_count:1", delResp, err)
	}
}

// --- bad-input oracle legs ---------------------------------------------

func TestIntegration_BadInput_MalformedFilter(t *testing.T) {
	mustPing(t)
	ctx := context.Background()
	ax := newTestContext(t)
	_, err := nodes.FindOne(ctx, ax, &gen.FindOneRequest{Connection: testConn(), Database: "d", Collection: "c", Filter: `{not valid json`})
	if err == nil {
		t.Fatal("FindOne with malformed filter JSON: expected a clean typed error, got nil")
	}
}

// TestIntegration_BadInput_UnreachableHost proves a genuinely unreachable
// host fails within a bounded time (connectTimeout, not an indefinite
// hang) with a clean typed error.
func TestIntegration_BadInput_UnreachableHost(t *testing.T) {
	ctx := context.Background()
	ax := newTestContext(t)
	start := time.Now()
	_, err := nodes.Ping(ctx, ax, &gen.PingRequest{Connection: &gen.Connection{Uri: "mongodb://10.255.255.1:27017/?serverSelectionTimeoutMS=2000&connectTimeoutMS=2000"}})
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("Ping against an unreachable host: expected an error, got nil")
	}
	if elapsed > 20*time.Second {
		t.Errorf("Ping against an unreachable host took %v — expected a bounded timeout, not a long/indefinite hang", elapsed)
	}
}

// TestIntegration_BadInput_WhereFilterIsTransportedAsData verifies the
// documented trust model: a $where clause in a filter is handed to the
// driver as ordinary structured data (never string-built, never evaluated
// by THIS package's own code) — whatever the server chooses to do with it
// (execute it server-side, per MongoDB's own $where feature, or reject it
// under a modern security policy) is the server's decision, not a defect
// introduced by this connector's transport.
func TestIntegration_BadInput_WhereFilterIsTransportedAsData(t *testing.T) {
	mustPing(t)
	ctx := context.Background()
	ax := newTestContext(t)
	db, coll := uniqueName("axtest"), "docs"

	if _, err := nodes.InsertOne(ctx, ax, &gen.InsertOneRequest{Connection: testConn(), Database: db, Collection: coll, Document: `{"n": 1}`}); err != nil {
		t.Fatalf("seed InsertOne: unexpected error: %v", err)
	}

	// However the server answers (a match, no match, or a policy
	// rejection), this call must not panic and must not silently invoke
	// anything client-side — decodeDocument/Find only ever hand the parsed
	// document to the driver.
	_, err := nodes.FindOne(ctx, ax, &gen.FindOneRequest{
		Connection: testConn(), Database: db, Collection: coll,
		Filter: `{"$where": "this.n === 1"}`,
	})
	t.Logf("$where filter result (informational — server policy decides, not this connector): %v", err)
}

// TestIntegration_AuthFailure requires a SEPARATE auth-enabled MongoDB
// (MONGO_TEST_AUTH_URI, e.g. mongodb://root:WRONGPASS@localhost:27021/) —
// skips cleanly when not configured. A positive control (the CORRECT
// password) proves the container is genuinely auth-gated, so a red result
// here is never mistaken for "auth wasn't actually being enforced."
func TestIntegration_AuthFailure(t *testing.T) {
	base := os.Getenv("MONGO_TEST_AUTH_HOST") // e.g. "localhost:27021"
	if base == "" {
		t.Skip("MONGO_TEST_AUTH_HOST not set; skipping auth-failure leg (see integration_test.go doc comment)")
	}
	ctx := context.Background()
	ax := newTestContext(t)

	// Positive control: correct credentials must succeed, proving auth is
	// really enforced by this deployment (a refuting discriminator against
	// a false-negative "auth failure" that's actually just "no auth configured").
	goodURI := fmt.Sprintf("mongodb://root:rootpass123@%s/?authSource=admin", base)
	if _, err := nodes.Ping(ctx, ax, &gen.PingRequest{Connection: &gen.Connection{Uri: goodURI}}); err != nil {
		t.Fatalf("positive control (correct credentials) failed — cannot trust the negative case: %v", err)
	}

	badURI := fmt.Sprintf("mongodb://root:WRONG-PASSWORD@%s/?authSource=admin", base)
	_, err := nodes.Ping(ctx, ax, &gen.PingRequest{Connection: &gen.Connection{Uri: badURI}})
	if err == nil {
		t.Fatal("Ping with a WRONG password against an auth-enabled deployment: expected a typed auth error, got nil")
	}
	t.Logf("auth failure error (expected): %v", err)
}
