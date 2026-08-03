package nodes

import (
	"context"
	"fmt"
	"strings"

	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"christiangeorgelucas/mongo-connector/axiom"
	gen "christiangeorgelucas/mongo-connector/gen"
)

// InsertMany inserts multiple new documents in one call. See
// InsertManyRequest's doc comment for the at-least-once idempotency hazard
// and the ordered/unordered failure-handling difference. On any failure
// (including a partial failure under ordered=false) this returns a
// structured error; use ordered=false plus your own post-hoc query if you
// need to know exactly which documents succeeded when some fail.
func InsertMany(ctx context.Context, ax axiom.Context, input *gen.InsertManyRequest) (*gen.InsertManyResponse, error) {
	database := strings.TrimSpace(input.GetDatabase())
	collection := strings.TrimSpace(input.GetCollection())
	if database == "" || collection == "" {
		return nil, fmt.Errorf("database and collection are required")
	}
	if len(input.GetDocuments()) == 0 {
		return nil, fmt.Errorf("documents is required and must be non-empty")
	}

	docs := make([]any, 0, len(input.GetDocuments()))
	for i, d := range input.GetDocuments() {
		doc, err := decodeDocument(d)
		if err != nil {
			return nil, fmt.Errorf("documents[%d]: %w", i, err)
		}
		if len(doc) == 0 {
			return nil, fmt.Errorf("documents[%d]: must not be empty", i)
		}
		docs = append(docs, doc)
	}

	client, err := openClient(ctx, ax, input.GetConnection())
	if err != nil {
		return nil, err
	}
	defer client.Disconnect(context.Background())

	opCtx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()

	// Default ordered=true is the server's own default, matching
	// InsertManyRequest.ordered's documented "stop at first failure"
	// semantics when the field is left unset (proto3 bool zero-value is
	// false, so this must be set explicitly rather than relying on the
	// options default).
	opts := options.InsertMany().SetOrdered(input.GetOrdered())
	result, err := client.Database(database).Collection(collection).InsertMany(opCtx, docs, opts)
	if err != nil {
		return nil, fmt.Errorf("inserting documents: %w", mapOpError(err))
	}

	insertedIDs := make([]string, 0, len(result.InsertedIDs))
	for _, id := range result.InsertedIDs {
		s, err := valueToEJSON(id)
		if err != nil {
			return nil, err
		}
		insertedIDs = append(insertedIDs, s)
	}

	return &gen.InsertManyResponse{
		InsertedIds:   insertedIDs,
		InsertedCount: int64(len(insertedIDs)),
	}, nil
}
