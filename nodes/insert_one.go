package nodes

import (
	"context"
	"fmt"
	"strings"

	"christiangeorgelucas/mongo-connector/axiom"
	gen "christiangeorgelucas/mongo-connector/gen"
)

// InsertOne inserts one new document. See InsertOneRequest's doc comment
// for the at-least-once idempotency hazard on documents with no
// caller-supplied _id.
func InsertOne(ctx context.Context, ax axiom.Context, input *gen.InsertOneRequest) (*gen.InsertOneResponse, error) {
	database := strings.TrimSpace(input.GetDatabase())
	collection := strings.TrimSpace(input.GetCollection())
	if database == "" || collection == "" {
		return nil, fmt.Errorf("database and collection are required")
	}

	doc, err := decodeDocument(input.GetDocument())
	if err != nil {
		return nil, err
	}
	if len(doc) == 0 {
		return nil, fmt.Errorf("document is required")
	}

	client, err := openClient(ctx, ax, input.GetConnection())
	if err != nil {
		return nil, err
	}
	defer client.Disconnect(context.Background())

	opCtx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()

	result, err := client.Database(database).Collection(collection).InsertOne(opCtx, doc)
	if err != nil {
		return nil, fmt.Errorf("inserting document: %w", mapOpError(err))
	}

	insertedID, err := valueToEJSON(result.InsertedID)
	if err != nil {
		return nil, err
	}

	return &gen.InsertOneResponse{InsertedId: insertedID}, nil
}
