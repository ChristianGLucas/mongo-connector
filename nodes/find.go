package nodes

import (
	"context"
	"fmt"
	"strings"

	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"christiangeorgelucas/mongo-connector/axiom"
	gen "christiangeorgelucas/mongo-connector/gen"
)

// Find finds documents matching a filter and returns them in full — a
// BOUNDED result shape (see FindRequest.limit). Use StreamFind instead for
// a result set that may be large.
func Find(ctx context.Context, ax axiom.Context, input *gen.FindRequest) (*gen.FindResponse, error) {
	database := strings.TrimSpace(input.GetDatabase())
	collection := strings.TrimSpace(input.GetCollection())
	if database == "" || collection == "" {
		return nil, fmt.Errorf("database and collection are required")
	}

	filter, err := decodeDocument(input.GetFilter())
	if err != nil {
		return nil, fmt.Errorf("filter: %w", err)
	}
	projection, err := decodeDocument(input.GetProjection())
	if err != nil {
		return nil, fmt.Errorf("projection: %w", err)
	}
	sort, err := decodeDocument(input.GetSort())
	if err != nil {
		return nil, fmt.Errorf("sort: %w", err)
	}

	client, err := openClient(ctx, ax, input.GetConnection())
	if err != nil {
		return nil, err
	}
	defer client.Disconnect(context.Background())

	opCtx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()

	opts := options.Find()
	if len(projection) > 0 {
		opts.SetProjection(projection)
	}
	if len(sort) > 0 {
		opts.SetSort(sort)
	}
	if input.GetSkip() > 0 {
		opts.SetSkip(int64(input.GetSkip()))
	}
	limit := input.GetLimit()
	if limit > 0 {
		// Ask for one more than requested so a genuine truncation (more
		// matches than `limit`) can be distinguished from "the result set
		// had exactly `limit` documents" without a second round-trip.
		opts.SetLimit(int64(limit) + 1)
	}

	cur, err := client.Database(database).Collection(collection).Find(opCtx, filter, opts)
	if err != nil {
		return nil, fmt.Errorf("finding documents: %w", mapOpError(err))
	}
	defer cur.Close(opCtx)

	var documents []string
	var seen int32
	for cur.Next(opCtx) {
		seen++
		if limit > 0 && seen > limit {
			// This is the (limit+1)th document made reachable by the
			// SetLimit(limit+1) lookahead above — its mere existence proves
			// truncation. Don't decode or append it; stop here.
			break
		}
		doc, err := rawToEJSON(cur.Current)
		if err != nil {
			return nil, err
		}
		documents = append(documents, doc)
	}
	truncated := limit > 0 && seen > limit
	if err := cur.Err(); err != nil {
		return nil, fmt.Errorf("iterating results: %w", mapOpError(err))
	}

	return &gen.FindResponse{
		Documents: documents,
		Count:     int64(len(documents)),
		Truncated: truncated,
	}, nil
}
