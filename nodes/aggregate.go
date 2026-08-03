package nodes

import (
	"context"
	"fmt"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"

	"christiangeorgelucas/mongo-connector/axiom"
	gen "christiangeorgelucas/mongo-connector/gen"
)

// Aggregate runs a server-side aggregation pipeline and returns its
// results. See AggregateRequest's doc comment: the pipeline is entirely
// caller-authored — this node transports it verbatim and does not build,
// validate, or police stages.
func Aggregate(ctx context.Context, ax axiom.Context, input *gen.AggregateRequest) (*gen.AggregateResponse, error) {
	database := strings.TrimSpace(input.GetDatabase())
	collection := strings.TrimSpace(input.GetCollection())
	if database == "" || collection == "" {
		return nil, fmt.Errorf("database and collection are required")
	}

	pipeline, err := decodePipeline(input.GetPipeline())
	if err != nil {
		return nil, err
	}

	limit := input.GetLimit()
	if limit > 0 {
		// Ask for one more than requested, appended AFTER the caller's own
		// stages, so a genuine truncation can be distinguished from "the
		// pipeline produced exactly `limit` results" below — see
		// AggregateRequest.limit's doc comment for why this convenience
		// stage is not a security control.
		pipeline = append(pipeline, bson.D{{Key: "$limit", Value: int64(limit) + 1}})
	}

	client, err := openClient(ctx, ax, input.GetConnection())
	if err != nil {
		return nil, err
	}
	defer client.Disconnect(context.Background())

	opCtx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()

	cur, err := client.Database(database).Collection(collection).Aggregate(opCtx, pipeline)
	if err != nil {
		return nil, fmt.Errorf("running aggregation pipeline: %w", mapOpError(err))
	}
	defer cur.Close(opCtx)

	var results []string
	var seen int32
	for cur.Next(opCtx) {
		seen++
		if limit > 0 && seen > limit {
			// The (limit+1)th result made reachable by the lookahead
			// $limit stage above — its existence proves truncation. Don't
			// decode or append it.
			break
		}
		doc, err := rawToEJSON(cur.Current)
		if err != nil {
			return nil, err
		}
		results = append(results, doc)
	}
	if err := cur.Err(); err != nil {
		return nil, fmt.Errorf("iterating aggregation results: %w", mapOpError(err))
	}

	return &gen.AggregateResponse{
		Results:   results,
		Count:     int64(len(results)),
		Truncated: limit > 0 && seen > limit,
	}, nil
}
