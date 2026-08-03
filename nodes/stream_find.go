package nodes

import (
	"context"
	"fmt"
	"strings"

	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"christiangeorgelucas/mongo-connector/axiom"
	gen "christiangeorgelucas/mongo-connector/gen"
)

// StreamFind finds documents matching a filter and streams them one at a
// time off a real server-side cursor — the unbounded-result-set answer.
// The full result set is never materialized in memory at once, unlike
// Find.
func StreamFind(ctx context.Context, ax axiom.Context, in <-chan *gen.StreamFindRequest, emit func(*gen.StreamFindFrame) error) error {
	for input := range in {
		if err := streamOneFind(ctx, ax, input, emit); err != nil {
			return err
		}
	}
	return nil
}

func streamOneFind(ctx context.Context, ax axiom.Context, input *gen.StreamFindRequest, emit func(*gen.StreamFindFrame) error) error {
	database := strings.TrimSpace(input.GetDatabase())
	collection := strings.TrimSpace(input.GetCollection())
	if database == "" || collection == "" {
		return fmt.Errorf("database and collection are required")
	}

	filter, err := decodeDocument(input.GetFilter())
	if err != nil {
		return fmt.Errorf("filter: %w", err)
	}
	projection, err := decodeDocument(input.GetProjection())
	if err != nil {
		return fmt.Errorf("projection: %w", err)
	}
	sort, err := decodeDocument(input.GetSort())
	if err != nil {
		return fmt.Errorf("sort: %w", err)
	}

	client, err := openClient(ctx, ax, input.GetConnection())
	if err != nil {
		return err
	}
	defer client.Disconnect(context.Background())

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
	if input.GetLimit() > 0 {
		opts.SetLimit(int64(input.GetLimit()))
	}
	if input.GetBatchSize() > 0 {
		opts.SetBatchSize(input.GetBatchSize())
	}

	// Deliberately no artificial per-call timeout beyond the
	// connect-validation already done in openClient: cursor iteration runs
	// under the platform's own pipeline stream ceiling (ctx), not a fixed
	// node-side one, so a legitimately large stream isn't cut short.
	cur, err := client.Database(database).Collection(collection).Find(ctx, filter, opts)
	if err != nil {
		return fmt.Errorf("finding documents: %w", mapOpError(err))
	}
	defer cur.Close(ctx)

	// Buffer exactly one document ahead so we know, when emitting document
	// N, whether it is the last one (is_final) without materializing the
	// whole result — only ever one document of lookahead is held at a
	// time. Decode document N to a string BEFORE peeking ahead: cur.Next
	// overwrites cur.Current with the next document's bytes.
	hasNext := cur.Next(ctx)
	var docIndex int64
	for hasNext {
		doc, err := rawToEJSON(cur.Current)
		if err != nil {
			return err
		}
		hasNext = cur.Next(ctx)
		frame := &gen.StreamFindFrame{
			Document: doc,
			DocIndex: docIndex,
			IsFinal:  !hasNext,
		}
		if err := emit(frame); err != nil {
			return err
		}
		docIndex++
	}
	if err := cur.Err(); err != nil {
		return fmt.Errorf("iterating results: %w", mapOpError(err))
	}
	return nil
}
