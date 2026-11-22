package base

import (
	"context"
	"errors"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const sampleDefault = 100

// Above this document count the per-collection sample is capped at 1%.
const largeCollectionThreshold = 10000

// SampleSize returns >= 1 whenever configured > 0; collectionCount <= 0 means unknown.
func SampleSize(configured, collectionCount int) int {
	if configured <= 0 {
		return sampleDefault
	}
	if collectionCount <= 0 {
		return configured
	}
	if collectionCount > largeCollectionThreshold {
		onePct := collectionCount / 100
		if onePct < 1 {
			onePct = 1
		}
		if onePct < configured {
			return onePct
		}
		return configured
	}
	if collectionCount < configured {
		return collectionCount
	}
	return configured
}

type CollectionInfo struct {
	Name string
	// EstimatedCount <= 0 means unknown.
	EstimatedCount int
}

type CollectionLister interface {
	ListCollections(ctx context.Context) ([]CollectionInfo, error)
}

type SampleFetcher interface {
	SampleCollection(ctx context.Context, info CollectionInfo, sampleSize int) ([]core.SchemaColumn, error)
}

// SampledIntrospect discards the partial schema on any failure; ctx cancellation is QUERY_TIMEOUT.
func SampledIntrospect(
	ctx context.Context,
	tenantID, sourceID string,
	adapterID core.AdapterID,
	lister CollectionLister,
	sampler SampleFetcher,
	configuredSampleSize int,
) (core.Schema, error) {
	if lister == nil || sampler == nil {
		return core.Schema{}, core.New(core.INVALID_QUERY, "introspect_nil_dependency")
	}
	if err := ctx.Err(); err != nil {
		return core.Schema{}, core.Wrap(core.QUERY_TIMEOUT, err)
	}

	collections, err := lister.ListCollections(ctx)
	if err != nil {
		if isCtxErr(err) {
			return core.Schema{}, core.Wrap(core.QUERY_TIMEOUT, err)
		}
		return core.Schema{}, core.Wrap(core.INTERNAL_ERROR, err)
	}

	objects := make([]core.SchemaObject, 0, len(collections))
	for _, info := range collections {
		if err := ctx.Err(); err != nil {
			return core.Schema{}, core.Wrap(core.QUERY_TIMEOUT, err)
		}
		size := SampleSize(configuredSampleSize, info.EstimatedCount)
		cols, sampleErr := sampler.SampleCollection(ctx, info, size)
		if sampleErr != nil {
			if isCtxErr(sampleErr) {
				return core.Schema{}, core.Wrap(core.QUERY_TIMEOUT, sampleErr)
			}
			return core.Schema{}, core.Wrap(core.INTERNAL_ERROR, sampleErr)
		}
		objects = append(objects, core.SchemaObject{
			Name:    info.Name,
			Kind:    "collection",
			Columns: cols,
		})
	}

	return core.Schema{
		TenantID:    tenantID,
		SourceID:    sourceID,
		AdapterID:   adapterID,
		RefreshedAt: time.Now(),
		Objects:     objects,
	}, nil
}

func isCtxErr(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}
