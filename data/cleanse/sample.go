package cleanse

import "context"

type SampleSource interface {
	Sample(ctx context.Context, object string, columns []string, limit int) ([]Row, error)
}
