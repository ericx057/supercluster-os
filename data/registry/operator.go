package registry

import "context"

type operatorKey struct{}

func WithOperator(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, operatorKey{}, id)
}

func operatorFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v := ctx.Value(operatorKey{})
	if v == nil {
		return ""
	}
	id, _ := v.(string)
	return id
}
