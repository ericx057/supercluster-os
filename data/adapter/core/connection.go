package core

// Connection's ID must be non-empty and stable for its lifetime. Close is idempotent:
// calls after the first return nil.
type Connection interface {
	ID() string
	Close() error
}
