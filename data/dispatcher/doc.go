// Package dispatcher routes an agent request through the gates to a registered adapter.
//
// DATA_INTENT is committed through the outbox before any adapter contact, and every
// intent ends in exactly one DataResult, DataDenied or dead-letter entry.
package dispatcher
