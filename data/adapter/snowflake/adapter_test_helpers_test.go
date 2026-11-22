package snowflake_test

import "os"

func osCreate(path string) (*os.File, error) {
	return os.Create(path) //nolint:gosec // path is constructed in t.TempDir()
}
