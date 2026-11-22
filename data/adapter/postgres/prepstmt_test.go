package postgres

import (
	"testing"
)

func TestPrepStmtName_DeterministicHex(t *testing.T) {
	t.Parallel()

	sql := `SELECT "id","email" FROM "users" WHERE "id" = $1`
	name1 := PrepStmtName(sql)
	name2 := PrepStmtName(sql)

	if name1 != name2 {
		t.Errorf("PrepStmtName not deterministic: got %q and %q", name1, name2)
	}
	if len(name1) != len("pg_")+8 {
		t.Errorf("PrepStmtName length: got %d, want %d (prefix+8)", len(name1), len("pg_")+8)
	}
	if name1[:3] != "pg_" {
		t.Errorf("PrepStmtName: expected pg_ prefix, got %q", name1[:3])
	}
}

func TestPrepStmtName_DifferentSQLDifferentName(t *testing.T) {
	t.Parallel()

	name1 := PrepStmtName(`SELECT "id" FROM "users" WHERE "id" = $1`)
	name2 := PrepStmtName(`SELECT "id" FROM "orders" WHERE "id" = $1`)

	if name1 == name2 {
		t.Errorf("different SQL produced same statement name: %q", name1)
	}
}

func TestPrepStmtName_OnlyHexChars(t *testing.T) {
	t.Parallel()

	name := PrepStmtName(`SELECT * FROM "t"`)
	hex := name[3:]
	for _, c := range hex {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			t.Errorf("non-hex char %q in stmt name suffix %q", c, hex)
		}
	}
}
