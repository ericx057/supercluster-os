package result

import "github.com/ericx057/supercluster-dataplane/data/adapter/core"

type Processed struct {
	Result       core.Result
	Rows         []Row
	Stats        StageStats
	Cursor       string
	PerRowHashes []string
}

func NewProcessed(in core.Result) Processed {
	out := in
	if len(in.RedactedColumns) > 0 {
		cp := make([]string, len(in.RedactedColumns))
		copy(cp, in.RedactedColumns)
		out.RedactedColumns = cp
	}
	return Processed{Result: out}
}
