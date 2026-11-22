package cleanse

import "github.com/ericx057/supercluster-dataplane/data/adapter/core"

type SchemaResolver interface {
	Column(sourceID, object, column string) (core.SchemaColumn, bool, error)
}
