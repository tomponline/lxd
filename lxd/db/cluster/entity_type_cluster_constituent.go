package cluster

import (
	"fmt"

	"github.com/canonical/lxd/lxd/db/query"
)

type entityTypeClusterConstituent struct {
	entityTypeCommon
}

func (e entityTypeClusterConstituent) code() int64 {
	return entityTypeCodeClusterConstituent
}

func (e entityTypeClusterConstituent) allURLsQuery() string {
	return fmt.Sprintf(`SELECT %d, id, '', '', json_array(name) FROM constituents`, e.code())
}

func (e entityTypeClusterConstituent) urlsByIDsQuery(ids ...int64) string {
	return e.allURLsQuery() + " WHERE id IN " + query.IntParams(ids...)
}

func (e entityTypeClusterConstituent) idFromURLQuery() string {
	return `SELECT ?, id FROM constituents WHERE '' = ? AND '' = ? AND name = ?`
}

func (e entityTypeClusterConstituent) onDeleteTriggerSQL() (name string, sql string) {
	return standardOnDeleteTriggerSQL("on_constituent_delete", "constituents", e.code())
}
