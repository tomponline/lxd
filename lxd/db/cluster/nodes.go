package cluster

import (
	"context"
	"database/sql"
)

//go:generate -command mapper lxd-generate db mapper -t nodes.mapper.go
//go:generate mapper reset -i -b "//go:build linux && cgo && !agent"
//
//go:generate mapper stmt -e node id
//
//go:generate goimports -w nodes.mapper.go
//go:generate goimports -w nodes.interface.mapper.go

// Node represents a LXD cluster node.
type Node struct {
	ID   int
	Name string
}

// NodeFilter specifies potential query parameter fields.
type NodeFilter struct {
	Name *string
}

// GetNodeName returns the name of the cluster member with the given ID.
func GetNodeName(ctx context.Context, tx *sql.Tx, id int64) (string, error) {
	var name string
	err := tx.QueryRowContext(ctx, "SELECT name FROM nodes WHERE id = ?", id).Scan(&name)
	return name, err
}
