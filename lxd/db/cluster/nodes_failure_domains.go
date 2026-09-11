package cluster

import (
	"context"
	"database/sql"

	"github.com/canonical/lxd/lxd/db/query"
)

// GetNodesFailureDomainNames returns the failure domain name of every cluster member that has one
// assigned, by member ID.
func GetNodesFailureDomainNames(ctx context.Context, tx *sql.Tx) (map[int64]string, error) {
	stmt := "SELECT nodes.id, nodes_failure_domains.name FROM nodes JOIN nodes_failure_domains ON nodes.failure_domain_id = nodes_failure_domains.id"

	domains := map[int64]string{}
	err := query.Scan(ctx, tx, stmt, func(scan func(dest ...any) error) error {
		var id int64
		var name string
		err := scan(&id, &name)
		if err != nil {
			return err
		}

		domains[id] = name

		return nil
	})
	if err != nil {
		return nil, err
	}

	return domains, nil
}
