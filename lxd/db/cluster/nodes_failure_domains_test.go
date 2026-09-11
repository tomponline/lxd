package cluster

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/canonical/lxd/lxd/db/query"
)

func TestGetNodesFailureDomainNames(t *testing.T) {
	db := newDB(t)
	addNode(t, db, "1.2.3.4:666", 1, 1)
	addNode(t, db, "5.6.7.8:666", 1, 1)

	err := query.Transaction(context.Background(), db, func(ctx context.Context, tx *sql.Tx) error {
		// No member has a failure domain yet.
		domains, err := GetNodesFailureDomainNames(ctx, tx)
		require.NoError(t, err)
		assert.Empty(t, domains)

		_, err = tx.Exec("INSERT INTO nodes_failure_domains (name) VALUES ('foo')")
		require.NoError(t, err)

		_, err = tx.Exec("UPDATE nodes SET failure_domain_id = 1 WHERE address = '1.2.3.4:666'")
		require.NoError(t, err)

		var id int64
		err = tx.QueryRow("SELECT id FROM nodes WHERE address = '1.2.3.4:666'").Scan(&id)
		require.NoError(t, err)

		// Only the member with a failure domain is listed.
		domains, err = GetNodesFailureDomainNames(ctx, tx)
		require.NoError(t, err)
		assert.Equal(t, map[int64]string{id: "foo"}, domains)

		return nil
	})
	require.NoError(t, err)
}
