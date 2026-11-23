package cluster

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"

	"github.com/canonical/lxd/lxd/db/query"
	"github.com/canonical/lxd/shared/api"
)

// ConstituentType is the string representation of a constituent's integer type code.
type ConstituentType string

const constituentTypeDPU int64 = 1

// ScanInteger implements [query.IntegerScanner] for [ConstituentType].
func (c *ConstituentType) ScanInteger(code int64) error {
	if code != constituentTypeDPU {
		return fmt.Errorf("Unknown constituent type %d", code)
	}

	*c = api.ConstituentTypeDPU
	return nil
}

// Scan implements [sql.Scanner] for [ConstituentType].
func (c *ConstituentType) Scan(value any) error {
	return query.ScanValue(value, c, false)
}

// Value implements [driver.Valuer] for [ConstituentType].
func (c ConstituentType) Value() (driver.Value, error) {
	if c != api.ConstituentTypeDPU {
		return nil, fmt.Errorf("Invalid constituent type %q", c)
	}

	return constituentTypeDPU, nil
}

// ConstituentRow represents a joined constituent.
// db:model constituents
type ConstituentRow struct {
	ID         int64           `db:"id"`
	Type       ConstituentType `db:"type"`
	MemberID   int64           `db:"member_id"`
	Name       string          `db:"name"`
	Address    string          `db:"address"`
	IdentityID int64           `db:"identity_id"`
}

// APIName implements [query.APINamer].
func (ConstituentRow) APIName() string {
	return "Constituent"
}

// ConstituentsConfigStore returns the configuration store for constituents.
func ConstituentsConfigStore() *query.EntityConfigStore {
	return &query.EntityConfigStore{
		EntityTable:               "constituents",
		ConfigTable:               "constituents_config",
		ConfigTableEntityIDColumn: "constituent_id",
	}
}

// GetConstituents returns all constituents, ordered by name.
func GetConstituents(ctx context.Context, tx *sql.Tx) ([]ConstituentRow, error) {
	return query.Select[ConstituentRow](ctx, tx, "ORDER BY name")
}

// GetTrustedConstituentIdentities returns the active TLS identity IDs referenced by constituents.
func GetTrustedConstituentIdentities(ctx context.Context, tx *sql.Tx) (map[int64]struct{}, error) {
	const stmt = `
SELECT identities.id
FROM constituents
JOIN identities ON identities.id = constituents.identity_id
WHERE identities.auth_method = ? AND identities.type = ?`

	trusted := make(map[int64]struct{})
	err := query.Scan(ctx, tx, stmt, func(scan func(...any) error) error {
		var id int64
		err := scan(&id)
		if err != nil {
			return err
		}

		trusted[id] = struct{}{}
		return nil
	}, AuthMethod(api.AuthenticationMethodTLS), IdentityType(api.IdentityTypeCertificateConstituent))
	if err != nil {
		return nil, err
	}

	return trusted, nil
}

// ConstituentProbeRow is a constituent and the PEM certificate used to probe it.
type ConstituentProbeRow struct {
	ConstituentRow
	Certificate string
}

// GetConstituentProbeRows returns the member's trusted constituents with their newest certificates.
func GetConstituentProbeRows(ctx context.Context, tx *sql.Tx, memberID int64) ([]ConstituentProbeRow, error) {
	const stmt = `
SELECT c.id, c.type, c.member_id, c.name, c.address, c.identity_id, cert.certificate
FROM constituents AS c
JOIN identities AS i ON i.id = c.identity_id
JOIN certificates AS cert ON cert.id = (
    SELECT MAX(certificate_id) FROM identities_certificates WHERE identity_id = i.id
)
WHERE c.member_id = ? AND i.auth_method = ? AND i.type = ?
ORDER BY c.name`

	var rows []ConstituentProbeRow
	err := query.Scan(ctx, tx, stmt, func(scan func(...any) error) error {
		var row ConstituentProbeRow
		err := scan(append(row.ScanArgs(), &row.Certificate)...)
		if err != nil {
			return err
		}

		rows = append(rows, row)
		return nil
	}, memberID, AuthMethod(api.AuthenticationMethodTLS), IdentityType(api.IdentityTypeCertificateConstituent))
	if err != nil {
		return nil, err
	}

	return rows, nil
}

// GetConstituent returns the constituent with the given name.
func GetConstituent(ctx context.Context, tx *sql.Tx, name string) (*ConstituentRow, error) {
	return query.SelectOne[ConstituentRow](ctx, tx, "WHERE name = ?", name)
}

// ConstituentExistsByNameOrAddress reports whether a constituent uses either the name or address.
func ConstituentExistsByNameOrAddress(ctx context.Context, tx *sql.Tx, name string, address string) (bool, error) {
	var exists bool
	err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM constituents WHERE name = ? OR address = ?)", name, address).Scan(&exists)
	return exists, err
}

// GetPendingConstituentIdentityByName returns the pending TLS identity for a constituent name.
func GetPendingConstituentIdentityByName(ctx context.Context, tx *sql.Tx, name string) (*IdentitiesRow, error) {
	return query.SelectOne[IdentitiesRow](ctx, tx, "WHERE auth_method = ? AND type = ? AND name = ?",
		AuthMethod(api.AuthenticationMethodTLS), IdentityType(api.IdentityTypeCertificateConstituentPending), name)
}

// DeletePendingConstituentIdentitiesByMemberID deletes the pending TLS constituent identities issued by a member.
func DeletePendingConstituentIdentitiesByMemberID(ctx context.Context, tx *sql.Tx, memberID int64) error {
	_, err := tx.ExecContext(ctx, `DELETE FROM identities WHERE auth_method = ? AND type = ? AND json_extract(metadata, '$.member_id') = ?`,
		AuthMethod(api.AuthenticationMethodTLS), IdentityType(api.IdentityTypeCertificateConstituentPending), memberID)
	return err
}

// CreateConstituent inserts a constituent and returns its ID.
func CreateConstituent(ctx context.Context, tx *sql.Tx, row ConstituentRow) (int64, error) {
	return query.Create(ctx, tx, row)
}

// DeleteConstituent removes a constituent and its TLS identity.
func DeleteConstituent(ctx context.Context, tx *sql.Tx, name string) error {
	return query.DeleteOne[ConstituentRow](ctx, tx, "WHERE name = ?", name)
}
