package failuredomain

import (
	"fmt"
	"slices"

	"github.com/canonical/lxd/lxd/internal/func/iterutil"
	"github.com/canonical/lxd/shared"
)

// ParseFailureDomains splits an instances.placement.failure_domain.exclude config value into its
// individual domain names, trimming whitespace around each and dropping empty entries.
func ParseFailureDomains(raw string) []string {
	parts := shared.SplitNTrimSpace(raw, ",", -1, true)

	return slices.DeleteFunc(parts, func(name string) bool { return name == "" })
}

// ValidateFailureDomains returns an error identifying every entry in names not present in known.
// An empty names is always valid.
func ValidateFailureDomains(known map[string]struct{}, names []string) error {
	isUnknown := func(name string) bool {
		_, ok := known[name]
		return !ok
	}

	unknown := slices.Collect(iterutil.Filter(slices.Values(names), isUnknown))
	if len(unknown) > 0 {
		return fmt.Errorf("%q are not known failure domains", unknown)
	}

	return nil
}
