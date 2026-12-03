package openvswitch

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/canonical/lxd/shared"
)

// ProviderHostOVS describes the local bridge and port mappings for one uplink.
type ProviderHostOVS struct {
	ID          int64
	Name        string
	Parent      string
	Integration string
	Redirect    string
}

// providerVS runs a bounded transaction against the local OVS database.
func providerVS(args ...string) (string, error) {
	return shared.RunCommand(context.TODO(), "ovs-vsctl", append([]string{"--timeout=10"}, args...)...)
}

// providerMappings merges owned entries while preserving mappings configured by other providers.
func providerMappings(current []string, pairs []string, separator string, remove bool, owned bool) ([]string, error) {
	result := slices.Clone(current)
	for _, pair := range pairs {
		key, _, _ := strings.Cut(pair, separator)
		found := false
		for _, existing := range result {
			name, _, _ := strings.Cut(existing, separator)
			if name != key {
				continue
			}

			if !remove && (!owned || existing != pair) {
				return nil, fmt.Errorf("OVS mapping %q already exists", existing)
			}

			found = true
		}

		if remove {
			result = slices.DeleteFunc(result, func(s string) bool { return s == pair })
		} else if !found {
			result = append(result, pair)
		}
	}

	return result, nil
}

// ProviderHostApply updates the redirect port, empty transit bridge and OVS mappings atomically.
func (o *OVS) ProviderHostApply(host ProviderHostOVS, remove bool) error {
	ovnBridgeMappingMutex.Lock()
	defer ovnBridgeMappingMutex.Unlock()

	transit := "bgp-" + host.Name + "-t"
	iface := "bgp-" + host.Name
	peer := iface + "-b"
	owner := strconv.FormatInt(host.ID, 10)
	exists, err := o.BridgeExists(transit)
	if err != nil {
		return err
	}

	if exists {
		value, err := providerVS("--if-exists", "get", "Bridge", transit, "external_ids:lxd-uplink-id")
		if err != nil {
			return err
		}

		if strings.Trim(strings.TrimSpace(value), `"`) != owner {
			if remove {
				return nil
			}

			return fmt.Errorf("Transit bridge %q belongs to another owner", transit)
		}
	} else if remove {
		return nil
	}

	var txn providerTxn
	if exists {
		txn.guard("Bridge", transit, "external_ids:lxd-uplink-id="+owner)
	} else {
		txn.command("add-br", transit)
		txn.command("set", "Bridge", transit, "external_ids:lxd-uplink-id="+owner)
	}

	var mappingConditions []string
	for _, m := range []struct {
		key   string
		sep   string
		pairs []string
	}{
		{"ovn-bridge-mappings", ":", []string{iface + ":" + host.Parent, "transit-" + host.Name + ":" + transit}},
		{"dynamic-routing-port-mapping", "=", []string{iface + "=" + iface}},
	} {
		value, err := providerVS("--if-exists", "get", "Open_vSwitch", ".", "external_ids:"+m.key)
		if err != nil {
			return err
		}

		// Guard the exact input used to compute the replacement, including the absence of a key.
		value = strings.TrimSpace(value)
		condition := "external_ids:" + m.key + "=" + value
		if value == "" {
			condition = "external_ids:" + m.key + "{=}[]"
		}

		mappingConditions = append(mappingConditions, condition)
		value, err = unquote(value)
		if err != nil {
			return err
		}

		var current []string
		if value != "" {
			current = strings.Split(value, ",")
		}

		updated, err := providerMappings(current, m.pairs, m.sep, remove, exists)
		if err != nil {
			return err
		}

		if slices.Equal(current, updated) {
			continue
		}

		if len(updated) == 0 {
			txn.command("remove", "Open_vSwitch", ".", "external_ids", m.key)
		} else {
			txn.command("set", "Open_vSwitch", ".", "external_ids:"+m.key+"="+strconv.Quote(strings.Join(updated, ",")))
		}
	}

	if exists {
		txn.guard("Port", peer, "external_ids:lxd-uplink-id="+owner)
	} else {
		txn.command("add-port", host.Integration, peer)
		txn.command("set", "Port", peer, "external_ids:lxd-uplink-id="+owner)
	}

	if remove {
		txn.command("del-port", host.Integration, peer)
		txn.command("del-br", transit)
	} else {
		txn.command("set", "Interface", peer, "external_ids:iface-id="+host.Redirect)
	}

	var guarded providerTxn
	guarded.guard("Open_vSwitch", ".", mappingConditions...)
	guarded.command(txn...)
	_, err = providerVS(guarded...)
	return err
}
