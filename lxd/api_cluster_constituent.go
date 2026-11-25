package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/google/uuid"

	"github.com/canonical/lxd/lxd/auth"
	"github.com/canonical/lxd/lxd/cluster"
	"github.com/canonical/lxd/lxd/db"
	dbCluster "github.com/canonical/lxd/lxd/db/cluster"
	"github.com/canonical/lxd/lxd/db/operationtype"
	"github.com/canonical/lxd/lxd/db/query"
	"github.com/canonical/lxd/lxd/operations"
	"github.com/canonical/lxd/lxd/request"
	"github.com/canonical/lxd/lxd/response"
	"github.com/canonical/lxd/lxd/util"
	"github.com/canonical/lxd/shared"
	"github.com/canonical/lxd/shared/api"
	"github.com/canonical/lxd/shared/entity"
	"github.com/canonical/lxd/shared/logger"
	"github.com/canonical/lxd/shared/validate"
)

var constituentsCmd = APIEndpoint{
	Path:        "cluster/constituents",
	MetricsType: entity.TypeClusterConstituent,
	Get:         APIEndpointAction{Handler: constituentsGet, AccessHandler: allowAuthenticated},
	Post:        APIEndpointAction{Handler: constituentsPost, AccessHandler: allowPermission(entity.TypeServer, auth.EntitlementCanEdit)},
}

var constituentAcceptCmd = APIEndpoint{
	Path:        "cluster/constituents/accept",
	MetricsType: entity.TypeClusterConstituent,
	Post:        APIEndpointAction{Handler: constituentAccept, AllowUntrusted: true},
}

var constituentCmd = APIEndpoint{
	Path:        "cluster/constituents/{name}",
	MetricsType: entity.TypeClusterConstituent,
	Get:         APIEndpointAction{Handler: constituentGet, AccessHandler: allowAuthenticated},
	Put:         APIEndpointAction{Handler: constituentUpdate, AccessHandler: allowPermission(entity.TypeServer, auth.EntitlementCanEdit)},
	Patch:       APIEndpointAction{Handler: constituentUpdate, AccessHandler: allowPermission(entity.TypeServer, auth.EntitlementCanEdit)},
	Delete:      APIEndpointAction{Handler: constituentDelete, AccessHandler: allowPermission(entity.TypeServer, auth.EntitlementCanEdit)},
}

var constituentStateCmd = APIEndpoint{
	Path:        "cluster/constituents/{name}/state",
	MetricsType: entity.TypeClusterConstituent,
	Get:         APIEndpointAction{Handler: constituentStateGet, AccessHandler: allowAuthenticated},
}

type pendingConstituentMetadata struct {
	dbCluster.PendingTLSMetadata
	MemberID int64                     `json:"member_id"`
	Type     dbCluster.ConstituentType `json:"type"`
}

// swagger:operation GET /1.0/cluster/constituents cluster-constituents cluster_constituents_get
//
//	List constituents
//
//	Returns the URLs of active constituents.
//
//	---
//	responses:
//	  "200":
//	    description: Sync response
//	    schema:
//	      type: object
//	      properties:
//	        metadata:
//	          type: array
//	          items:
//	            type: string
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"

// swagger:operation GET /1.0/cluster/constituents?recursion=1 cluster-constituents cluster_constituents_get_recursion1
//
//	List constituent records
//
//	Returns the records and current state of active constituents.
//
//	---
//	responses:
//	  "200":
//	    description: Sync response
//	    schema:
//	      type: object
//	      properties:
//	        metadata:
//	          type: array
//	          items:
//	            $ref: "#/definitions/ConstituentInfo"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func constituentsGet(d *Daemon, r *http.Request) response.Response {
	recursion, _ := util.IsRecursionRequest(r)
	urls := []string{}
	constituents := []api.ConstituentInfo{}
	remote := []constituentRemoteState{}
	err := d.State().DB.Cluster.Transaction(r.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
		rows, err := dbCluster.GetConstituents(ctx, tx.Tx())
		if err != nil {
			return err
		}

		if recursion == 0 {
			urls = make([]string, 0, len(rows))
			for _, row := range rows {
				urls = append(urls, entity.ConstituentURL(row.Name).String())
			}

			return nil
		}

		if len(rows) == 0 {
			return nil
		}

		members, err := tx.GetNodes(ctx)
		if err != nil {
			return err
		}

		memberNames := make(map[int64]string, len(members))
		membersByID := make(map[int64]db.NodeInfo, len(members))
		for _, member := range members {
			memberNames[member.ID] = member.Name
			membersByID[member.ID] = member
		}

		configs, err := dbCluster.ConstituentsConfigStore().GetAll(ctx, tx.Tx())
		if err != nil {
			return err
		}

		trustedIdentities, err := dbCluster.GetTrustedConstituentIdentities(ctx, tx.Tx())
		if err != nil {
			return err
		}

		localMemberID := tx.GetNodeID()
		constituents = make([]api.ConstituentInfo, 0, len(rows))
		for _, row := range rows {
			_, trusted := trustedIdentities[row.IdentityID]
			constituents = append(constituents, api.ConstituentInfo{
				Constituent: constituentToAPI(row, memberNames[row.MemberID], configs[row.ID]),
				State: api.ConstituentState{
					Trusted:   trusted,
					Reachable: trusted && row.MemberID == localMemberID && d.constituentReachable(row),
				},
			})
			if row.MemberID != localMemberID {
				member, ok := membersByID[row.MemberID]
				if ok {
					remote = append(remote, constituentRemoteState{index: len(constituents) - 1, member: member, name: row.Name})
				}
			}
		}

		return nil
	})
	if err != nil {
		return response.SmartError(err)
	}

	if recursion == 0 {
		return response.SyncResponse(true, urls)
	}

	// Probe results are cached on the constituent's owning member, so fetch the
	// state of remotely owned constituents from their owner, in parallel.
	fetches := make(map[int64][]constituentRemoteState)
	for _, item := range remote {
		fetches[item.member.ID] = append(fetches[item.member.ID], item)
	}

	s := d.State()
	offlineThreshold := time.Duration(0)
	if s.GlobalConfig != nil {
		offlineThreshold = s.GlobalConfig.OfflineThreshold()
	}

	var wg sync.WaitGroup
	for _, group := range fetches {
		wg.Add(1)

		go func(group []constituentRemoteState) {
			defer wg.Done()

			member := group[0].member

			// A member that cannot be reached cannot have answered health
			// checks either, so its constituents stay unreachable.
			if member.IsOffline(offlineThreshold) {
				logger.Warn("Skipping constituent state of offline member", logger.Ctx{"member": member.Name})

				return
			}

			client, err := cluster.Connect(r.Context(), member.Address, s.Endpoints.NetworkCert(), s.ServerCert(), false)
			if err != nil {
				logger.Warn("Failed connecting to constituent owner", logger.Ctx{"member": member.Name, "err": err})

				return
			}

			defer client.Disconnect()

			for _, item := range group {
				state, _, err := client.GetClusterConstituentState(item.name)
				if err != nil {
					logger.Warn("Failed getting constituent state from owning member", logger.Ctx{"constituent": item.name, "member": member.Name, "err": err})

					continue
				}

				constituents[item.index].State = *state
			}
		}(group)
	}

	wg.Wait()

	return response.SyncResponse(true, constituents)
}

// constituentRemoteState names a remotely owned constituent whose state must be
// fetched from the member that owns it.
type constituentRemoteState struct {
	index  int
	member db.NodeInfo
	name   string
}

func constituentToAPI(row dbCluster.ConstituentRow, member string, config map[string]string) api.Constituent {
	return api.Constituent{
		Name:    row.Name,
		Type:    string(row.Type),
		Address: row.Address,
		Member:  member,
		Config:  config,
	}
}

// swagger:operation GET /1.0/cluster/constituents/{name} cluster-constituents cluster_constituent_get
//
//	Get a constituent
//
//	---
//	parameters:
//	  - in: path
//	    name: name
//	    type: string
//	    required: true
//	responses:
//	  "200":
//	    description: Sync response
//	    schema:
//	      type: object
//	      properties:
//	        metadata:
//	          $ref: "#/definitions/Constituent"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "404":
//	    $ref: "#/responses/NotFound"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func constituentGet(d *Daemon, r *http.Request) response.Response {
	var record api.Constituent
	err := d.State().DB.Cluster.Transaction(r.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
		row, err := dbCluster.GetConstituent(ctx, tx.Tx(), r.PathValue("name"))
		if err != nil {
			return err
		}

		member, err := dbCluster.GetNodeName(ctx, tx.Tx(), row.MemberID)
		if err != nil {
			return err
		}

		config, err := dbCluster.ConstituentsConfigStore().GetByEntityID(ctx, tx.Tx(), row.ID)
		if err != nil {
			return err
		}

		record = constituentToAPI(*row, member, config)
		return nil
	})
	if err != nil {
		return response.SmartError(err)
	}

	return response.SyncResponseETag(true, record, api.ConstituentPut{Config: record.Config})
}

// swagger:operation GET /1.0/cluster/constituents/{name}/state cluster-constituents cluster_constituent_state_get
//
//	Get a constituent's state
//
//	---
//	parameters:
//	  - in: path
//	    name: name
//	    type: string
//	    required: true
//	responses:
//	  "200":
//	    description: Sync response
//	    schema:
//	      type: object
//	      properties:
//	        metadata:
//	          $ref: "#/definitions/ConstituentState"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "404":
//	    $ref: "#/responses/NotFound"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func constituentStateGet(d *Daemon, r *http.Request) response.Response {
	s := d.State()

	var owner string
	var state api.ConstituentState
	local := false
	err := s.DB.Cluster.Transaction(r.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
		row, err := dbCluster.GetConstituent(ctx, tx.Tx(), r.PathValue("name"))
		if err != nil {
			return err
		}

		// Reachability is only known on the owning member, so do not compute
		// the state when the request is about to be forwarded to its owner.
		local = row.MemberID == tx.GetNodeID()
		if !local {
			owner, err = dbCluster.GetNodeName(ctx, tx.Tx(), row.MemberID)
			return err
		}

		state, err = d.constituentState(ctx, tx, *row)
		return err
	})
	if err != nil {
		return response.SmartError(err)
	}

	if !local {
		resp := forwardedResponseToNode(r.Context(), s, owner)
		if resp != nil {
			return resp
		}
	}

	return response.SyncResponse(true, state)
}

// swagger:operation PUT /1.0/cluster/constituents/{name} cluster-constituents cluster_constituent_put
//
//	Replace a constituent's configuration
//
//	---
//	parameters:
//	  - in: path
//	    name: name
//	    type: string
//	    required: true
//	  - in: body
//	    name: constituent
//	    required: true
//	    schema:
//	      $ref: "#/definitions/ConstituentPut"
//	responses:
//	  "200":
//	    $ref: "#/responses/EmptySyncResponse"
//	  "400":
//	    $ref: "#/responses/BadRequest"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "404":
//	    $ref: "#/responses/NotFound"
//	  "412":
//	    $ref: "#/responses/PreconditionFailed"
//	  "500":
//	    $ref: "#/responses/InternalServerError"

// swagger:operation PATCH /1.0/cluster/constituents/{name} cluster-constituents cluster_constituent_patch
//
//	Update selected configuration keys of a constituent
//
//	---
//	parameters:
//	  - in: path
//	    name: name
//	    type: string
//	    required: true
//	  - in: body
//	    name: constituent
//	    required: true
//	    schema:
//	      $ref: "#/definitions/ConstituentPut"
//	responses:
//	  "200":
//	    $ref: "#/responses/EmptySyncResponse"
//	  "400":
//	    $ref: "#/responses/BadRequest"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "404":
//	    $ref: "#/responses/NotFound"
//	  "412":
//	    $ref: "#/responses/PreconditionFailed"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func constituentUpdate(d *Daemon, r *http.Request) response.Response {
	var req api.ConstituentPut
	err := json.NewDecoder(r.Body).Decode(&req)
	if err != nil {
		return response.BadRequest(err)
	}

	for key := range req.Config {
		if !strings.HasPrefix(key, "user.") {
			return response.BadRequest(fmt.Errorf("Invalid constituent configuration key %q", key))
		}
	}

	err = d.State().DB.Cluster.Transaction(r.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
		row, err := dbCluster.GetConstituent(ctx, tx.Tx(), r.PathValue("name"))
		if err != nil {
			return err
		}

		store := dbCluster.ConstituentsConfigStore()
		current, err := store.GetByEntityID(ctx, tx.Tx(), row.ID)
		if err != nil {
			return err
		}

		err = util.EtagCheck(r, api.ConstituentPut{Config: current})
		if err != nil {
			return api.StatusErrorf(http.StatusPreconditionFailed, "%w", err)
		}

		config := req.Config
		if r.Method == http.MethodPatch {
			maps.Copy(current, config)
			config = current
		}

		return store.Set(ctx, tx.Tx(), row.ID, config)
	})
	if err != nil {
		return response.SmartError(err)
	}

	d.invalidateConstituentHealth(r.PathValue("name"))
	return response.EmptySyncResponse
}

// swagger:operation DELETE /1.0/cluster/constituents/{name} cluster-constituents cluster_constituent_delete
//
//	Remove a constituent and its certificate
//
//	---
//	parameters:
//	  - in: path
//	    name: name
//	    type: string
//	    required: true
//	responses:
//	  "200":
//	    $ref: "#/responses/EmptySyncResponse"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "404":
//	    $ref: "#/responses/NotFound"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func constituentDelete(d *Daemon, r *http.Request) response.Response {
	err := d.State().DB.Cluster.Transaction(r.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
		return dbCluster.DeleteConstituent(ctx, tx.Tx(), r.PathValue("name"))
	})
	if err != nil {
		return response.SmartError(err)
	}

	d.invalidateConstituentHealth(r.PathValue("name"))
	return response.EmptySyncResponse
}

// swagger:operation POST /1.0/cluster/constituents cluster-constituents cluster_constituents_post
//
//	Issue a constituent join token
//
//	The operation metadata holds the single-use certificate add token, bound to the issuing member.
//
//	---
//	parameters:
//	  - in: body
//	    name: constituent
//	    required: true
//	    schema:
//	      $ref: "#/definitions/ConstituentPost"
//	responses:
//	  "202":
//	    $ref: "#/responses/Operation"
//	  "400":
//	    $ref: "#/responses/BadRequest"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "409":
//	    description: Constituent name already in use
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func constituentsPost(d *Daemon, r *http.Request) response.Response {
	s := d.State()
	var req api.ConstituentPost
	err := json.NewDecoder(r.Body).Decode(&req)
	if err != nil {
		return response.BadRequest(err)
	}

	if req.Name == "accept" || req.Name == "." || strings.Contains(req.Name, ":") || strings.ContainsFunc(req.Name, unicode.IsControl) {
		return response.BadRequest(fmt.Errorf("Invalid constituent name %q", req.Name))
	}

	err = validateClusterLinkName(req.Name)
	if err != nil {
		return response.BadRequest(fmt.Errorf("Invalid constituent name: %w", err))
	}

	constituentType := dbCluster.ConstituentType(req.Type)
	_, err = constituentType.Value()
	if err != nil {
		return response.BadRequest(err)
	}

	token, err := createCertificateAddToken(s, req.Name, api.IdentityTypeCertificateConstituent)
	if err != nil {
		return response.SmartError(err)
	}

	// Unlike remote client tokens, constituent tokens must always expire.
	if token.ExpiresAt.IsZero() {
		token.ExpiresAt = time.Now().UTC().AddDate(0, 0, 15)
	} else {
		token.ExpiresAt = token.ExpiresAt.UTC()
	}

	if len(token.Addresses) == 0 {
		return response.BadRequest(errors.New("No network addresses available for pairing"))
	}

	op, err := operations.ScheduleUserOperationFromRequest(s, r, operations.OperationArgs{
		Type:  operationtype.ConstituentAddToken,
		Class: operationtype.OperationClassTask,
		Metadata: map[string]any{
			"client_name": token.ClientName,
			"fingerprint": token.Fingerprint,
			"addresses":   token.Addresses,
			"secret":      token.Secret,
			"expires_at":  token.ExpiresAt,
			"type":        token.Type,
		},
		RunHook: func(ctx context.Context, _ *operations.Operation) error {
			return s.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				_, err := dbCluster.GetConstituent(ctx, tx.Tx(), req.Name)
				if err == nil {
					return api.StatusErrorf(http.StatusConflict, "A constituent named %q already exists", req.Name)
				}

				if !api.StatusErrorCheck(err, http.StatusNotFound) {
					return err
				}

				// Release the name held by an expired token so it can be issued again.
				pending, err := dbCluster.GetPendingConstituentIdentityByName(ctx, tx.Tx(), req.Name)
				if err == nil {
					metadata, err := pending.PendingTLSMetadata()
					if err != nil {
						return err
					}

					if time.Now().Before(metadata.Expiry) {
						return api.StatusErrorf(http.StatusConflict, "A constituent token for %q is already pending", req.Name)
					}

					err = query.DeleteByPrimaryKey(ctx, tx.Tx(), pending)
					if err != nil {
						return err
					}
				} else if !api.StatusErrorCheck(err, http.StatusNotFound) {
					return err
				}

				metadata, err := json.Marshal(pendingConstituentMetadata{
					PendingTLSMetadata: dbCluster.PendingTLSMetadata{Secret: token.Secret, Expiry: token.ExpiresAt},
					MemberID:           tx.GetNodeID(),
					Type:               constituentType,
				})
				if err != nil {
					return err
				}

				_, err = query.Create(ctx, tx.Tx(), dbCluster.IdentitiesRow{
					AuthMethod: api.AuthenticationMethodTLS,
					Type:       api.IdentityTypeCertificateConstituentPending,
					Identifier: uuid.NewString(),
					Name:       req.Name,
					Metadata:   string(metadata),
				})
				return err
			})
		},
	})
	if err != nil {
		return response.SmartError(err)
	}

	// The token can be redeemed as soon as it is returned to the caller.
	err = op.Wait(r.Context())
	if err != nil {
		return response.SmartError(err)
	}

	return response.OperationResponse(op)
}

func constituentJoinAddress(address string) (string, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return "", fmt.Errorf("Invalid constituent address: %w", err)
	}

	ip := net.ParseIP(host)
	if ip == nil || ip.IsUnspecified() {
		return "", errors.New("Constituent address must contain a non-wildcard IP address")
	}

	err = validate.IsNetworkPort(port)
	if err != nil {
		return "", err
	}

	number, err := strconv.Atoi(port)
	if err != nil || number == 0 {
		return "", errors.New("Constituent address must contain a nonzero port")
	}

	return net.JoinHostPort(ip.String(), strconv.Itoa(number)), nil
}

func pendingConstituent(ctx context.Context, tx *db.ClusterTx, token *api.CertificateAddToken) (*dbCluster.IdentitiesRow, *pendingConstituentMetadata, error) {
	row, err := dbCluster.GetPendingTLSIdentityByTypeAndTokenSecret(ctx, tx.Tx(), api.IdentityTypeCertificateConstituentPending, token.Secret)
	if api.StatusErrorCheck(err, http.StatusNotFound) {
		return nil, nil, api.NewStatusError(http.StatusForbidden, "Invalid constituent token")
	}

	if err != nil {
		return nil, nil, err
	}

	var metadata pendingConstituentMetadata
	err = json.Unmarshal([]byte(row.Metadata), &metadata)
	if err != nil {
		return nil, nil, fmt.Errorf("Failed decoding pending constituent metadata: %w", err)
	}

	if row.Name != token.ClientName || metadata.MemberID != tx.GetNodeID() || metadata.Type != api.ConstituentTypeDPU || !metadata.Expiry.Equal(token.ExpiresAt) || !time.Now().Before(metadata.Expiry) {
		return nil, nil, api.NewStatusError(http.StatusForbidden, "Invalid or expired constituent token for this member")
	}

	return row, &metadata, nil
}

// swagger:operation POST /1.0/cluster/constituents/accept cluster-constituents cluster_constituents_accept_post
//
//	Accept a constituent join
//
//	Requires a constituent join token and a TLS client certificate. The address must
//	be a literal IP address and port, and the constituent must present the same
//	leaf certificate when the issuing member connects back to it.
//
//	---
//	parameters:
//	  - in: body
//	    name: join
//	    required: true
//	    schema:
//	      $ref: "#/definitions/ConstituentJoinPost"
//	responses:
//	  "201":
//	    $ref: "#/responses/EmptySyncResponse"
//	  "400":
//	    $ref: "#/responses/BadRequest"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "409":
//	    description: Constituent name, address or certificate already in use
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func constituentAccept(d *Daemon, r *http.Request) response.Response {
	s := d.State()
	leaf, err := request.GetPeerCertificate(r)
	if err != nil {
		return response.BadRequest(err)
	}

	err = certificateValidate(nil, leaf)
	if err != nil {
		return response.BadRequest(err)
	}

	var req api.ConstituentJoinPost
	err = json.NewDecoder(http.MaxBytesReader(nil, r.Body, 1<<20)).Decode(&req)
	if err != nil {
		return response.BadRequest(err)
	}

	token, err := shared.CertificateTokenDecode(req.Token)
	if err != nil || token.Type != api.IdentityTypeCertificateConstituent {
		return response.Forbidden(errors.New("Invalid constituent token"))
	}

	address, err := constituentJoinAddress(req.Address)
	if err != nil {
		return response.BadRequest(err)
	}

	var pendingID int64
	err = s.DB.Cluster.Transaction(r.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
		row, _, err := pendingConstituent(ctx, tx, token)
		if err != nil {
			return err
		}

		pendingID = row.ID
		exists, err := dbCluster.ConstituentExistsByNameOrAddress(ctx, tx.Tx(), row.Name, address)
		if err != nil {
			return err
		}

		if exists {
			return api.NewStatusError(http.StatusConflict, "Constituent name or address is already in use")
		}

		return nil
	})
	if err != nil {
		return response.SmartError(err)
	}

	_, err = probeConstituent(r.Context(), address, s.Endpoints.NetworkCert().KeyPair(), leaf)
	if err != nil {
		return response.BadRequest(fmt.Errorf("Failed verifying constituent: %w", err))
	}

	err = s.DB.Cluster.Transaction(r.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
		row, metadata, err := pendingConstituent(ctx, tx, token)
		if err != nil {
			return err
		}

		if row.ID != pendingID {
			return api.NewStatusError(http.StatusForbidden, "Constituent token changed during verification")
		}

		identifier, err := uuid.Parse(row.Identifier)
		if err != nil {
			return err
		}

		err = dbCluster.ActivateTLSIdentity(ctx, tx.Tx(), identifier, leaf)
		if err != nil {
			return err
		}

		activeIdentity, err := dbCluster.GetIdentityByID(ctx, tx.Tx(), row.ID)
		if err != nil {
			return api.StatusErrorf(http.StatusInternalServerError, "Failed loading activated constituent identity: %v", err)
		}

		if activeIdentity.AuthMethod != api.AuthenticationMethodTLS || activeIdentity.Type != api.IdentityTypeCertificateConstituent {
			return errors.New("Activated identity is not a constituent TLS identity")
		}

		_, err = dbCluster.CreateConstituent(ctx, tx.Tx(), dbCluster.ConstituentRow{
			Type:       metadata.Type,
			MemberID:   metadata.MemberID,
			Name:       row.Name,
			Address:    address,
			IdentityID: row.ID,
		})
		return err
	})
	if err != nil {
		return response.SmartError(err)
	}

	d.invalidateConstituentHealth(token.ClientName)
	return response.SyncResponseLocation(true, nil, entity.ConstituentURL(token.ClientName).String())
}

// probeConstituent probes the agent at address over a fresh connection,
// authenticating with host and pinning leaf as the trust anchor.
func probeConstituent(ctx context.Context, address string, host tls.Certificate, leaf *x509.Certificate) (*api.DPUAgentStatus, error) {
	transport := newAgentTransport(func() (tls.Certificate, error) {
		return host, nil
	}, leaf)

	defer transport.CloseIdleConnections()

	return probeConstituentStatus(ctx, address, transport)
}

// newAgentTransport returns a transport that authenticates to the agent with the
// host key pair returned by hostFn and pins the agent leaf certificate as the
// trust anchor; names, CAs and other certificates in the chain are not.
func newAgentTransport(hostFn func() (tls.Certificate, error), leaf *x509.Certificate) *http.Transport {
	return &http.Transport{TLSClientConfig: &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: true,
		GetClientCertificate: func(_ *tls.CertificateRequestInfo) (*tls.Certificate, error) {
			pair, err := hostFn()
			if err != nil {
				return nil, err
			}

			pair.Certificate = pair.Certificate[:1]

			return &pair, nil
		},
		VerifyConnection: func(cs tls.ConnectionState) error {
			if len(cs.PeerCertificates) == 0 || !bytes.Equal(cs.PeerCertificates[0].Raw, leaf.Raw) {
				return errors.New("Agent TLS leaf does not match the constituent certificate")
			}

			return certificateValidate(nil, cs.PeerCertificates[0])
		},
	}}
}

// probeConstituentStatus fetches GET /1.0 from an agent over the given transport
// and validates the response envelope.
func probeConstituentStatus(ctx context.Context, address string, transport http.RoundTripper) (*api.DPUAgentStatus, error) {
	client := &http.Client{
		Transport: transport,
		Timeout:   5 * time.Second,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+address+"/1.0", nil)
	if err != nil {
		return nil, err
	}

	res, err := client.Do(req)
	if err != nil {
		return nil, err
	}

	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("Agent returned HTTP status %d", res.StatusCode)
	}

	var envelope api.Response
	err = json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(&envelope)
	if err != nil {
		return nil, err
	}

	if envelope.Type != api.SyncResponse || envelope.StatusCode != http.StatusOK {
		return nil, errors.New("Agent did not return a successful sync response")
	}

	var status api.DPUAgentStatus
	err = json.Unmarshal(envelope.Metadata, &status)
	if err != nil {
		return nil, err
	}

	if status.APIVersion == "" {
		return nil, errors.New("Agent did not report its API version")
	}

	return &status, nil
}
