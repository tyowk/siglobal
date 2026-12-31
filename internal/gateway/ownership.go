package gateway

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"time"

	"github.com/tyowk/siglobal/internal/database"
)

// Errors returned by Validate. They map to GATEWAY_NOT_OWNER and
// OWNERSHIP_EXPIRED.
var (
	ErrNotOwner         = errors.New("gateway does not own this channel")
	ErrOwnershipExpired = errors.New("ownership lease expired")
)

// Ownership manages channel ownership leases.
//
// Each channel has at most one owning gateway. A lease is renewed only by the
// live process assigned to that channel's Discord shard. Every change of owner
// increments the generation, fencing off events from a former owner.
//
// All mutations run in one write transaction, and the database has a single
// writer, so two gateways can never both be granted the same channel.
type Ownership struct {
	db    *database.DB
	lease time.Duration
	now   func() time.Time
}

// NewOwnership creates the manager.
func NewOwnership(db *database.DB, lease time.Duration) *Ownership {
	return &Ownership{db: db, lease: lease, now: time.Now}
}

// Change describes one ownership transfer.
type Change struct {
	ChannelID      string
	GuildID        string
	From           string // previous owner, "" if the channel had none
	To             string
	PrevGeneration int64
	Generation     int64
	LeaseExpiresAt int64
}

// OwnedChannel is a channel a gateway currently owns.
type OwnedChannel struct {
	ChannelID      string
	GuildID        string
	Generation     int64
	LeaseExpiresAt int64
}

// ProcessAssignment describes one live process's Discord shard ownership.
type ProcessAssignment struct {
	ShardCount int
	ShardIDs   []int
}

func (p ProcessAssignment) ownsGuild(guildID string) bool {
	shard := shardForGuild(guildID, p.ShardCount)
	return slices.Contains(p.ShardIDs, shard)
}

// Reconcile preserves gateway-scoped reconciliation for administrative callers.
func (o *Ownership) Reconcile(ctx context.Context, connected map[string]struct{}) ([]Change, error) {
	return o.reconcile(ctx, connected, nil)
}

// ReconcileProcesses requires a live process assigned to each channel's shard.
func (o *Ownership) ReconcileProcesses(ctx context.Context, processes map[string][]ProcessAssignment) ([]Change, error) {
	connected := make(map[string]struct{}, len(processes))
	for gatewayID, assignments := range processes {
		if len(assignments) > 0 {
			connected[gatewayID] = struct{}{}
		}
	}
	return o.reconcile(ctx, connected, processes)
}

// reconcile assigns ownerless channels to eligible gateways. Process assignments,
// when supplied, constrain eligibility to the process owning the guild's shard.
// Among eligible gateways the one owning the fewest channels wins, ties broken
// by gateway ID, which spreads load deterministically. Channels with no
// eligible gateway are marked PENDING and retried on the next call.
//
// Valid leases are never touched, so reconnecting owners keep their channels
// and generations.
func (o *Ownership) reconcile(ctx context.Context, connected map[string]struct{}, processes map[string][]ProcessAssignment) ([]Change, error) {
	var changes []Change
	err := o.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		changes = changes[:0]
		now := o.now().Unix()

		type orphan struct {
			channelID, guildID, owner, failover string
			generation                          int64
			hasRow                              bool
		}
		rows, err := tx.QueryContext(ctx, `
			SELECT c.channel_id, c.guild_id, o.gateway_id, o.ownership_generation, o.failover_status
			FROM channels c
			JOIN guilds gu ON gu.guild_id = c.guild_id AND gu.status = 'ACTIVE'
			LEFT JOIN channel_ownership o ON o.channel_id = c.channel_id
			WHERE c.status IN ('ACTIVE', 'NEEDS_REPAIR')
			  AND (o.channel_id IS NULL OR o.lease_expires_at <= ?)
			ORDER BY c.channel_id`, now)
		if err != nil {
			return fmt.Errorf("find ownerless channels: %w", err)
		}
		var orphans []orphan
		for rows.Next() {
			var (
				or    orphan
				owner sql.NullString
				gen   sql.NullInt64
				fo    sql.NullString
			)
			if err := rows.Scan(&or.channelID, &or.guildID, &owner, &gen, &fo); err != nil {
				rows.Close()
				return err
			}
			or.owner, or.generation, or.failover, or.hasRow = owner.String, gen.Int64, fo.String, owner.Valid
			orphans = append(orphans, or)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()
		if len(orphans) == 0 {
			return nil
		}

		load, err := loadByGateway(ctx, tx, now)
		if err != nil {
			return err
		}

		for _, or := range orphans {
			cands, err := eligibleGateways(ctx, tx, or.guildID, or.channelID, connected, processes)
			if err != nil {
				return err
			}
			if len(cands) == 0 {
				if or.hasRow && or.failover != "PENDING" {
					if _, err := tx.ExecContext(ctx,
						`UPDATE channel_ownership SET failover_status = 'PENDING', updated_at = ? WHERE channel_id = ?`,
						now, or.channelID); err != nil {
						return fmt.Errorf("mark failover pending: %w", err)
					}
				}
				continue
			}
			sort.Slice(cands, func(i, j int) bool {
				if load[cands[i]] != load[cands[j]] {
					return load[cands[i]] < load[cands[j]]
				}
				return cands[i] < cands[j]
			})
			winner := cands[0]
			ch := Change{
				ChannelID: or.channelID, GuildID: or.guildID, From: or.owner, To: winner,
				PrevGeneration: or.generation, Generation: or.generation + 1,
				LeaseExpiresAt: now + int64(o.lease/time.Second),
			}
			if or.hasRow {
				_, err = tx.ExecContext(ctx, `
					UPDATE channel_ownership
					SET gateway_id = ?, ownership_generation = ?, lease_expires_at = ?, last_heartbeat_at = ?,
					    failover_status = 'NONE', updated_at = ?
					WHERE channel_id = ?`,
					winner, ch.Generation, ch.LeaseExpiresAt, now, now, or.channelID)
			} else {
				_, err = tx.ExecContext(ctx, `
					INSERT INTO channel_ownership
					(channel_id, gateway_id, ownership_generation, lease_expires_at, last_heartbeat_at, failover_status, updated_at)
					VALUES (?, ?, ?, ?, ?, 'NONE', ?)`,
					or.channelID, winner, ch.Generation, ch.LeaseExpiresAt, now, now)
			}
			if err != nil {
				return fmt.Errorf("grant ownership: %w", err)
			}
			payload, _ := json.Marshal(map[string]any{
				"channel_id": ch.ChannelID, "from": ch.From, "to": ch.To, "generation": ch.Generation,
			})
			if _, err := tx.ExecContext(ctx,
				`INSERT INTO system_events (event_type, resource_id, payload_json, created_at) VALUES ('GatewayOwnershipChanged', ?, ?, ?)`,
				ch.ChannelID, string(payload), now); err != nil {
				return fmt.Errorf("record ownership change: %w", err)
			}
			load[winner]++
			changes = append(changes, ch)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return append([]Change(nil), changes...), nil
}

// loadByGateway counts live-leased channels per gateway.
func loadByGateway(ctx context.Context, tx *sql.Tx, now int64) (map[string]int, error) {
	rows, err := tx.QueryContext(ctx,
		`SELECT gateway_id, count(*) FROM channel_ownership WHERE lease_expires_at > ? GROUP BY gateway_id`, now)
	if err != nil {
		return nil, fmt.Errorf("count owned channels: %w", err)
	}
	defer rows.Close()
	load := map[string]int{}
	for rows.Next() {
		var id string
		var n int
		if err := rows.Scan(&id, &n); err != nil {
			return nil, err
		}
		load[id] = n
	}
	return load, rows.Err()
}

// eligibleGateways returns connected, ACTIVE gateways associated with the
// channel (directly, or through a guild-wide association).
func eligibleGateways(ctx context.Context, tx *sql.Tx, guildID, channelID string, connected map[string]struct{}, processes map[string][]ProcessAssignment) ([]string, error) {
	if len(connected) == 0 {
		return nil, nil
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT DISTINCT a.gateway_id
		FROM gateway_associations a
		JOIN gateways g ON g.gateway_id = a.gateway_id
		WHERE a.association_status = 'ACTIVE' AND g.status = 'ACTIVE'
		  AND a.guild_id = ? AND (a.channel_id IS NULL OR a.channel_id = ?)`, guildID, channelID)
	if err != nil {
		return nil, fmt.Errorf("find eligible gateways: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		if _, ok := connected[id]; !ok {
			continue
		}
		if processes != nil {
			ownsShard := false
			for _, process := range processes[id] {
				if process.ownsGuild(guildID) {
					ownsShard = true
					break
				}
			}
			if !ownsShard {
				continue
			}
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// RenewProcess extends only leases for channels whose guilds map to a shard
// assigned to this process. A sibling process cannot keep these leases alive.
func (o *Ownership) RenewProcess(ctx context.Context, gatewayID string, shardCount int, shardIDs []int) (int64, error) {
	if shardCount < 1 || len(shardIDs) == 0 {
		return 0, nil
	}
	now := o.now().Unix()
	var renewed int64
	err := o.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `SELECT o.channel_id, c.guild_id FROM channel_ownership o JOIN channels c ON c.channel_id = o.channel_id WHERE o.gateway_id = ? AND o.lease_expires_at > ?`, gatewayID, now)
		if err != nil {
			return fmt.Errorf("list process-owned leases: %w", err)
		}
		type channel struct{ id, guildID string }
		var owned []channel
		assignment := ProcessAssignment{ShardCount: shardCount, ShardIDs: shardIDs}
		for rows.Next() {
			var ch channel
			if err := rows.Scan(&ch.id, &ch.guildID); err != nil {
				rows.Close()
				return err
			}
			if assignment.ownsGuild(ch.guildID) {
				owned = append(owned, ch)
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()
		for _, ch := range owned {
			res, err := tx.ExecContext(ctx, `UPDATE channel_ownership SET lease_expires_at = ?, last_heartbeat_at = ?, updated_at = ? WHERE channel_id = ? AND gateway_id = ? AND lease_expires_at > ?`, now+int64(o.lease/time.Second), now, now, ch.id, gatewayID, now)
			if err != nil {
				return fmt.Errorf("renew process ownership: %w", err)
			}
			n, err := res.RowsAffected()
			if err != nil {
				return err
			}
			renewed += n
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return renewed, nil
}

// Release expires every live lease held by the gateway (graceful hand-off or
// revoked credential) and returns the released channels. Follow it with
// Reconcile, excluding this gateway from the connected set.
func (o *Ownership) Release(ctx context.Context, gatewayID string) ([]OwnedChannel, error) {
	var released []OwnedChannel
	err := o.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		now := o.now().Unix()
		rows, err := tx.QueryContext(ctx, `
			SELECT o.channel_id, c.guild_id, o.ownership_generation, o.lease_expires_at
			FROM channel_ownership o JOIN channels c ON c.channel_id = o.channel_id
			WHERE o.gateway_id = ? AND o.lease_expires_at > ?`, gatewayID, now)
		if err != nil {
			return fmt.Errorf("list owned channels: %w", err)
		}
		released = released[:0]
		for rows.Next() {
			var oc OwnedChannel
			if err := rows.Scan(&oc.ChannelID, &oc.GuildID, &oc.Generation, &oc.LeaseExpiresAt); err != nil {
				rows.Close()
				return err
			}
			released = append(released, oc)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()
		if _, err := tx.ExecContext(ctx, `
			UPDATE channel_ownership SET lease_expires_at = ?, failover_status = 'PENDING', updated_at = ?
			WHERE gateway_id = ? AND lease_expires_at > ?`, now, now, gatewayID, now); err != nil {
			return fmt.Errorf("release ownership: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return append([]OwnedChannel(nil), released...), nil
}

// OwnedBy lists the channels the gateway currently owns.
func (o *Ownership) OwnedBy(ctx context.Context, gatewayID string) ([]OwnedChannel, error) {
	rows, err := o.db.Reader.QueryContext(ctx, `
		SELECT o.channel_id, c.guild_id, o.ownership_generation, o.lease_expires_at
		FROM channel_ownership o JOIN channels c ON c.channel_id = o.channel_id
		WHERE o.gateway_id = ? AND o.lease_expires_at > ?
		ORDER BY o.channel_id`, gatewayID, o.now().Unix())
	if err != nil {
		return nil, fmt.Errorf("list owned channels: %w", err)
	}
	defer rows.Close()
	var out []OwnedChannel
	for rows.Next() {
		var oc OwnedChannel
		if err := rows.Scan(&oc.ChannelID, &oc.GuildID, &oc.Generation, &oc.LeaseExpiresAt); err != nil {
			return nil, err
		}
		out = append(out, oc)
	}
	return out, rows.Err()
}

// Validate checks that gatewayID currently owns channelID at exactly this
// generation. Events from stale generations, other gateways, or expired leases
// are rejected.
func (o *Ownership) Validate(ctx context.Context, gatewayID, channelID string, generation int64) error {
	var (
		owner string
		gen   int64
		lease int64
	)
	err := o.db.Reader.QueryRowContext(ctx, ownershipQuery, channelID).Scan(&owner, &gen, &lease)
	return validateOwnershipRow(err, owner, gen, lease, gatewayID, generation, o.now().Unix())
}

// ValidateTx checks ownership in the caller's write transaction. Use it when
// accepting a message or mutating webhook state so a lease cannot transfer
// between validation and commit.
func (o *Ownership) ValidateTx(ctx context.Context, tx *sql.Tx, gatewayID, channelID string, generation int64) error {
	var (
		owner string
		gen   int64
		lease int64
	)
	err := tx.QueryRowContext(ctx, ownershipQuery, channelID).Scan(&owner, &gen, &lease)
	return validateOwnershipRow(err, owner, gen, lease, gatewayID, generation, o.now().Unix())
}

const ownershipQuery = `SELECT gateway_id, ownership_generation, lease_expires_at FROM channel_ownership WHERE channel_id = ?`

func validateOwnershipRow(err error, owner string, gen, lease int64, gatewayID string, generation int64, now int64) error {
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotOwner
	}
	if err != nil {
		return fmt.Errorf("read ownership: %w", err)
	}
	if owner != gatewayID || gen != generation {
		return ErrNotOwner
	}
	if lease <= now {
		return ErrOwnershipExpired
	}
	return nil
}

// OwnerOf returns the gateway holding a live lease on the channel and the
// lease's generation.
func (o *Ownership) OwnerOf(ctx context.Context, channelID string) (string, int64, bool, error) {
	var (
		gw  string
		gen int64
	)
	err := o.db.Reader.QueryRowContext(ctx,
		`SELECT gateway_id, ownership_generation FROM channel_ownership WHERE channel_id = ? AND lease_expires_at > ?`,
		channelID, o.now().Unix()).Scan(&gw, &gen)
	if errors.Is(err, sql.ErrNoRows) {
		return "", 0, false, nil
	}
	if err != nil {
		return "", 0, false, fmt.Errorf("find channel owner: %w", err)
	}
	return gw, gen, true, nil
}
