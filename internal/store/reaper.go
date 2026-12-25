package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// ExpireBatchResult summarizes one Reaper pass, including the unique tenant IDs
// whose available_balance increased (so Milestone 5 can clear Redis exhausted flags post-commit).
type ExpireBatchResult struct {
	ExpiredCount    int
	RestoredTenants []string
}

type expiredCandidate struct {
	reservationID string
	tenantID      string
}

// ExpireBatch runs the deadlock-free two-step Reaper:
//   - Step A: Unlocked read-only scan of expired (id, tenant_id) candidates via idx_reservations_reaper.
//   - Step B: Per-candidate ACID transaction locking `accounts` FIRST, `reservations` SECOND,
//     re-verifying `status = 'RESERVED' AND expires_at < NOW()` under the lock before refunding.
func (s *Store) ExpireBatch(ctx context.Context, limit int) (*ExpireBatchResult, error) {
	if limit <= 0 {
		limit = 100
	}

	// Step A: Unlocked scan (NO FOR UPDATE here — locking reservations first would deadlock with Commit).
	rows, err := s.pool.Query(ctx,
		`SELECT id, tenant_id
		   FROM reservations
		  WHERE status = 'RESERVED' AND expires_at < NOW()
		  ORDER BY expires_at ASC
		  LIMIT $1`,
		limit,
	)
	if err != nil {
		return nil, fmt.Errorf("scan expired reservations: %w", err)
	}

	candidates := make([]expiredCandidate, 0, limit)
	for rows.Next() {
		var c expiredCandidate
		if err := rows.Scan(&c.reservationID, &c.tenantID); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan candidate row: %w", err)
		}
		candidates = append(candidates, c)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("iterate expired candidates: %w", err)
	}
	rows.Close()

	// Step B: Process each candidate in its own tiny canonical-order transaction.
	result := &ExpireBatchResult{}
	seenTenants := make(map[string]struct{})

	for _, c := range candidates {
		expired, err := s.expireOne(ctx, c.tenantID, c.reservationID)
		if err != nil {
			return result, err
		}
		if expired {
			result.ExpiredCount++
			if _, ok := seenTenants[c.tenantID]; !ok {
				seenTenants[c.tenantID] = struct{}{}
				result.RestoredTenants = append(result.RestoredTenants, c.tenantID)
			}
		}
	}

	return result, nil
}

func (s *Store) expireOne(ctx context.Context, tenantID, reservationID string) (bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin expire tx: %w", err)
	}
	defer tx.Rollback(ctx)

	// Step B1: Canonical lock order — lock `accounts` FIRST.
	var available, held int64
	err = tx.QueryRow(ctx,
		`SELECT available_balance, held_balance
		   FROM accounts
		  WHERE tenant_id = $1
		    FOR UPDATE`,
		tenantID,
	).Scan(&available, &held)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return false, fmt.Errorf("lock account in reaper: %w", err)
	}

	// Step B2: Lock `reservations` SECOND and re-verify under the lock.
	var status string
	var estimated int64
	var isExpired bool
	err = tx.QueryRow(ctx,
		`SELECT status, estimated_amount, (expires_at < NOW())
		   FROM reservations
		  WHERE id = $1 AND tenant_id = $2
		    FOR UPDATE`,
		reservationID, tenantID,
	).Scan(&status, &estimated, &isExpired)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return false, fmt.Errorf("lock reservation in reaper: %w", err)
	}

	// Commit, Release, or another Reaper worker beat us to it -> skip safely.
	if status != "RESERVED" || !isExpired {
		return false, nil
	}

	if _, err := tx.Exec(ctx,
		`UPDATE accounts
		    SET available_balance = available_balance + $2,
		        held_balance = held_balance - $2,
		        updated_at = NOW()
		  WHERE tenant_id = $1`,
		tenantID, estimated,
	); err != nil {
		return false, fmt.Errorf("refund account in reaper: %w", err)
	}

	if _, err := tx.Exec(ctx,
		`UPDATE reservations
		    SET status = 'EXPIRED',
		        updated_at = NOW()
		  WHERE id = $1`,
		reservationID,
	); err != nil {
		return false, fmt.Errorf("mark reservation expired: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit expire tx: %w", err)
	}
	return true, nil
}
