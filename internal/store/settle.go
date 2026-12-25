package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

var (
	ErrReservationNotFound = errors.New("reservation not found")
	ErrReservationConflict = errors.New("reservation state or payload conflict")
)

// CommitResult returns the settled balances and cache-invalidation signals after Commit.
type CommitResult struct {
	ReservationID    string
	TenantID         string
	Status           string
	EstimatedAmount  int64
	ActualAmount     int64
	AvailableBalance int64
	HeldBalance      int64
	BalanceRestored  bool // True when surplus (actual < estimated) was refunded to available_balance.
	Replayed         bool // True on idempotent retry with identical actual_amount.
}

// ReleaseResult returns updated balances after releasing an active hold.
type ReleaseResult struct {
	ReservationID    string
	TenantID         string
	Status           string
	AvailableBalance int64
	HeldBalance      int64
	BalanceRestored  bool
	Replayed         bool
}

// Commit settles an active RESERVED hold inside one ACID transaction:
//   - Canonical lock order: accounts FIRST, reservations SECOND.
//   - Enforces one-way state machine + idempotent replay (same actual_amount -> OK; different -> 409).
//   - Atomically updates accounts, reservations, ledger_entries (-actual), and outbox_events.
func (s *Store) Commit(ctx context.Context, tenantID, reservationID string, actualAmount int64) (*CommitResult, error) {
	if tenantID == "" || reservationID == "" || actualAmount < 0 {
		return nil, ErrInvalidRequest
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin commit tx: %w", err)
	}
	defer tx.Rollback(ctx)

	// Step 1: Canonical lock order — lock `accounts` FIRST.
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
			return nil, ErrTenantNotFound
		}
		return nil, fmt.Errorf("lock account row: %w", err)
	}

	// Step 2: Lock `reservations` SECOND.
	var status string
	var estimated int64
	var existingActual *int64
	err = tx.QueryRow(ctx,
		`SELECT status, estimated_amount, actual_amount
		   FROM reservations
		  WHERE id = $1 AND tenant_id = $2
		    FOR UPDATE`,
		reservationID, tenantID,
	).Scan(&status, &estimated, &existingActual)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrReservationNotFound
		}
		return nil, fmt.Errorf("lock reservation row: %w", err)
	}

	// Step 3: Enforce state machine & idempotent Commit replay.
	if status == "COMMITTED" {
		if existingActual != nil && *existingActual == actualAmount {
			return &CommitResult{
				ReservationID:    reservationID,
				TenantID:         tenantID,
				Status:           "COMMITTED",
				EstimatedAmount:  estimated,
				ActualAmount:     actualAmount,
				AvailableBalance: available,
				HeldBalance:      held,
				BalanceRestored:  false,
				Replayed:         true,
			}, nil
		}
		return nil, ErrReservationConflict
	}
	if status != "RESERVED" {
		// Already RELEASED or EXPIRED -> cannot transition to COMMITTED.
		return nil, ErrReservationConflict
	}

	// Step 4: Settle surplus or overage.
	var newAvailable int64
	var balanceRestored bool
	if actualAmount > estimated {
		overage := actualAmount - estimated
		if available < overage {
			return nil, ErrInsufficientBalance
		}
		newAvailable = available - overage
	} else {
		surplus := estimated - actualAmount
		newAvailable = available + surplus
		balanceRestored = surplus > 0
	}
	newHeld := held - estimated

	if _, err := tx.Exec(ctx,
		`UPDATE accounts
		    SET available_balance = $2,
		        held_balance = $3,
		        updated_at = NOW()
		  WHERE tenant_id = $1`,
		tenantID, newAvailable, newHeld,
	); err != nil {
		return nil, fmt.Errorf("update account on commit: %w", err)
	}

	if _, err := tx.Exec(ctx,
		`UPDATE reservations
		    SET status = 'COMMITTED',
		        actual_amount = $2,
		        updated_at = NOW()
		  WHERE id = $1`,
		reservationID, actualAmount,
	); err != nil {
		return nil, fmt.Errorf("mark reservation committed: %w", err)
	}

	// Step 5: Append immutable debit row to ledger_entries (-actualAmount).
	if _, err := tx.Exec(ctx,
		`INSERT INTO ledger_entries (tenant_id, reservation_id, entry_type, amount_delta)
		 VALUES ($1, $2, 'COMMIT', $3)`,
		tenantID, reservationID, -actualAmount,
	); err != nil {
		return nil, fmt.Errorf("insert commit ledger entry: %w", err)
	}

	// Step 6: Transactional Outbox — insert usage.settled in the SAME ACID transaction.
	payload, err := json.Marshal(map[string]any{
		"tenant_id":         tenantID,
		"reservation_id":    reservationID,
		"estimated_amount":  estimated,
		"actual_amount":     actualAmount,
		"available_balance": newAvailable,
		"held_balance":      newHeld,
		"settled_at":        time.Now().UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		return nil, fmt.Errorf("marshal outbox payload: %w", err)
	}

	if _, err := tx.Exec(ctx,
		`INSERT INTO outbox_events (tenant_id, event_type, payload)
		 VALUES ($1, 'usage.settled', $2)`,
		tenantID, payload,
	); err != nil {
		return nil, fmt.Errorf("insert outbox event: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit settlement tx: %w", err)
	}

	return &CommitResult{
		ReservationID:    reservationID,
		TenantID:         tenantID,
		Status:           "COMMITTED",
		EstimatedAmount:  estimated,
		ActualAmount:     actualAmount,
		AvailableBalance: newAvailable,
		HeldBalance:      newHeld,
		BalanceRestored:  balanceRestored,
		Replayed:         false,
	}, nil
}

// Release cancels an active RESERVED hold (e.g., upstream 500) and moves held -> available
// without writing to ledger_entries. Obeys canonical accounts -> reservations lock order.
func (s *Store) Release(ctx context.Context, tenantID, reservationID string) (*ReleaseResult, error) {
	if tenantID == "" || reservationID == "" {
		return nil, ErrInvalidRequest
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin release tx: %w", err)
	}
	defer tx.Rollback(ctx)

	// Step 1: Canonical lock order — lock `accounts` FIRST.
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
			return nil, ErrTenantNotFound
		}
		return nil, fmt.Errorf("lock account row: %w", err)
	}

	// Step 2: Lock `reservations` SECOND.
	var status string
	var estimated int64
	err = tx.QueryRow(ctx,
		`SELECT status, estimated_amount
		   FROM reservations
		  WHERE id = $1 AND tenant_id = $2
		    FOR UPDATE`,
		reservationID, tenantID,
	).Scan(&status, &estimated)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrReservationNotFound
		}
		return nil, fmt.Errorf("lock reservation row: %w", err)
	}

	if status == "RELEASED" {
		return &ReleaseResult{
			ReservationID:    reservationID,
			TenantID:         tenantID,
			Status:           "RELEASED",
			AvailableBalance: available,
			HeldBalance:      held,
			BalanceRestored:  false,
			Replayed:         true,
		}, nil
	}
	if status != "RESERVED" {
		return nil, ErrReservationConflict
	}

	newAvailable := available + estimated
	newHeld := held - estimated

	if _, err := tx.Exec(ctx,
		`UPDATE accounts
		    SET available_balance = $2,
		        held_balance = $3,
		        updated_at = NOW()
		  WHERE tenant_id = $1`,
		tenantID, newAvailable, newHeld,
	); err != nil {
		return nil, fmt.Errorf("refund account on release: %w", err)
	}

	if _, err := tx.Exec(ctx,
		`UPDATE reservations
		    SET status = 'RELEASED',
		        updated_at = NOW()
		  WHERE id = $1`,
		reservationID,
	); err != nil {
		return nil, fmt.Errorf("mark reservation released: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit release tx: %w", err)
	}

	return &ReleaseResult{
		ReservationID:    reservationID,
		TenantID:         tenantID,
		Status:           "RELEASED",
		AvailableBalance: newAvailable,
		HeldBalance:      newHeld,
		BalanceRestored:  true,
		Replayed:         false,
	}, nil
}
