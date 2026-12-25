package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

var (
	ErrInsufficientBalance = errors.New("insufficient available balance")
	ErrIdempotencyConflict = errors.New("idempotency key reused with different payload")
	ErrInvalidRequest      = errors.New("invalid reservation request")
)

// ReserveRequest holds the inputs needed to place a prepaid credit hold.
type ReserveRequest struct {
	TenantID        string
	IdempotencyKey  string
	EstimatedAmount int64
	TTL             time.Duration
}

// Reservation represents a row in the reservations table.
type Reservation struct {
	ID              string
	TenantID        string
	IdempotencyKey  string
	RequestHash     string
	Status          string
	EstimatedAmount int64
	ExpiresAt       time.Time
	Replayed        bool
}

// HashReserveRequest produces a deterministic SHA-256 digest of the reserve payload.
func HashReserveRequest(tenantID string, estimatedAmount int64) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("reserve:%s:%d", tenantID, estimatedAmount)))
	return hex.EncodeToString(sum[:])
}

// Reserve places a prepaid credit hold inside a single ACID transaction:
//  1. Locks `accounts` FIRST (FOR UPDATE) to preserve canonical lock order and prevent double-spending.
//  2. Inserts into `reservations` with ON CONFLICT (tenant_id, idempotency_key) DO NOTHING.
//     - Existing key + matching hash -> idempotent replay (even if available_balance is now 0).
//     - Existing key + different hash -> ErrIdempotencyConflict (409).
//  3. Verifies available_balance >= estimated_amount and moves funds from available -> held.
func (s *Store) Reserve(ctx context.Context, req ReserveRequest) (*Reservation, error) {
	if req.TenantID == "" || req.IdempotencyKey == "" || req.EstimatedAmount <= 0 || req.TTL <= 0 {
		return nil, ErrInvalidRequest
	}

	reqHash := HashReserveRequest(req.TenantID, req.EstimatedAmount)
	expiresAt := time.Now().UTC().Add(req.TTL)

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin reserve tx: %w", err)
	}
	defer tx.Rollback(ctx)

	// Step 1: Canonical lock order — ALWAYS lock `accounts` FIRST.
	var available, held int64
	err = tx.QueryRow(ctx,
		`SELECT available_balance, held_balance
		   FROM accounts
		  WHERE tenant_id = $1
		    FOR UPDATE`,
		req.TenantID,
	).Scan(&available, &held)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrTenantNotFound
		}
		return nil, fmt.Errorf("lock account row: %w", err)
	}

	// Step 2: DB-enforced idempotency check via UNIQUE (tenant_id, idempotency_key).
	var resID string
	err = tx.QueryRow(ctx,
		`INSERT INTO reservations (tenant_id, idempotency_key, request_hash, status, estimated_amount, expires_at)
		 VALUES ($1, $2, $3, 'RESERVED', $4, $5)
		 ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
		 RETURNING id`,
		req.TenantID, req.IdempotencyKey, reqHash, req.EstimatedAmount, expiresAt,
	).Scan(&resID)

	if errors.Is(err, pgx.ErrNoRows) {
		// Key already exists: fetch the original reservation and verify payload hash.
		existing, fetchErr := fetchReservationByKey(ctx, tx, req.TenantID, req.IdempotencyKey)
		if fetchErr != nil {
			return nil, fetchErr
		}
		if existing.RequestHash != reqHash {
			return nil, ErrIdempotencyConflict
		}
		existing.Replayed = true
		return existing, nil
	}
	if err != nil {
		return nil, fmt.Errorf("insert reservation: %w", err)
	}

	// Step 3: Brand-new key — verify funds and move available -> held.
	// If insufficient, returning early triggers defer tx.Rollback(ctx), undoing the insert above.
	if available < req.EstimatedAmount {
		return nil, ErrInsufficientBalance
	}

	_, err = tx.Exec(ctx,
		`UPDATE accounts
		    SET available_balance = available_balance - $2,
		        held_balance = held_balance + $2,
		        updated_at = NOW()
		  WHERE tenant_id = $1`,
		req.TenantID, req.EstimatedAmount,
	)
	if err != nil {
		return nil, fmt.Errorf("move funds available to held: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit reserve tx: %w", err)
	}

	return &Reservation{
		ID:              resID,
		TenantID:        req.TenantID,
		IdempotencyKey:  req.IdempotencyKey,
		RequestHash:     reqHash,
		Status:          "RESERVED",
		EstimatedAmount: req.EstimatedAmount,
		ExpiresAt:       expiresAt,
		Replayed:        false,
	}, nil
}

func fetchReservationByKey(ctx context.Context, tx pgx.Tx, tenantID, key string) (*Reservation, error) {
	var r Reservation
	err := tx.QueryRow(ctx,
		`SELECT id, tenant_id, idempotency_key, request_hash, status, estimated_amount, expires_at
		   FROM reservations
		  WHERE tenant_id = $1 AND idempotency_key = $2`,
		tenantID, key,
	).Scan(&r.ID, &r.TenantID, &r.IdempotencyKey, &r.RequestHash, &r.Status, &r.EstimatedAmount, &r.ExpiresAt)
	if err != nil {
		return nil, fmt.Errorf("fetch existing reservation: %w", err)
	}
	return &r, nil
}

// GetAccount fetches a tenant's current available and held balances.
func (s *Store) GetAccount(ctx context.Context, tenantID string) (*TenantAccount, error) {
	var acc TenantAccount
	acc.TenantID = tenantID
	err := s.pool.QueryRow(ctx,
		`SELECT available_balance, held_balance FROM accounts WHERE tenant_id = $1`,
		tenantID,
	).Scan(&acc.AvailableBalance, &acc.HeldBalance)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrTenantNotFound
		}
		return nil, fmt.Errorf("get account: %w", err)
	}
	return &acc, nil
}
