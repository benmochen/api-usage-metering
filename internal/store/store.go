package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// MicroCreditsPerCredit defines the fixed-point scale (1 credit = 1,000,000 micro-credits).
const MicroCreditsPerCredit int64 = 1_000_000

var (
	ErrInvalidAmount  = errors.New("amount must be valid and positive")
	ErrInvalidName    = errors.New("tenant name cannot be empty")
	ErrTenantNotFound = errors.New("tenant account not found")
)

// TenantAccount represents a tenant's live prepaid balances in micro-credits.
type TenantAccount struct {
	TenantID         string
	Name             string
	AvailableBalance int64
	HeldBalance      int64
}

// Store wraps a PostgreSQL connection pool and owns all database operations.
type Store struct {
	pool *pgxpool.Pool
}

// New opens a connection pool to PostgreSQL and verifies connectivity with Ping.
func New(ctx context.Context, connString string) (*Store, error) {
	pool, err := pgxpool.New(ctx, connString)
	if err != nil {
		return nil, fmt.Errorf("create pgx pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return &Store{pool: pool}, nil
}

// Close shuts down all connections in the pool.
func (s *Store) Close() {
	s.pool.Close()
}

// CreateTenantWithBalance creates a tenant, its account row, and (if initialBalance > 0)
// an initial TOPUP ledger entry inside a single ACID transaction.
func (s *Store) CreateTenantWithBalance(ctx context.Context, name string, initialBalance int64) (*TenantAccount, error) {
	if name == "" {
		return nil, ErrInvalidName
	}
	if initialBalance < 0 {
		return nil, ErrInvalidAmount
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback(ctx) // No-op if tx.Commit succeeds below; prevents leaked transactions on error.

	var tenantID string
	err = tx.QueryRow(ctx,
		`INSERT INTO tenants (name) VALUES ($1) RETURNING id`,
		name,
	).Scan(&tenantID)
	if err != nil {
		return nil, fmt.Errorf("insert tenant: %w", err)
	}

	_, err = tx.Exec(ctx,
		`INSERT INTO accounts (tenant_id, available_balance, held_balance) VALUES ($1, $2, 0)`,
		tenantID, initialBalance,
	)
	if err != nil {
		return nil, fmt.Errorf("insert account: %w", err)
	}

	if initialBalance > 0 {
		_, err = tx.Exec(ctx,
			`INSERT INTO ledger_entries (tenant_id, entry_type, amount_delta) VALUES ($1, 'TOPUP', $2)`,
			tenantID, initialBalance,
		)
		if err != nil {
			return nil, fmt.Errorf("insert initial topup ledger entry: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit create tenant tx: %w", err)
	}

	return &TenantAccount{
		TenantID:         tenantID,
		Name:             name,
		AvailableBalance: initialBalance,
		HeldBalance:      0,
	}, nil
}

// TopUp atomically adds prepaid micro-credits to a tenant's available balance
// and appends an immutable TOPUP entry to ledger_entries.
func (s *Store) TopUp(ctx context.Context, tenantID string, amount int64) (*TenantAccount, error) {
	if amount <= 0 {
		return nil, ErrInvalidAmount
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback(ctx)

	var available, held int64
	err = tx.QueryRow(ctx,
		`UPDATE accounts
		    SET available_balance = available_balance + $2,
		        updated_at = NOW()
		  WHERE tenant_id = $1
		 RETURNING available_balance, held_balance`,
		tenantID, amount,
	).Scan(&available, &held)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrTenantNotFound
		}
		return nil, fmt.Errorf("update account balance: %w", err)
	}

	_, err = tx.Exec(ctx,
		`INSERT INTO ledger_entries (tenant_id, entry_type, amount_delta) VALUES ($1, 'TOPUP', $2)`,
		tenantID, amount,
	)
	if err != nil {
		return nil, fmt.Errorf("insert topup ledger entry: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit topup tx: %w", err)
	}

	return &TenantAccount{
		TenantID:         tenantID,
		AvailableBalance: available,
		HeldBalance:      held,
	}, nil
}

// LedgerSum returns SUM(amount_delta) from ledger_entries for a tenant.
func (s *Store) LedgerSum(ctx context.Context, tenantID string) (int64, error) {
	var sum int64
	err := s.pool.QueryRow(ctx,
		`SELECT COALESCE(SUM(amount_delta), 0) FROM ledger_entries WHERE tenant_id = $1`,
		tenantID,
	).Scan(&sum)
	if err != nil {
		return 0, fmt.Errorf("query ledger sum: %w", err)
	}
	return sum, nil
}
