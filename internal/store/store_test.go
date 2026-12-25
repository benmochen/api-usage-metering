package store

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"
)

const defaultTestDatabaseURL = "postgres://metering:metering@localhost:5433/metering?sslmode=disable"

func openTestStore(t *testing.T) *Store {
	t.Helper()

	connStr := os.Getenv("DATABASE_URL")
	if connStr == "" {
		connStr = defaultTestDatabaseURL
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	st, err := New(ctx, connStr)
	if err != nil {
		t.Fatalf("failed to connect to postgres (is `docker compose up -d` running?): %v", err)
	}
	t.Cleanup(st.Close)
	return st
}

func TestCreateTenantAndTopUp(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	// 1. Create a tenant with 10 credits.
	acc, err := st.CreateTenantWithBalance(ctx, "acme-corp", 10*MicroCreditsPerCredit)
	if err != nil {
		t.Fatalf("CreateTenantWithBalance failed: %v", err)
	}
	if acc.AvailableBalance != 10*MicroCreditsPerCredit || acc.HeldBalance != 0 {
		t.Fatalf("unexpected initial balances: available=%d held=%d", acc.AvailableBalance, acc.HeldBalance)
	}

	// Verify ledger equity invariant: available + held == SUM(ledger_entries.amount_delta)
	ledgerSum, err := st.LedgerSum(ctx, acc.TenantID)
	if err != nil {
		t.Fatalf("LedgerSum failed: %v", err)
	}
	if acc.AvailableBalance+acc.HeldBalance != ledgerSum {
		t.Fatalf("ledger invariant broken after create: balance=%d ledger=%d", acc.AvailableBalance+acc.HeldBalance, ledgerSum)
	}

	// 2. Top up +5 credits.
	updated, err := st.TopUp(ctx, acc.TenantID, 5*MicroCreditsPerCredit)
	if err != nil {
		t.Fatalf("TopUp failed: %v", err)
	}
	if updated.AvailableBalance != 15*MicroCreditsPerCredit || updated.HeldBalance != 0 {
		t.Fatalf("unexpected balances after topup: available=%d held=%d", updated.AvailableBalance, updated.HeldBalance)
	}

	ledgerSum, err = st.LedgerSum(ctx, acc.TenantID)
	if err != nil {
		t.Fatalf("LedgerSum failed: %v", err)
	}
	if updated.AvailableBalance+updated.HeldBalance != ledgerSum {
		t.Fatalf("ledger invariant broken after topup: balance=%d ledger=%d", updated.AvailableBalance+updated.HeldBalance, ledgerSum)
	}

	// 3. Reject invalid (non-positive) top-up without mutating state.
	_, err = st.TopUp(ctx, acc.TenantID, -100)
	if !errors.Is(err, ErrInvalidAmount) {
		t.Fatalf("expected ErrInvalidAmount, got %v", err)
	}

	// 4. Reject unknown tenant cleanly.
	_, err = st.TopUp(ctx, "00000000-0000-0000-0000-000000000000", MicroCreditsPerCredit)
	if !errors.Is(err, ErrTenantNotFound) {
		t.Fatalf("expected ErrTenantNotFound, got %v", err)
	}
}
