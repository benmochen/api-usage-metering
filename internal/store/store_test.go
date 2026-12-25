package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

var testDatabaseURL string

// TestMain boots one fresh, isolated PostgreSQL 16 container via Testcontainers
// (with migrations/001_init.sql applied) unless DATABASE_URL is explicitly set.
func TestMain(m *testing.M) {
	if envURL := os.Getenv("DATABASE_URL"); envURL != "" {
		testDatabaseURL = envURL
		os.Exit(m.Run())
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	migrationPattern, err := filepath.Abs(filepath.Join("..", "..", "migrations", "*.sql"))
	if err != nil {
		fmt.Fprintf(os.Stderr, "resolve migrations dir: %v\n", err)
		os.Exit(1)
	}
	migrationFiles, err := filepath.Glob(migrationPattern)
	if err != nil || len(migrationFiles) == 0 {
		fmt.Fprintf(os.Stderr, "find migration files: %v\n", err)
		os.Exit(1)
	}

	pgContainer, err := tcpostgres.Run(ctx,
		"postgres:16-alpine",
		tcpostgres.WithDatabase("metering"),
		tcpostgres.WithUsername("metering"),
		tcpostgres.WithPassword("metering"),
		tcpostgres.WithInitScripts(migrationFiles...),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(30*time.Second),
		),
	)
	if err != nil {
		fmt.Fprintf(os.Stderr, "start postgres testcontainer (is Docker running?): %v\n", err)
		os.Exit(1)
	}

	connStr, err := pgContainer.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		_ = pgContainer.Terminate(context.Background())
		fmt.Fprintf(os.Stderr, "get postgres connection string: %v\n", err)
		os.Exit(1)
	}
	testDatabaseURL = connStr

	code := m.Run()

	termCtx, termCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer termCancel()
	_ = pgContainer.Terminate(termCtx)

	os.Exit(code)
}

func openTestStore(t *testing.T) *Store {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	st, err := New(ctx, testDatabaseURL)
	if err != nil {
		t.Fatalf("failed to connect to test postgres: %v", err)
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

func TestAPIKeyCreationAndHashedLookup(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	acc, err := st.CreateTenantWithBalance(ctx, "apikey-tenant", 5*MicroCreditsPerCredit)
	if err != nil {
		t.Fatalf("CreateTenantWithBalance: %v", err)
	}

	rawKey, err := st.CreateAPIKey(ctx, acc.TenantID)
	if err != nil {
		t.Fatalf("CreateAPIKey: %v", err)
	}
	if len(rawKey) < 20 || rawKey[:8] != "mc_live_" {
		t.Fatalf("unexpected api key format: %q", rawKey)
	}

	// Valid key resolves via SHA-256 hash.
	gotTenant, err := st.LookupTenantByAPIKeyHash(ctx, HashAPIKey(rawKey))
	if err != nil || gotTenant != acc.TenantID {
		t.Fatalf("expected tenant %s, got %s (err=%v)", acc.TenantID, gotTenant, err)
	}

	// Raw key itself is NOT stored as key_hash -> lookup with raw string must fail.
	if _, err := st.LookupTenantByAPIKeyHash(ctx, rawKey); !errors.Is(err, ErrInvalidAPIKey) {
		t.Fatalf("expected ErrInvalidAPIKey when looking up unhashed key, got %v", err)
	}
}
