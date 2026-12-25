package store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestUnlockedReadModifyWriteDoubleSpends demonstrates the exact bug that happens
// when concurrent requests check and update balances WITHOUT `SELECT ... FOR UPDATE`.
func TestUnlockedReadModifyWriteDoubleSpends(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	// Tenant has 10 credits; each of 5 concurrent workers wants 6 credits.
	// Only 1 should ever succeed — without FOR UPDATE, multiple slip through.
	acc, err := st.CreateTenantWithBalance(ctx, "race-demo-tenant", 10*MicroCreditsPerCredit)
	if err != nil {
		t.Fatalf("CreateTenantWithBalance failed: %v", err)
	}

	const workers = 5
	const charge = 6 * MicroCreditsPerCredit

	var wins atomic.Int32
	var wg, allRead sync.WaitGroup
	allRead.Add(workers)

	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()

			// BROKEN pattern: unlocked SELECT, then UPDATE based on stale read.
			var avail int64
			if err := st.pool.QueryRow(ctx,
				`SELECT available_balance FROM accounts WHERE tenant_id = $1`, acc.TenantID,
			).Scan(&avail); err != nil {
				allRead.Done()
				return
			}
			// Wait until all concurrent requests have read the balance (deterministic race window).
			allRead.Done()
			allRead.Wait()

			if avail < charge {
				return
			}
			if _, err := st.pool.Exec(ctx,
				`UPDATE accounts SET available_balance = $2 WHERE tenant_id = $1`,
				acc.TenantID, avail-charge,
			); err == nil {
				wins.Add(1)
			}
		}()
	}

	wg.Wait()

	t.Logf("BROKEN unlocked pattern: %d/%d concurrent 6-credit requests succeeded on a 10-credit balance!", wins.Load(), workers)
	if wins.Load() <= 1 {
		t.Fatalf("expected unlocked race to allow >1 winner, got %d", wins.Load())
	}
}

// TestReserveConcurrencyNoDoubleSpend proves that `SELECT ... FOR UPDATE` serializes
// concurrent requests on the same tenant so zero double-spending can occur.
func TestReserveConcurrencyNoDoubleSpend(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	acc, err := st.CreateTenantWithBalance(ctx, "safe-tenant", 10*MicroCreditsPerCredit)
	if err != nil {
		t.Fatalf("CreateTenantWithBalance failed: %v", err)
	}

	const workers = 20
	const charge = 6 * MicroCreditsPerCredit

	var wins, insufficient, otherErr atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})

	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start

			_, err := st.Reserve(ctx, ReserveRequest{
				TenantID:        acc.TenantID,
				IdempotencyKey:  fmt.Sprintf("req-%d", idx),
				EstimatedAmount: charge,
				TTL:             5 * time.Minute,
			})
			switch {
			case err == nil:
				wins.Add(1)
			case errors.Is(err, ErrInsufficientBalance):
				insufficient.Add(1)
			default:
				otherErr.Add(1)
				t.Errorf("unexpected error: %v", err)
			}
		}(i)
	}

	close(start)
	wg.Wait()

	t.Logf("SAFE FOR UPDATE Reserve: wins=%d insufficient=%d otherErr=%d", wins.Load(), insufficient.Load(), otherErr.Load())
	if wins.Load() != 1 || insufficient.Load() != workers-1 || otherErr.Load() != 0 {
		t.Fatalf("expected 1 win and %d insufficient, got wins=%d insufficient=%d otherErr=%d",
			workers-1, wins.Load(), insufficient.Load(), otherErr.Load())
	}

	after, err := st.GetAccount(ctx, acc.TenantID)
	if err != nil {
		t.Fatalf("GetAccount failed: %v", err)
	}
	if after.AvailableBalance != 4*MicroCreditsPerCredit || after.HeldBalance != 6*MicroCreditsPerCredit {
		t.Fatalf("unexpected balances: available=%d held=%d", after.AvailableBalance, after.HeldBalance)
	}

	ledgerSum, err := st.LedgerSum(ctx, acc.TenantID)
	if err != nil {
		t.Fatalf("LedgerSum failed: %v", err)
	}
	if after.AvailableBalance+after.HeldBalance != ledgerSum {
		t.Fatalf("ledger equity invariant broken: available+held=%d ledger=%d",
			after.AvailableBalance+after.HeldBalance, ledgerSum)
	}
}

// TestReserveIdempotencyAndConflict proves retries return the original hold even at $0 balance,
// while reusing the same key with a different amount returns ErrIdempotencyConflict (409).
func TestReserveIdempotencyAndConflict(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	acc, err := st.CreateTenantWithBalance(ctx, "idempotent-tenant", 10*MicroCreditsPerCredit)
	if err != nil {
		t.Fatalf("CreateTenantWithBalance failed: %v", err)
	}

	// 1. Drain the entire 10-credit balance with key "req-abc".
	first, err := st.Reserve(ctx, ReserveRequest{
		TenantID:        acc.TenantID,
		IdempotencyKey:  "req-abc",
		EstimatedAmount: 10 * MicroCreditsPerCredit,
		TTL:             5 * time.Minute,
	})
	if err != nil {
		t.Fatalf("initial Reserve failed: %v", err)
	}
	if first.Replayed {
		t.Fatalf("expected Replayed=false on first call")
	}

	// 2. Network dropped! Client retries the exact same request even though available_balance is now 0.
	replay, err := st.Reserve(ctx, ReserveRequest{
		TenantID:        acc.TenantID,
		IdempotencyKey:  "req-abc",
		EstimatedAmount: 10 * MicroCreditsPerCredit,
		TTL:             5 * time.Minute,
	})
	if err != nil {
		t.Fatalf("idempotent replay failed: %v", err)
	}
	if !replay.Replayed || replay.ID != first.ID {
		t.Fatalf("expected Replayed=true and id=%s, got Replayed=%v id=%s", first.ID, replay.Replayed, replay.ID)
	}

	// 3. Same key reused with a DIFFERENT amount -> must return 409 Conflict.
	_, err = st.Reserve(ctx, ReserveRequest{
		TenantID:        acc.TenantID,
		IdempotencyKey:  "req-abc",
		EstimatedAmount: 5 * MicroCreditsPerCredit,
		TTL:             5 * time.Minute,
	})
	if !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict, got %v", err)
	}

	// Balances must remain available=0, held=10 (never double-charged).
	after, err := st.GetAccount(ctx, acc.TenantID)
	if err != nil {
		t.Fatalf("GetAccount failed: %v", err)
	}
	if after.AvailableBalance != 0 || after.HeldBalance != 10*MicroCreditsPerCredit {
		t.Fatalf("unexpected balances after replay/conflict: available=%d held=%d",
			after.AvailableBalance, after.HeldBalance)
	}
}
