package store

import (
	"context"
	"errors"
	"testing"
	"time"
)

func assertLedgerInvariant(t *testing.T, st *Store, tenantID string) {
	t.Helper()
	ctx := context.Background()

	acc, err := st.GetAccount(ctx, tenantID)
	if err != nil {
		t.Fatalf("GetAccount failed: %v", err)
	}
	sum, err := st.LedgerSum(ctx, tenantID)
	if err != nil {
		t.Fatalf("LedgerSum failed: %v", err)
	}
	if acc.AvailableBalance+acc.HeldBalance != sum {
		t.Fatalf("ledger equity invariant broken: available(%d)+held(%d)=%d != ledger_sum(%d)",
			acc.AvailableBalance, acc.HeldBalance, acc.AvailableBalance+acc.HeldBalance, sum)
	}
}

func countOutboxEvents(t *testing.T, st *Store, tenantID string) int {
	t.Helper()
	var n int
	if err := st.pool.QueryRow(context.Background(),
		`SELECT COUNT(*) FROM outbox_events WHERE tenant_id = $1 AND event_type = 'usage.settled'`,
		tenantID,
	).Scan(&n); err != nil {
		t.Fatalf("count outbox events failed: %v", err)
	}
	return n
}

func TestCommitSurplusOverageAndIdempotency(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	t.Run("surplus refunds difference, sets BalanceRestored, writes ledger + outbox", func(t *testing.T) {
		acc, err := st.CreateTenantWithBalance(ctx, "commit-surplus", 10*MicroCreditsPerCredit)
		if err != nil {
			t.Fatalf("CreateTenantWithBalance: %v", err)
		}

		res, err := st.Reserve(ctx, ReserveRequest{
			TenantID:        acc.TenantID,
			IdempotencyKey:  "k-surplus",
			EstimatedAmount: 4 * MicroCreditsPerCredit,
			TTL:             5 * time.Minute,
		})
		if err != nil {
			t.Fatalf("Reserve: %v", err)
		}

		// Actual usage = 1 credit (surplus = 3 credits refunded to available).
		got, err := st.Commit(ctx, acc.TenantID, res.ID, 1*MicroCreditsPerCredit)
		if err != nil {
			t.Fatalf("Commit: %v", err)
		}
		if got.AvailableBalance != 9*MicroCreditsPerCredit || got.HeldBalance != 0 {
			t.Fatalf("unexpected balances: avail=%d held=%d", got.AvailableBalance, got.HeldBalance)
		}
		if !got.BalanceRestored || got.Replayed {
			t.Fatalf("expected BalanceRestored=true Replayed=false, got %+v", got)
		}
		if countOutboxEvents(t, st, acc.TenantID) != 1 {
			t.Fatalf("expected 1 outbox event, got %d", countOutboxEvents(t, st, acc.TenantID))
		}
		assertLedgerInvariant(t, st, acc.TenantID)

		// Idempotent Commit replay with SAME actual_amount -> succeeds without duplicate ledger/outbox rows.
		replay, err := st.Commit(ctx, acc.TenantID, res.ID, 1*MicroCreditsPerCredit)
		if err != nil {
			t.Fatalf("idempotent Commit replay failed: %v", err)
		}
		if !replay.Replayed || replay.BalanceRestored {
			t.Fatalf("expected Replayed=true BalanceRestored=false, got %+v", replay)
		}
		if countOutboxEvents(t, st, acc.TenantID) != 1 {
			t.Fatalf("idempotent replay duplicated outbox event!")
		}

		// Commit replay with DIFFERENT actual_amount -> 409 Conflict.
		_, err = st.Commit(ctx, acc.TenantID, res.ID, 2*MicroCreditsPerCredit)
		if !errors.Is(err, ErrReservationConflict) {
			t.Fatalf("expected ErrReservationConflict on different actual_amount, got %v", err)
		}
		assertLedgerInvariant(t, st, acc.TenantID)
	})

	t.Run("overage charges extra from available or fails cleanly when insufficient", func(t *testing.T) {
		acc, err := st.CreateTenantWithBalance(ctx, "commit-overage", 5*MicroCreditsPerCredit)
		if err != nil {
			t.Fatalf("CreateTenantWithBalance: %v", err)
		}

		res, err := st.Reserve(ctx, ReserveRequest{
			TenantID:        acc.TenantID,
			IdempotencyKey:  "k-overage",
			EstimatedAmount: 3 * MicroCreditsPerCredit,
			TTL:             5 * time.Minute,
		})
		if err != nil {
			t.Fatalf("Reserve: %v", err)
		}

		// Overage of +3 credits exceeds remaining 2 available -> must fail cleanly.
		_, err = st.Commit(ctx, acc.TenantID, res.ID, 6*MicroCreditsPerCredit)
		if !errors.Is(err, ErrInsufficientBalance) {
			t.Fatalf("expected ErrInsufficientBalance, got %v", err)
		}

		// Overage of +2 credits fits exactly in remaining 2 available -> succeeds, BalanceRestored=false.
		got, err := st.Commit(ctx, acc.TenantID, res.ID, 5*MicroCreditsPerCredit)
		if err != nil {
			t.Fatalf("Commit with valid overage failed: %v", err)
		}
		if got.AvailableBalance != 0 || got.HeldBalance != 0 || got.BalanceRestored {
			t.Fatalf("unexpected overage commit result: %+v", got)
		}
		assertLedgerInvariant(t, st, acc.TenantID)
	})
}

func TestReleaseAndStateMachineEnforcement(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	acc, err := st.CreateTenantWithBalance(ctx, "release-tenant", 10*MicroCreditsPerCredit)
	if err != nil {
		t.Fatalf("CreateTenantWithBalance: %v", err)
	}

	res, err := st.Reserve(ctx, ReserveRequest{
		TenantID:        acc.TenantID,
		IdempotencyKey:  "k-release",
		EstimatedAmount: 4 * MicroCreditsPerCredit,
		TTL:             5 * time.Minute,
	})
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}

	rel, err := st.Release(ctx, acc.TenantID, res.ID)
	if err != nil {
		t.Fatalf("Release: %v", err)
	}
	if rel.AvailableBalance != 10*MicroCreditsPerCredit || rel.HeldBalance != 0 || !rel.BalanceRestored {
		t.Fatalf("unexpected Release result: %+v", rel)
	}
	assertLedgerInvariant(t, st, acc.TenantID)

	// Releasing again is idempotent.
	rel2, err := st.Release(ctx, acc.TenantID, res.ID)
	if err != nil || !rel2.Replayed || rel2.BalanceRestored {
		t.Fatalf("expected idempotent Release replay, got res=%+v err=%v", rel2, err)
	}

	// Committing an already-RELEASED hold must return 409 Conflict.
	_, err = st.Commit(ctx, acc.TenantID, res.ID, 1*MicroCreditsPerCredit)
	if !errors.Is(err, ErrReservationConflict) {
		t.Fatalf("expected ErrReservationConflict committing released hold, got %v", err)
	}
}

func TestReaperExpireBatch(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	acc, err := st.CreateTenantWithBalance(ctx, "reaper-tenant", 10*MicroCreditsPerCredit)
	if err != nil {
		t.Fatalf("CreateTenantWithBalance: %v", err)
	}

	// Create 1 short-TTL hold (expires immediately) and 1 long-TTL hold (must stay RESERVED).
	shortRes, err := st.Reserve(ctx, ReserveRequest{
		TenantID:        acc.TenantID,
		IdempotencyKey:  "k-short",
		EstimatedAmount: 4 * MicroCreditsPerCredit,
		TTL:             50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Reserve short: %v", err)
	}
	_, err = st.Reserve(ctx, ReserveRequest{
		TenantID:        acc.TenantID,
		IdempotencyKey:  "k-long",
		EstimatedAmount: 3 * MicroCreditsPerCredit,
		TTL:             5 * time.Minute,
	})
	if err != nil {
		t.Fatalf("Reserve long: %v", err)
	}

	time.Sleep(80 * time.Millisecond)

	reapRes, err := st.ExpireBatch(ctx, 100)
	if err != nil {
		t.Fatalf("ExpireBatch: %v", err)
	}
	if reapRes.ExpiredCount < 1 {
		t.Fatalf("expected at least 1 expired hold, got %+v", reapRes)
	}

	// Short hold (4 credits) refunded -> available should be 7, held should be 3.
	after, err := st.GetAccount(ctx, acc.TenantID)
	if err != nil {
		t.Fatalf("GetAccount: %v", err)
	}
	if after.AvailableBalance != 7*MicroCreditsPerCredit || after.HeldBalance != 3*MicroCreditsPerCredit {
		t.Fatalf("unexpected balances after reaper: avail=%d held=%d", after.AvailableBalance, after.HeldBalance)
	}
	assertLedgerInvariant(t, st, acc.TenantID)

	// Trying to Commit the expired hold must return 409 Conflict.
	_, err = st.Commit(ctx, acc.TenantID, shortRes.ID, 1*MicroCreditsPerCredit)
	if !errors.Is(err, ErrReservationConflict) {
		t.Fatalf("expected ErrReservationConflict committing expired hold, got %v", err)
	}
}
