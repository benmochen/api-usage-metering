package store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func isPostgresDeadlock(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "40P01"
}

func openStressStore(t *testing.T, maxConns int32) *Store {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cfg, err := pgxpool.ParseConfig(testDatabaseURL)
	if err != nil {
		t.Fatalf("parse pool config: %v", err)
	}
	cfg.MaxConns = maxConns

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("create stress pool: %v", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		t.Fatalf("ping stress pool: %v", err)
	}
	st := &Store{pool: pool}
	t.Cleanup(st.Close)
	return st
}

// TestDoubleSpendHammer fires 500 concurrent goroutines against a single 10,000-credit wallet:
//   - 375 fresh unique requests (75%) at 100 credits each
//   - 100 exact duplicate retries (20%) hammering live winning keys concurrently
//   -  25 tampered-payload conflicts (5%) reusing live winning keys with a different amount
//
// Proves: exactly 100 fresh wins, 100 replays, 25 conflicts, 275 insufficient,
// available == 0, held == 10,000, 0 deadlocks, 0 races, and intact ledger invariant.
func TestDoubleSpendHammer(t *testing.T) {
	st := openStressStore(t, 32)
	ctx := context.Background()

	const (
		initialCredits = 10_000
		chargeCredits  = 100
		freshWorkers   = 375 // 75% of 500
		retryWorkers   = 100 // 20% of 500
		tamperWorkers  = 25  //  5% of 500
	)

	acc, err := st.CreateTenantWithBalance(ctx, "hammer-tenant", initialCredits*MicroCreditsPerCredit)
	if err != nil {
		t.Fatalf("CreateTenantWithBalance: %v", err)
	}

	var freshWins, replays, insufficient, conflicts, deadlocks, otherErr atomic.Int32
	retryKeys := make(chan string, retryWorkers)
	tamperKeys := make(chan string, tamperWorkers)

	var wg sync.WaitGroup
	start := make(chan struct{})

	// 1. Launch 375 fresh concurrent Reserve goroutines.
	for i := range freshWorkers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start

			key := fmt.Sprintf("hammer-key-%d", idx)
			res, err := st.Reserve(ctx, ReserveRequest{
				TenantID:        acc.TenantID,
				IdempotencyKey:  key,
				EstimatedAmount: chargeCredits * MicroCreditsPerCredit,
				TTL:             5 * time.Minute,
			})
			switch {
			case err == nil && !res.Replayed:
				n := freshWins.Add(1)
				if n <= retryWorkers {
					retryKeys <- key
				}
				if n <= tamperWorkers {
					tamperKeys <- key
				}
			case err == nil && res.Replayed:
				replays.Add(1)
			case errors.Is(err, ErrInsufficientBalance):
				insufficient.Add(1)
			case isPostgresDeadlock(err):
				deadlocks.Add(1)
			default:
				otherErr.Add(1)
				t.Errorf("fresh worker %d unexpected error: %v", idx, err)
			}
		}(i)
	}

	// 2. Launch 100 concurrent duplicate-retry goroutines (20% of 500).
	for i := range retryWorkers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			key := <-retryKeys

			res, err := st.Reserve(ctx, ReserveRequest{
				TenantID:        acc.TenantID,
				IdempotencyKey:  key,
				EstimatedAmount: chargeCredits * MicroCreditsPerCredit,
				TTL:             5 * time.Minute,
			})
			switch {
			case err == nil && res.Replayed:
				replays.Add(1)
			case isPostgresDeadlock(err):
				deadlocks.Add(1)
			default:
				otherErr.Add(1)
				t.Errorf("retry worker %d (key=%s) expected replay, got res=%+v err=%v", idx, key, res, err)
			}
		}(i)
	}

	// 3. Launch 25 concurrent tampered-payload goroutines (5% of 500).
	for i := range tamperWorkers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			key := <-tamperKeys

			_, err := st.Reserve(ctx, ReserveRequest{
				TenantID:        acc.TenantID,
				IdempotencyKey:  key,
				EstimatedAmount: (chargeCredits + 50) * MicroCreditsPerCredit, // Tampered amount -> 409!
				TTL:             5 * time.Minute,
			})
			switch {
			case errors.Is(err, ErrIdempotencyConflict):
				conflicts.Add(1)
			case isPostgresDeadlock(err):
				deadlocks.Add(1)
			default:
				otherErr.Add(1)
				t.Errorf("tamper worker %d (key=%s) expected ErrIdempotencyConflict, got err=%v", idx, key, err)
			}
		}(i)
	}

	close(start)
	wg.Wait()

	t.Logf("Double-Spend Hammer (500 goroutines): freshWins=%d replays=%d conflicts=%d insufficient=%d deadlocks=%d otherErr=%d",
		freshWins.Load(), replays.Load(), conflicts.Load(), insufficient.Load(), deadlocks.Load(), otherErr.Load())

	if deadlocks.Load() != 0 {
		t.Fatalf("detected %d Postgres deadlocks!", deadlocks.Load())
	}
	if otherErr.Load() != 0 {
		t.Fatalf("detected %d unexpected errors", otherErr.Load())
	}
	if freshWins.Load() != 100 {
		t.Fatalf("expected exactly 100 fresh wins, got %d", freshWins.Load())
	}
	if replays.Load() != retryWorkers {
		t.Fatalf("expected %d idempotent replays, got %d", retryWorkers, replays.Load())
	}
	if conflicts.Load() != tamperWorkers {
		t.Fatalf("expected %d tampered conflicts (409), got %d", tamperWorkers, conflicts.Load())
	}
	if insufficient.Load() != freshWorkers-100 {
		t.Fatalf("expected %d insufficient-balance rejections, got %d", freshWorkers-100, insufficient.Load())
	}

	after, err := st.GetAccount(ctx, acc.TenantID)
	if err != nil {
		t.Fatalf("GetAccount: %v", err)
	}
	if after.AvailableBalance != 0 || after.HeldBalance != initialCredits*MicroCreditsPerCredit {
		t.Fatalf("expected available=0 held=%d, got available=%d held=%d",
			initialCredits*MicroCreditsPerCredit, after.AvailableBalance, after.HeldBalance)
	}
	assertLedgerInvariant(t, st, acc.TenantID)
}

// TestCommitVsReaperRace races 50 Commit goroutines against 5 concurrent Reaper workers
// on 50 short-TTL holds expiring simultaneously.
// Proves: 0 deadlocks, every hold settles cleanly as COMMITTED or EXPIRED,
// held == 0, outbox count == committed count, and available + held == SUM(ledger_entries).
func TestCommitVsReaperRace(t *testing.T) {
	st := openStressStore(t, 32)
	ctx := context.Background()

	const (
		numHolds      = 50
		reaperWorkers = 5
		estAmount     = 100 * MicroCreditsPerCredit
		actualAmount  = 60 * MicroCreditsPerCredit
		holdTTL       = 180 * time.Millisecond
	)

	acc, err := st.CreateTenantWithBalance(ctx, "commit-reaper-tenant", int64(numHolds)*estAmount)
	if err != nil {
		t.Fatalf("CreateTenantWithBalance: %v", err)
	}

	resIDs := make([]string, numHolds)
	for i := range numHolds {
		res, err := st.Reserve(ctx, ReserveRequest{
			TenantID:        acc.TenantID,
			IdempotencyKey:  fmt.Sprintf("race-hold-%d", i),
			EstimatedAmount: estAmount,
			TTL:             holdTTL,
		})
		if err != nil {
			t.Fatalf("Reserve %d: %v", i, err)
		}
		resIDs[i] = res.ID
	}

	// Wait right at the expiration boundary so all 50 holds are eligible for both Commit and Reaper head-on.
	time.Sleep(holdTTL)

	var commitWins, commitConflicts, reaperExpired, deadlocks, otherErr atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})

	// 1. Launch 50 Commit goroutines (one per hold).
	for i := range numHolds {
		wg.Add(1)
		go func(resID string) {
			defer wg.Done()
			<-start

			_, err := st.Commit(ctx, acc.TenantID, resID, actualAmount)
			switch {
			case err == nil:
				commitWins.Add(1)
			case errors.Is(err, ErrReservationConflict):
				// Reaper beat us and already marked it EXPIRED -> expected!
				commitConflicts.Add(1)
			case isPostgresDeadlock(err):
				deadlocks.Add(1)
			default:
				otherErr.Add(1)
				t.Errorf("Commit(%s) unexpected error: %v", resID, err)
			}
		}(resIDs[i])
	}

	// 2. Launch 5 concurrent Reaper goroutines sweeping expired holds until none remain.
	reaperCtx, stopReapers := context.WithTimeout(ctx, 5*time.Second)
	defer stopReapers()

	for i := range reaperWorkers {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			<-start

			for {
				res, err := st.ExpireBatch(reaperCtx, 25)
				if err != nil {
					if isPostgresDeadlock(err) {
						deadlocks.Add(1)
					} else if !errors.Is(err, context.Canceled) {
						otherErr.Add(1)
						t.Errorf("Reaper %d unexpected error: %v", workerID, err)
					}
					return
				}
				reaperExpired.Add(int32(res.ExpiredCount))

				// Stop once all 50 holds have been claimed by either Commit or Reaper.
				if commitWins.Load()+reaperExpired.Load() >= numHolds {
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
		}(i)
	}

	close(start)
	wg.Wait()

	t.Logf("Commit vs Reaper Race (50 holds, 5 Reapers): committed=%d expired=%d commitConflicts=%d deadlocks=%d otherErr=%d",
		commitWins.Load(), reaperExpired.Load(), commitConflicts.Load(), deadlocks.Load(), otherErr.Load())

	if deadlocks.Load() != 0 {
		t.Fatalf("detected %d Postgres deadlocks!", deadlocks.Load())
	}
	if otherErr.Load() != 0 {
		t.Fatalf("detected %d unexpected errors", otherErr.Load())
	}
	if commitWins.Load()+reaperExpired.Load() != numHolds {
		t.Fatalf("expected committed(%d) + expired(%d) == %d", commitWins.Load(), reaperExpired.Load(), numHolds)
	}
	if commitConflicts.Load() != reaperExpired.Load() {
		t.Fatalf("expected commitConflicts(%d) == reaperExpired(%d)", commitConflicts.Load(), reaperExpired.Load())
	}

	after, err := st.GetAccount(ctx, acc.TenantID)
	if err != nil {
		t.Fatalf("GetAccount: %v", err)
	}
	if after.HeldBalance != 0 {
		t.Fatalf("expected held_balance == 0 after all holds settled, got %d", after.HeldBalance)
	}

	expectedAvailable := int64(numHolds)*estAmount - int64(commitWins.Load())*actualAmount
	if after.AvailableBalance != expectedAvailable {
		t.Fatalf("expected available_balance == %d, got %d", expectedAvailable, after.AvailableBalance)
	}

	if outboxCount := countOutboxEvents(t, st, acc.TenantID); outboxCount != int(commitWins.Load()) {
		t.Fatalf("expected outbox events (%d) == commitWins (%d)", outboxCount, commitWins.Load())
	}

	assertLedgerInvariant(t, st, acc.TenantID)
}
