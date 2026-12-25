package edge

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
)

var testRedisAddr string

func TestMain(m *testing.M) {
	if envAddr := os.Getenv("REDIS_ADDR"); envAddr != "" {
		testRedisAddr = envAddr
		os.Exit(m.Run())
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	redisContainer, err := tcredis.Run(ctx, "redis:7-alpine")
	if err != nil {
		fmt.Fprintf(os.Stderr, "start redis testcontainer: %v\n", err)
		os.Exit(1)
	}

	endpoint, err := redisContainer.Endpoint(ctx, "")
	if err != nil {
		_ = redisContainer.Terminate(context.Background())
		fmt.Fprintf(os.Stderr, "get redis endpoint: %v\n", err)
		os.Exit(1)
	}
	testRedisAddr = endpoint

	code := m.Run()

	termCtx, termCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer termCancel()
	_ = redisContainer.Terminate(termCtx)

	os.Exit(code)
}

func openTestGate(t *testing.T, cfg Config) *Gate {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	g, err := New(ctx, testRedisAddr, cfg)
	if err != nil {
		t.Fatalf("connect test redis gate: %v", err)
	}
	t.Cleanup(func() { _ = g.Close() })
	return g
}

// TestEdgeGateLuaAtomicRateLimit proves 50 concurrent goroutines racing a 10-token bucket
// let EXACTLY 10 through and reject 40 with 429 (zero race conditions inside Lua).
func TestEdgeGateLuaAtomicRateLimit(t *testing.T) {
	g := openTestGate(t, Config{
		Capacity:     10,
		RefillPerSec: 0.001, // Effectively frozen during the burst test.
		ExhaustedTTL: 30 * time.Second,
		APIKeyTTL:    60 * time.Second,
	})
	ctx := context.Background()

	const workers = 50
	var allowed, limited, otherErr atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})

	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start

			dec, err := g.Check(ctx, "tenant-burst-race")
			if err != nil {
				otherErr.Add(1)
				t.Errorf("Check error: %v", err)
				return
			}
			switch dec.StatusCode {
			case http.StatusOK:
				allowed.Add(1)
			case http.StatusTooManyRequests:
				limited.Add(1)
			default:
				otherErr.Add(1)
				t.Errorf("unexpected status: %+v", dec)
			}
		}()
	}

	close(start)
	wg.Wait()

	t.Logf("Lua Token Bucket (50 concurrent, capacity=10): allowed=%d rateLimited429=%d errors=%d",
		allowed.Load(), limited.Load(), otherErr.Load())
	if allowed.Load() != 10 || limited.Load() != 40 || otherErr.Load() != 0 {
		t.Fatalf("expected allowed=10 limited=40 errors=0, got allowed=%d limited=%d errors=%d",
			allowed.Load(), limited.Load(), otherErr.Load())
	}
}

func TestEdgeGateRefillAndExhaustedInvalidation(t *testing.T) {
	g := openTestGate(t, Config{
		Capacity:     2,
		RefillPerSec: 20, // 1 token every 50ms.
		ExhaustedTTL: 30 * time.Second,
		APIKeyTTL:    60 * time.Second,
	})
	ctx := context.Background()
	tenantID := "tenant-refill-exhaust"

	// 1. Drain the 2-token bucket.
	for i := range 2 {
		dec, err := g.Check(ctx, tenantID)
		if err != nil || !dec.Allowed {
			t.Fatalf("call %d expected allowed, got dec=%+v err=%v", i, dec, err)
		}
	}
	dec, err := g.Check(ctx, tenantID)
	if err != nil || dec.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("expected 429 on empty bucket, got dec=%+v err=%v", dec, err)
	}

	// 2. Wait 80ms (> 50ms) -> at least 1 token refills.
	time.Sleep(80 * time.Millisecond)
	dec, err = g.Check(ctx, tenantID)
	if err != nil || !dec.Allowed {
		t.Fatalf("expected refill to allow request, got dec=%+v err=%v", dec, err)
	}

	// 3. Mark exhausted -> instant 402 fast-reject!
	if err := g.MarkExhausted(ctx, tenantID); err != nil {
		t.Fatalf("MarkExhausted: %v", err)
	}
	dec, err = g.Check(ctx, tenantID)
	if err != nil || !dec.IsFastRejected402() {
		t.Fatalf("expected 402 fast-reject when exhausted, got dec=%+v err=%v", dec, err)
	}

	// 4. Simulate post-commit ClearExhausted (e.g., after TopUp) -> unblocked immediately!
	if err := g.ClearExhausted(ctx, tenantID); err != nil {
		t.Fatalf("ClearExhausted: %v", err)
	}
	time.Sleep(60 * time.Millisecond)
	dec, err = g.Check(ctx, tenantID)
	if err != nil || !dec.Allowed {
		t.Fatalf("expected request allowed after ClearExhausted, got dec=%+v err=%v", dec, err)
	}
}

func TestAPIKeyCacheRoundTrip(t *testing.T) {
	g := openTestGate(t, DefaultConfig())
	ctx := context.Background()

	if _, hit, err := g.GetCachedAPIKeyTenant(ctx, "missing-hash"); err != nil || hit {
		t.Fatalf("expected cache miss, got hit=%v err=%v", hit, err)
	}
	if err := g.CacheAPIKeyTenant(ctx, "abc123hash", "tenant-42"); err != nil {
		t.Fatalf("CacheAPIKeyTenant: %v", err)
	}
	got, hit, err := g.GetCachedAPIKeyTenant(ctx, "abc123hash")
	if err != nil || !hit || got != "tenant-42" {
		t.Fatalf("expected cache hit tenant-42, got val=%q hit=%v err=%v", got, hit, err)
	}
}
