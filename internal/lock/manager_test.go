package lock

import (
	"context"
	"os"
	"testing"
	"time"
)

const testRedisDB = 14

func testManager(t *testing.T, ttl time.Duration) *Manager {
	t.Helper()
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	ctx := context.Background()
	rdb, err := Connect(ctx, addr, "", testRedisDB)
	if err != nil {
		t.Skipf("redis unavailable at %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = rdb.Close() })
	if err := rdb.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("flush redis: %v", err)
	}
	return NewManager(rdb, ttl)
}

func TestAcquireIsExclusiveAndFencingIncrements(t *testing.T) {
	m := testManager(t, 2*time.Second)
	ctx := context.Background()

	token, ok, err := m.Acquire(ctx, 1, "cus_1", "owner-a", 0)
	if err != nil || !ok {
		t.Fatalf("acquire a: token=%d ok=%v err=%v", token, ok, err)
	}
	if token != 1 {
		t.Fatalf("first token = %d, want 1", token)
	}

	if _, ok, err := m.Acquire(ctx, 1, "cus_1", "owner-b", 0); err != nil || ok {
		t.Fatalf("second acquire should fail while held: ok=%v err=%v", ok, err)
	}

	// Different key is independent.
	if token2, ok, err := m.Acquire(ctx, 1, "cus_2", "owner-b", 0); err != nil || !ok || token2 != 1 {
		t.Fatalf("other key acquire: token=%d ok=%v err=%v", token2, ok, err)
	}

	if ok, err := m.Release(ctx, 1, "cus_1", "owner-a", token); err != nil || !ok {
		t.Fatalf("release a: ok=%v err=%v", ok, err)
	}
	token2, ok, err := m.Acquire(ctx, 1, "cus_1", "owner-b", 0)
	if err != nil || !ok {
		t.Fatalf("re-acquire b: ok=%v err=%v", ok, err)
	}
	if token2 != 2 {
		t.Fatalf("token after re-acquire = %d, want 2", token2)
	}
}

func TestRenewAndReleaseRequireOwnership(t *testing.T) {
	m := testManager(t, 2*time.Second)
	ctx := context.Background()

	token, ok, err := m.Acquire(ctx, 1, "cus_1", "owner-a", 0)
	if err != nil || !ok {
		t.Fatalf("acquire: %v %v", ok, err)
	}
	if ok, err := m.Renew(ctx, 1, "cus_1", "owner-b", token); err != nil || ok {
		t.Fatalf("renew by non-owner: ok=%v err=%v", ok, err)
	}
	if ok, err := m.Renew(ctx, 1, "cus_1", "owner-a", token); err != nil || !ok {
		t.Fatalf("renew by owner: ok=%v err=%v", ok, err)
	}
	if ok, err := m.Release(ctx, 1, "cus_1", "owner-b", token); err != nil || ok {
		t.Fatalf("release by non-owner: ok=%v err=%v", ok, err)
	}
	// Still held by owner-a after the failed release attempt.
	if _, ok, err := m.Acquire(ctx, 1, "cus_1", "owner-b", 0); err != nil || ok {
		t.Fatalf("lock should still be held: ok=%v err=%v", ok, err)
	}
	if ok, err := m.Release(ctx, 1, "cus_1", "owner-a", token); err != nil || !ok {
		t.Fatalf("release by owner: ok=%v err=%v", ok, err)
	}
}

func TestLockExpiryAndFloorReseed(t *testing.T) {
	m := testManager(t, 120*time.Millisecond)
	ctx := context.Background()

	token, ok, err := m.Acquire(ctx, 1, "cus_1", "owner-a", 0)
	if err != nil || !ok {
		t.Fatalf("acquire: %v %v", ok, err)
	}
	time.Sleep(180 * time.Millisecond)

	// Lock expired, so another owner can acquire; the old owner cannot renew.
	token2, ok, err := m.Acquire(ctx, 1, "cus_1", "owner-b", 0)
	if err != nil || !ok {
		t.Fatalf("acquire after expiry: ok=%v err=%v", ok, err)
	}
	if token2 <= token {
		t.Fatalf("token after expiry = %d, want > %d", token2, token)
	}
	if ok, err := m.Renew(ctx, 1, "cus_1", "owner-a", token); err != nil || ok {
		t.Fatalf("stale owner renewed: ok=%v err=%v", ok, err)
	}

	// Simulate Redis losing its counters (flush): the floor from Postgres
	// forces the next token above what was recorded.
	if err := m.rdb.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	token3, ok, err := m.Acquire(ctx, 1, "cus_1", "owner-c", 5)
	if err != nil || !ok {
		t.Fatalf("acquire with floor: ok=%v err=%v", ok, err)
	}
	if token3 != 6 {
		t.Fatalf("token with floor 5 = %d, want 6", token3)
	}
}

func TestReadyKeySet(t *testing.T) {
	m := testManager(t, 2*time.Second)
	ctx := context.Background()

	if _, ok, err := m.PopReadyKey(ctx); err != nil || ok {
		t.Fatalf("pop from empty set: ok=%v err=%v", ok, err)
	}
	keys := []ReadyKey{
		{DestinationID: 1, OrderingKey: "cus_1"},
		{DestinationID: 1, OrderingKey: "cus_2"},
		{DestinationID: 2, OrderingKey: "cus:with:colons"},
	}
	if err := m.AddReadyKeys(ctx, keys); err != nil {
		t.Fatalf("add: %v", err)
	}
	count, err := m.ReadyCount(ctx)
	if err != nil || count != 3 {
		t.Fatalf("ready count = %d err=%v, want 3", count, err)
	}
	seen := map[ReadyKey]bool{}
	for i := 0; i < 3; i++ {
		k, ok, err := m.PopReadyKey(ctx)
		if err != nil || !ok {
			t.Fatalf("pop %d: ok=%v err=%v", i, ok, err)
		}
		seen[k] = true
	}
	for _, k := range keys {
		if !seen[k] {
			t.Errorf("key %+v was not popped back", k)
		}
	}
	if count, _ := m.ReadyCount(ctx); count != 0 {
		t.Fatalf("ready count after draining = %d, want 0", count)
	}
}
