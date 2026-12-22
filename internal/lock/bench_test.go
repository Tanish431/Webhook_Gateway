package lock

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func benchClient(b *testing.B) *redis.Client {
	b.Helper()
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	ctx := context.Background()
	rdb, err := Connect(ctx, addr, "", 14)
	if err != nil {
		b.Skipf("redis unavailable at %s: %v", addr, err)
	}
	if err := rdb.FlushDB(ctx).Err(); err != nil {
		b.Fatalf("flush redis test db: %v", err)
	}
	b.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

// BenchmarkLockAcquireRelease measures one uncontended acquire + release
// round trip through the Lua scripts.
func BenchmarkLockAcquireRelease(b *testing.B) {
	rdb := benchClient(b)
	ctx := context.Background()
	m := NewManager(rdb, 30*time.Second)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := "bench-key-" + string(rune('a'+i%26))
		token, ok, err := m.Acquire(ctx, 1, key, "bench", 0)
		if err != nil || !ok || token <= 0 {
			b.Fatalf("acquire: ok=%v token=%d err=%v", ok, token, err)
		}
		if _, err := m.Release(ctx, 1, key, "bench", token); err != nil {
			b.Fatalf("release: %v", err)
		}
	}
}

// BenchmarkConcurrencySlot measures one uncontended slot acquire + release.
func BenchmarkConcurrencySlot(b *testing.B) {
	rdb := benchClient(b)
	ctx := context.Background()
	m := NewManager(rdb, 30*time.Second)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ok, err := m.AcquireSlot(ctx, 1, "bench-slot", 16, 30*time.Second)
		if err != nil || !ok {
			b.Fatalf("acquire slot: ok=%v err=%v", ok, err)
		}
		if err := m.ReleaseSlot(ctx, 1, "bench-slot"); err != nil {
			b.Fatalf("release slot: %v", err)
		}
	}
}
