package singleflight

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
)

func TestShareInFlightOnly(t *testing.T) {
	for _, wantErr := range []error{nil, errors.New("下游不可用")} {
		synctest.Test(t, func(t *testing.T) {
			var g Group[string, int]
			var calls atomic.Int32
			release := make(chan struct{})
			load := func(context.Context) (int, error) { calls.Add(1); <-release; return 7, wantErr }
			ctx := context.Background()
			for i := 0; i < 12; i++ {
				go func() {
					v, err := g.Do(ctx, "群A", load)
					if v != 7 || err != wantErr {
						t.Errorf("未共享结果：%d, %v", v, err)
					}
				}()
			}
			synctest.Wait()
			if calls.Load() != 1 {
				t.Fatalf("同一个 key 有 %d 次回源", calls.Load())
			}
			if v, err := g.Do(ctx, "群B", func(context.Context) (int, error) { return 9, nil }); v != 9 || err != nil {
				t.Fatal("不同 key 不应互相阻塞")
			}
			waitCtx, cancel := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { _, err := g.Do(waitCtx, "群A", load); done <- err }()
			synctest.Wait()
			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			close(release)
			synctest.Wait()
			_, _ = g.Do(ctx, "群A", load)
			if calls.Load() != 2 {
				t.Fatal("批次结束后不应持久缓存本次结果")
			}
		})
	}
}
