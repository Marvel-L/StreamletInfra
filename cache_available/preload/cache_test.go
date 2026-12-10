package preload

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestPeriodicRefresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		unavailable := errors.New("下游不可用")
		calls := 0
		cache, err := New(ctx, func(context.Context) (map[string]int, error) {
			calls++
			switch calls {
			case 1:
				return map[string]int{"产品线": 1}, nil
			case 2:
				return nil, unavailable
			default:
				return map[string]int{"产品线": 2}, nil
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := cache.Get("不存在"); ok || calls != 1 {
			t.Fatal("未命中不应触发加载")
		}
		var reported error
		done := make(chan error, 1)
		go func() { done <- cache.Run(ctx, time.Minute, func(err error) { reported = err }) }()
		synctest.Wait()
		time.Sleep(time.Minute)
		synctest.Wait()
		if v, _ := cache.Get("产品线"); v != 1 || !errors.Is(reported, unavailable) {
			t.Fatal("刷新失败应报告错误并保留旧值")
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		if v, _ := cache.Get("产品线"); v != 2 || calls != 3 {
			t.Fatal("成功刷新后应读到新值")
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}

func TestWarmupFailure(t *testing.T) {
	if c, err := New(context.Background(), func(context.Context) (map[int]int, error) { return nil, nil }); err == nil || c != nil {
		t.Fatal("未取得初始快照时不能对外提供缓存")
	}
}
