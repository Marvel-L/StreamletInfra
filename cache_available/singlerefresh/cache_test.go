package singlerefresh

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestRefreshFailureAndTakeover(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var cache Cache[int]
		var calls atomic.Int32
		release := make(chan struct{})
		unavailable := errors.New("首次刷新失败")
		load := func(context.Context) (int, time.Time, error) {
			n := calls.Add(1)
			if n == 1 {
				<-release
				return 0, time.Time{}, unavailable
			}
			return int(n), time.Now().Add(time.Minute), nil
		}
		ctx := context.Background()
		leader := make(chan error, 1)
		go func() { _, err := cache.Get(ctx, load); leader <- err }()
		synctest.Wait()
		for i := 0; i < 10; i++ {
			go func() {
				if v, err := cache.Get(ctx, load); v != 2 || err != nil {
					t.Errorf("等待者应复用接手者的新值：%d, %v", v, err)
				}
			}()
		}
		synctest.Wait()
		if calls.Load() != 1 {
			t.Fatal("同一时刻只能有一个刷新者")
		}
		close(release)
		if err := <-leader; err != unavailable {
			t.Fatal(err)
		}
		synctest.Wait()
		if v, err := cache.Get(ctx, load); err != nil || v != 2 || calls.Load() != 2 {
			t.Fatal("有效期内不应重复刷新")
		}
		time.Sleep(time.Minute)
		if v, err := cache.Get(ctx, load); err != nil || v != 3 {
			t.Fatal("过期后应重新加载")
		}
	})
}

func TestRejectExpiredValue(t *testing.T) {
	var cache Cache[string]
	_, err := cache.Get(context.Background(), func(context.Context) (string, time.Time, error) {
		return "过期值", time.Now().Add(-time.Minute), nil
	})
	if err == nil {
		t.Fatal("已过期的结果不应写入缓存")
	}
}
