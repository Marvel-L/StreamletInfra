package ttljitter

import (
	"math"
	"testing"
	"time"
)

func TestTTL(t *testing.T) {
	const base, window = 10 * time.Minute, 2 * time.Minute
	for i := 0; i < 256; i++ {
		v, err := TTL(base, window)
		if err != nil || v < base || v >= base+window {
			t.Fatalf("有效期不在随机区间内：%v, %v", v, err)
		}
	}
	if v, err := TTL(base, 0); v != base || err != nil {
		t.Fatalf("关闭抖动后应使用基础 TTL：%v, %v", v, err)
	}
	for _, tc := range [][2]time.Duration{{0, window}, {base, -1}, {math.MaxInt64, 2}} {
		if _, err := TTL(tc[0], tc[1]); err == nil {
			t.Fatalf("应拒绝无效配置：%v", tc)
		}
	}
}
