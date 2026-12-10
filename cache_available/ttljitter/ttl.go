// Package ttljitter 为每次缓存写入生成带随机增量的 TTL，错开不同 key 的过期时间。
package ttljitter

import (
	"errors"
	"math"
	"math/rand/v2"
	"time"
)

// TTL 返回 [base, base+window) 内的有效期。window 为零表示使用固定 TTL。
// 每次写入 key 时应重新调用；若整批复用同一个结果，过期时间仍然集中。
func TTL(base, window time.Duration) (time.Duration, error) {
	if base <= 0 || window < 0 {
		return 0, errors.New("基础 TTL 必须大于零，随机窗口不能为负")
	}
	if window == 0 {
		return base, nil
	}
	if window-1 > math.MaxInt64-base {
		return 0, errors.New("基础 TTL 加随机增量可能溢出")
	}
	return base + time.Duration(rand.Int64N(int64(window))), nil
}
