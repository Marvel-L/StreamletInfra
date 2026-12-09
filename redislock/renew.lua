-- KEYS[1] 是锁的键，ARGV[1] 是本次加锁的凭证，ARGV[2] 是有效期（毫秒）。
-- 只有锁仍属于自己才续约：从现在起重新计时，而不是在剩余时间上累加。
if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("PEXPIRE", KEYS[1], ARGV[2])
end
return 0
