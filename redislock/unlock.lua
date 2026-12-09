-- KEYS[1] 是锁的键，ARGV[1] 是调用者加锁时生成的凭证。
-- 把比较和删除放在同一段脚本中，避免旧持有者误删新持有者的锁。
if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("DEL", KEYS[1])
end
return 0
