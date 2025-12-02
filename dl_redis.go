package dist_lock

import (
	"strconv"
	"sync"
	"time"
)

// RedisClient 定义了分布式锁底层的 redis 操作
type RedisClient interface {
	// SetNX 尝试设置 key 的值，只有当 key 不存在时才成功
	SetNX(key string, value string, expire time.Duration) (bool, error)
	// Eval 执行 lua 脚本
	Eval(script string, keys []string, args ...string) (interface{}, error)
}

// RedisLock 基于 redis 的分布式锁
type RedisLock struct {
	cli      RedisClient
	uuid     string   // 本机标识
	locked   sync.Map // key-ResID, value-锁失效的unix时间戳
	timeout  int      // 锁超时时间, 单位秒
	interval int      // 锁维护(加锁、锁续期)间隔时间, 单位秒
}

// NewRedisLock 创建一个 RedisLock
func NewRedisLock(cli RedisClient, uuid string, timeout, interval int) *RedisLock {
	redisLocker := &RedisLock{
		cli:      cli,
		uuid:     uuid,
		locked:   sync.Map{},
		timeout:  timeout,
		interval: interval,
	}

	return redisLocker
}

// lock 获取锁
func (rl *RedisLock) lock(resID ResID) {
	// SET key value NX EX timeout
	success, err := rl.cli.SetNX(string(resID), rl.uuid, time.Duration(rl.timeout)*time.Second)
	if err != nil {
		L().Errorf("rl.rdb.SetNX failed! err=%s", err.Error())
		return
	}
	if success {
		L().Infof("Got lock. resID=%s", resID)
		rl.locked.Store(resID, time.Now().Unix()+int64(rl.timeout))
	}
}

// unlock 使用 Lua 脚本安全释放锁 (KEY[1]=key, ARGV[1]=value)
var unlockLuaScript = `
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("del", KEYS[1])
else
    return 0
end
`

// unlock 释放锁
func (rl *RedisLock) unlock(resID ResID) {
	result, err := rl.cli.Eval(unlockLuaScript, []string{string(resID)}, rl.uuid)
	if err != nil {
		L().Errorf("unlockLuaScript failed! err=%s", err.Error())
		return
	}

	// Lua 脚本返回 1 表示成功删除，0 表示不匹配（未删除）
	if result == int64(1) {
		L().Infof("Released lock. resID=%s", resID)
		rl.locked.Delete(resID)
	}
}

// renewal 续租锁（使用 Lua 脚本保证原子性，类似于 unlock 脚本）
var renewLuaScript = `
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("expire", KEYS[1], ARGV[2])
else
    return 0
end
`

// renewal 续期锁
func (rl *RedisLock) renewal(resID ResID) {
	// ARGV[2] 必须是秒数
	result, err := rl.cli.Eval(renewLuaScript, []string{string(resID)}, rl.uuid, strconv.Itoa(rl.timeout))
	if err != nil {
		L().Errorf("renewLuaScript failed! err=%s", err.Error())
		return
	}
	expireTime := time.Now().Unix() + int64(rl.timeout)
	// Lua 脚本返回 1 表示成功续租，0 表示值不匹配（未续租）
	if result == int64(1) {
		L().Infof("Renewed lock. resID=%s expireTime=%d", resID, expireTime)
		rl.locked.Store(resID, expireTime)
	}
}

// hasLocked 资源id是否取得锁
func (rl *RedisLock) hasLocked(id ResID) bool {
	if _, ok := rl.locked.Load(id); ok {
		return true
	}

	return false
}
