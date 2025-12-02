package dist_lock

import (
	"database/sql"
	"fmt"
	"os"
	"time"
)

type DistLockerMode int // 锁模式
const (
	DistLock_Mode_Mysql = iota
	DistLock_Mode_Redis
)

// 资源ID，建议使用 服务名+数值
type ResID string

// Locker 分布式锁接口
type Locker interface {
	lock(resID ResID)
	unlock(resID ResID)
	renewal(resID ResID)
	hasLocked(resID ResID) bool
}

// DistributedLock 分布式锁
type DistributedLock struct {
	mode     DistLockerMode
	locker   Locker
	res      []ResID
	interval int
}

// Init 初始化
// mode = DistLocker_Mode_Mysql, 复用go标准库的mysql句柄 sql.DB，且需要事先建表 TableDistributedLock;
// mode = DistLocker_Mode_Redis, 需要实现 RedisClient 接口;
func (dl *DistributedLock) Init(mode DistLockerMode, db interface{}, res []ResID, timeout int, interval int) {
	dl.mode = mode
	dl.res = res
	dl.interval = interval

	ip, err := GetOutboundIP()
	if err != nil {
		L().Fatalf("utils.GetOutboundIP failed! err=%s", err.Error())
		return
	}
	uuid := fmt.Sprintf("dist_lock@%s_%d_%d", ip.String(), os.Getpid(), time.Now().Unix())

	if mode == DistLock_Mode_Mysql {
		if sqlDB, ok := db.(*sql.DB); !ok {
			L().Fatalf("invalid sql.DB")
		} else {
			dl.locker = NewMysqlLock(sqlDB, uuid, res, timeout, interval)
		}
	} else if mode == DistLock_Mode_Redis {
		if cli, ok := db.(RedisClient); !ok {
			L().Fatalf("invalid RedisClient")
		} else {
			dl.locker = NewRedisLock(cli, uuid, timeout, interval)
		}
	} else {
		L().Fatalf("invalid DistLockMode=%d", mode)
	}

	dl.runAsync()
}

// runAsync 异步启动
func (dl *DistributedLock) runAsync() {
	go dl.work()
}

// work 工作协程，尝试加锁、锁续期等
//  1. 对未获取到锁的资源，尝试加锁；
//  2. 对已经获取到锁的某些资源，进行续期；
func (dl *DistributedLock) work() {
	defer func() {
		if err := recover(); err != nil {
			L().Errorf("work panic! err=%s", err)
			PrintStack()
			go dl.work()
		}
	}()

	locker := dl.locker
	ticker := time.NewTicker(time.Duration(dl.interval) * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			for i := 0; i < len(dl.res); i++ {
				// 续签锁
				if locker.hasLocked(dl.res[i]) {
					locker.renewal(dl.res[i])
				}
				// 获取分布式锁
				locker.lock(dl.res[i])
			}
		}
	}
}

// hasLocked 判断资源是否被锁住
func (dl *DistributedLock) hasLocked(id ResID) bool {
	return dl.locker.hasLocked(id)
}

// CheckLockStatus 检查锁状态
//
//	参数：hadLocked, 表示之前的锁状态
//	返回值:
//		   1，表示原先没有锁，此次也未获得锁；
//		   2，表示原先有锁，此次没有锁了；
//		   3，表示原先没有锁，此时获得锁；
//		   4，表示原先有锁，此时也有锁；
func (dl *DistributedLock) CheckLockStatus(hadLocked *bool, resID ResID) int {
	if !dl.hasLocked(resID) { // 未获得锁
		if !*hadLocked { // 原先也没有锁
			return 1
		}
		// 原先有锁，现在无锁
		*hadLocked = false
		return 2
	}

	// 原先无锁，现在有锁
	if !*hadLocked {
		*hadLocked = true
		return 3
	}

	// 原先有锁，现在也有锁
	return 4
}
