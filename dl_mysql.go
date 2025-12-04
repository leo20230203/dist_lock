package dist_lock

import (
	"database/sql"
	"sync"
	"time"
)

// MysqlLock 基于 mysql 的分布式锁
type MysqlLock struct {
	db       *sql.DB  // mysql 句柄
	uuid     string   // 本机标识
	locked   sync.Map // key-ResID, value-锁失效的unix时间戳
	timeout  int      // 锁超时时间, 单位秒
	interval int      // 锁维护(加锁、锁续期)间隔时间, 单位秒
}

// NewMysqlLock 创建 mysql 分布式锁
func NewMysqlLock(db *sql.DB, uuid string, res []ResID, timeout, interval int) *MysqlLock {
	locker := &MysqlLock{
		db:       db,
		uuid:     uuid,
		locked:   sync.Map{},
		timeout:  timeout,
		interval: interval,
	}
	for i := 0; i < len(res); i++ {
		// 插入一条空资源记录，后期加锁/释放锁都要基于这条资源记录
		affected, err := locker.execInsertTblDistributedLock(&TableDistributedLock{RES_ID: string(res[i])})
		if err != nil {
			L().Fatalf("InsertTblDistributedLock failed! err=%s", err.Error())
		}
		L().Infof("NewMysqlLocker successfully. uuid=%s timeout=%d interval=%d affected=%d",
			locker.uuid, locker.timeout, locker.interval, affected)
	}

	return locker
}

// lock 获取锁
func (ml *MysqlLock) lock(resID ResID) {
	row := TableDistributedLock{
		RES_ID:      string(resID),
		HOLDER:      ml.uuid,
		EXPIRE_TIME: time.Now().Unix() + int64(ml.timeout),
	}

	affectRow, err := ml.execUpdateHolder(&row)
	if err != nil {
		L().Errorf("ml.execUpdateHolder failed! err=%s", err.Error())
		return
	}
	if affectRow > 0 {
		L().Infof("Got lock. resID=%s", resID)
		ml.locked.Store(resID, row.EXPIRE_TIME)
	} else {
		// do nothing
		// 即使是锁的拥有者来执行 execUpdateHolder，affectRow 也可能等于0，因为记录更新的前提条件是锁记录已经过期了，
		// 所以将 ml.locked.Delete(resID) 的逻辑放到 renewal 中
	}
}

// unlock 释放锁
func (ml *MysqlLock) unlock(resID ResID) {
	row := TableDistributedLock{
		RES_ID:      string(resID),
		HOLDER:      "",
		EXPIRE_TIME: 0,
	}

	affectRow, err := ml.execClearHolder(&row)
	if err != nil {
		L().Errorf("ml.execClearHolder failed! err=%s", err.Error())
		return
	}
	if affectRow > 0 {
		L().Infof("Release lock. resID=%s", resID)
		ml.locked.Delete(resID)
	}
}

// renewal 续期锁
func (ml *MysqlLock) renewal(resID ResID) {
	row := TableDistributedLock{
		RES_ID:      string(resID),
		HOLDER:      ml.uuid,
		EXPIRE_TIME: time.Now().Unix() + int64(ml.timeout),
	}

	affectRow, err := ml.execExtendExpire(&row)
	if err != nil {
		L().Errorf(" ml.execExtendExpire failed! err=%s", err.Error())
		return
	}
	if affectRow > 0 {
		L().Infof("Renewal lock. resID=%s expireTime=%d", resID, row.EXPIRE_TIME)
		ml.locked.Store(resID, row.EXPIRE_TIME)
	} else if _, ok := ml.locked.Load(resID); ok {
		// 未能续期锁，删除 resID
		ml.locked.Delete(resID)
	}
}

// hasLocked 资源id是否取得锁
func (ml *MysqlLock) hasLocked(id ResID) bool {
	if _, ok := ml.locked.Load(id); ok {
		return true
	}

	return false
}

// ======================================================================================================================
// 表 DISTRIBUTED_LOCK
// ======================================================================================================================
type TableDistributedLock struct {
	RES_ID      string
	HOLDER      string
	EXPIRE_TIME int64
}

// execInsertTblDistributedLock 插入记录
func (ml *MysqlLock) execInsertTblDistributedLock(row *TableDistributedLock) (int64, error) {
	strSql := `INSERT IGNORE INTO DISTRIBUTED_LOCK(RES_ID, HOLDER, EXPIRE_TIME) VALUES(?,?,?);`
	res, err := ml.db.Exec(strSql, row.RES_ID, row.HOLDER, row.EXPIRE_TIME)
	if err != nil {
		// 失败重试一次
		time.Sleep(1 * time.Second)
		res, err = ml.db.Exec(strSql, row.RES_ID, row.HOLDER, row.EXPIRE_TIME)
		if err != nil {
			return 0, err
		}
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}

	return affected, nil
}

// execUpdateHolder 更新记录 —— HOLDER, EXPIRE_TIME (将 RES_ID 指定记录的 HOLDER, EXPIRE_TIME 字段更新为特定值)
// 更新成功的前提条件： 存量EXPIRE_TIME小于当前时间
func (ml *MysqlLock) execUpdateHolder(row *TableDistributedLock) (int64, error) {
	strSql := `UPDATE DISTRIBUTED_LOCK SET HOLDER = ?, EXPIRE_TIME = ? WHERE RES_ID = ? AND EXPIRE_TIME < ?;`
	res, err := ml.db.Exec(strSql, row.HOLDER, row.EXPIRE_TIME, row.RES_ID, time.Now().Unix())
	if err != nil {
		// 失败重试一次
		time.Sleep(1 * time.Second)
		res, err = ml.db.Exec(strSql, row.HOLDER, row.EXPIRE_TIME, row.RES_ID, time.Now().Unix())
		if err != nil {
			return 0, err
		}
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}

	return affected, nil
}

// execClearHolder 更新记录 —— HOLDER, EXPIRE_TIME (将 RES_ID 和 HOLDER 指定记录的 HOLDER, EXPIRE_TIME 字段重置)
func (ml *MysqlLock) execClearHolder(row *TableDistributedLock) (int64, error) {
	strSql := `UPDATE DISTRIBUTED_LOCK SET HOLDER = '', EXPIRE_TIME = 0 WHERE RES_ID = ? AND HOLDER = ?;`
	res, err := ml.db.Exec(strSql, row.RES_ID, row.HOLDER)
	if err != nil {
		// 失败重试一次
		time.Sleep(1 * time.Second)
		res, err = ml.db.Exec(strSql, row.RES_ID, row.HOLDER)
		if err != nil {
			return 0, err
		}
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}

	return affected, nil
}

// execExtendExpire 更新记录 —— EXPIRE_TIME (将 RES_ID 和 HOLDER 指定记录的 EXPIRE_TIME 字段更新)
func (ml *MysqlLock) execExtendExpire(row *TableDistributedLock) (int64, error) {
	strSql := `UPDATE DISTRIBUTED_LOCK SET EXPIRE_TIME = ? WHERE RES_ID = ? AND HOLDER = ?;`
	res, err := ml.db.Exec(strSql, row.EXPIRE_TIME, row.RES_ID, row.HOLDER)
	if err != nil {
		// 失败重试一次
		time.Sleep(1 * time.Second)
		res, err = ml.db.Exec(strSql, row.EXPIRE_TIME, row.RES_ID, row.HOLDER)
		if err != nil {
			return 0, err
		}
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}

	return affected, nil
}
