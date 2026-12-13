# 线程与并发

一次写入可能唤醒后台 flush。沿着 `Db` 的线程所有权、关闭顺序和引擎的锁，可以判断写入什么时候需要等待。[Db](../engine/src/db.rs) 持有当前 region 的 flush 登记，[调度器](../engine/src/scheduler.rs) 管理共用的 worker。

## 线程

| 线程 | 名字 | 什么时候有 | 做什么 |
| --- | --- | --- | --- |
| 调用方的线程 | | 任意多个 | `put`、`delete`、`write_batch`、`sync`、`get`、`scan`；写满时就在这个线程里冻结；`force_full_compaction` 和 `close` 也在这里执行 |
| flush worker | `lsm-background-{index}` | 首次取得共享池时启动 | 处理恢复、冻结或到期重试的通知 |
| compaction 线程 | `lsm-compaction` | 策略不是 `NoCompaction` 时 | 每 50 毫秒醒来一次，反复调用 `compact_once` 直到它返回 `false`；每做完一个任务检查一次有没有 `Stop` |

worker 在共享队列中等就绪的通知或最近的重试期限。每个开启自动合并的库仍拥有独立的 compaction 线程。

关闭的顺序（`Db::close`）：

1. 停 compaction 线程，等它做完手上的任务；
2. 停止本 region 的 flush 登记，等已开工的回调结束；
3. 在调用方的线程里冻结可写的表，把冻结的表全部 flush。

先停 compaction 线程，是因为第 3 步会产生新的 L0 文件，不应再为它们开始新的合并。`Drop` 只做第 1、2 步，不 flush：flush 可能失败，而 `drop` 没法把错误交给调用方。

## 同步

### 锁的清单

| 锁 | 保护什么 | 谁拿 | 持有期间做的 I/O |
| --- | --- | --- | --- |
| `LsmStorage::state`（`RwLock`）读锁 | "当前状态是哪一份" | 取快照（一瞬间）；一次写入从取出可写的表，到追加 WAL、插入跳表完成 | 追加 WAL 的 `write`，不 fsync |
| `LsmStorage::state` 写锁 | 同上 | 换状态的最后一步 | 无 |
| `LsmStorage::state_lock`（`Mutex<Manifest>`） | 改变结构的操作排成一列；manifest 只能在锁里追加 | 冻结；flush、合并、全量合并的换状态 | 冻结时新建 WAL 并同步目录；换状态时追加 manifest 并 fsync |
| `LsmStorage::flush_lock` | 同一时刻只有一次 flush | `force_flush_next_imm_memtable` 的全过程 | 写 SST、fsync、同步目录、删 WAL |
| `LsmStorage::compaction_lock` | 同一时刻只有一次合并 | `compact_once`、`force_full_compaction` 的全过程 | 读输入、写 SST、fsync、同步目录、删旧 SST |
| `MemTable::write_lock` | 开了 WAL 时，WAL 里的顺序与插入跳表的顺序一致；没开 WAL 时，多条的批次整批先后生效 | `MemTable::put_batch` | 追加 WAL 的 `write` |
| `Wal::sync_state`（`Mutex<SyncState>`）与 `sync_done`（`Condvar`） | 已经同步到哪里、有没有人正在同步 | `Wal::sync_to` | 无：fsync 在锁外做 |
| `Db` 的 compaction `Mutex<Option<JoinHandle>>` | 取走 compaction 线程把手 | 停线程时 | 无 |

块缓存（`moka::sync::Cache`）与跳表（`crossbeam_skiplist::SkipMap`）自己保证并发安全，不需要外面加锁。计数器是原子变量。

### 加锁的顺序

```text
flush_lock ─┐
            ├──► state_lock ──► state（读或写）
compaction_lock ┘

state（读）──► MemTable::write_lock

Wal::sync_state：拿着它时不再拿任何锁
```

需要遵守的规则：

- **拿着 `state` 的读锁时，不能去拿 `state_lock`，也不能再拿一次 `state` 的读锁。** 冻结是先拿 `state_lock` 再拿 `state` 的写锁。std 的读写锁在有写者排队时可能不再放读者进来（macOS 与 Linux 上的实现都是这样），所以同一个线程第二次拿读锁也可能死锁。因此 `write` 先放开读锁，再去做同步（`sync_after_write` 里要取快照）和冻结（`try_freeze`）。
- **`flush_lock` 与 `compaction_lock` 互不嵌套。** flush 与合并可以同时进行，只在最后换状态时通过 `state_lock` 排队。
- **fsync 不在 `state` 的写锁里做。** manifest 的 fsync 在 `state_lock` 里，等它的只有冻结和别的换状态，读者取快照不受影响。
