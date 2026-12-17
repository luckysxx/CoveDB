# region 分裂

状态：未教学

## 主要内容大纲

- 为什么分裂：一个 region 太大、太热。
- 只改元数据、不搬数据：子 region 共享父 region 的 SST，读时按子 region 的范围过滤，之后的 compaction 丢掉范围外的 key。本项目的数据在对象存储上（没有硬链接），做法是子 region 的 manifest 引用父 region 的文件，文件何时能删由 GC 按引用判断；因此分裂排在对象存储与 GC 之后，只做手动触发。
- 三种分裂方式的取舍：重写数据（与 region 大小成正比，分裂越晚越慢）；硬链接（只与文件数有关，要求文件不可变、在同一文件系统，代价是 trim 之前空间不减、大小估算偏大）；所有 region 共用一个 LSM（TiKV v1、Pebble，分裂不动数据，但删除、迁移 region 要在大 LSM 里删一段范围，各 region 互相干扰）。另有在引擎元数据里记"引用某文件的某段范围"的做法（Pebble 的 virtual sstable）。
- trim 的代价小：L1 往下每层文件范围不重叠，每层只有切分点所在的一个文件横跨两边，加上范围宽的 L0 文件；其余文件只需从 manifest 去掉、删一个链接，两边都删掉后文件系统才释放空间。
- 分裂前用 R02 的"停 region"等父 region 的后台任务做完；块缓存键跟着文件走（R02），子 region 能命中父 region 留下的热块。
- 分裂时 memtable 与 WAL 的处理。
- 版本号：分裂后旧路由失效。
- 分裂做到一半崩溃：新旧 region 表与两个子 manifest 的先后。
- 不做的：region 合并（要求相邻、两边状态对齐，很少是必需的）、自动分裂与负载均衡。

## 资料

- GreptimeDB：`docs/rfcs/2025-06-20-repartition.md`（重写 manifest、文件被多个 region 引用、全局 GC）。
- TiKV raftstore（v1）：分裂只改边界与 `RegionEpoch.version`，数据留在共用的 RocksDB 里；新旧 region 的状态在同一个 write batch 里写下（`components/raftstore/src/store/fsm/apply.rs` 的 `exec_batch_split`）。
- TiKV raftstore-v2（每个 region 一个 tablet，与本项目结构相同）：`components/raftstore-v2/src/operation/command/admin/split.rs` 用 RocksDB checkpoint 给子 region 硬链接 SST，`log_size_for_flush` 为 0 时先 flush memtable；`components/raftstore-v2/src/worker/tablet.rs` 的 `trim` 先用 `DeleteFiles` 去掉完全在范围外的文件，再在低优先级线程池里 `compact_range` 重写横跨边界的文件，可以重复执行。
