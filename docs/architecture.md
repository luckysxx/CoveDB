# 单引擎架构

本文描述一个 `Db` 的数据结构、依赖和读写路径。跨 region 的调用见[多 region 请求路径](multi-region.md)，设计取舍见[设计笔记](../notes/README.md)。

## 鸟瞰

一个数据库是一个目录，里面有三种文件：

| 文件 | 名字 | 内容 | 写入方式 |
| --- | --- | --- | --- |
| SST | `00012.sst` | 一个有序、不可变的数据文件 | flush 或合并时一次写完并同步，之后只读；被取代后整个删除 |
| WAL | `00013.wal` | 一张 memtable 收到的全部写入 | 只追加；那张表写成 SST 并记进 manifest 后删除 |
| manifest | `MANIFEST` | 各层有哪些 SST 的变更日志 | 只追加，每条追加完立刻同步 |

SST 与 memtable 共用一个编号计数器，所以 `.sst` 和 `.wal` 的编号不会重复。文件名里的编号只表示创建的先后，一个 SST 在哪一层由 manifest 决定。三种文件精确到字节的格式见[磁盘格式](on-disk-format.md)。

## 模块与依赖

引擎内部从下往上分成这几层，箭头指向被依赖的一方：

```text
 db                    对外的句柄 Db，启动并停止后台线程
  │
  ▼
 lsm_storage           状态、读写、冻结、flush、打开与恢复
 └─ compact            合并任务的执行（lsm_storage 的子模块）
  │
  ├──────────────┬──────────────┬───────────────┬──────────────┐
  ▼              ▼              ▼               ▼              ▼
 compaction     manifest       mem_table       lsm_iterator   iterators
 三种策略：      变更日志的      跳表 memtable    去墓碑、        归并、两路归并、
 只做决定        编码与重放      └─ wal          在上界停下      按层串接
  │                                                            │
  └────────────────────────────┬───────────────────────────────┘
                               ▼
                             table          SST 的读写、块缓存、Bloom filter
                               │
                               ▼
                             block          数据块的格式

 error、stats：所有模块都可以用
 resources：db、lsm_storage 打开时接收，包含块缓存、共享调度池与 write_buffer（memtable 全局额度）
```

| 模块 | 负责 | 不负责 |
| --- | --- | --- |
| [`db`](../engine/src/db.rs) | `Db` 句柄；向共享 flush/compaction 池及全局 memtable 额度登记、唤醒、停止本库任务；`close` | 数据怎样组织 |
| [`lsm_storage`](../engine/src/lsm_storage.rs) | `LsmStorage` 与 `LsmStorageState`；写入、同步、冻结、flush、点查、扫描、打开与恢复；换状态的协议 | 起线程；决定合并什么 |
| [`lsm_storage/compact`](../engine/src/lsm_storage/compact.rs) | 按任务读输入、写新 SST、换状态、删旧文件；全量合并 | 决定合并什么 |
| [`compaction`](../engine/src/compaction.rs) 与 [`compaction/`](../engine/src/compaction) | 看一份 `LsmStorageState`，给出一个任务或者 `None` | 读写文件、拿锁、改状态 |
| [`manifest`](../engine/src/manifest.rs) | 记录的编码、追加并同步、残尾截断、重放成文件列表 | 打开 SST |
| [`mem_table`](../engine/src/mem_table.rs) | 跳表；"追加 WAL 再插入"的顺序；表上的游标；首写时间与两本账生命周期平账 | 什么时候冻结 |
| [`wal`](../engine/src/wal.rs) | WAL 记录的编码、追加、group commit、恢复 | 属于哪张表、什么时候删 |
| [`table`](../engine/src/table.rs) | SST 的构建、打开、读块；块缓存；Bloom filter；校验和；格式版本 | 文件放在哪一层 |
| [`block`](../engine/src/block.rs) | 块内记录的格式、前缀压缩、块上的游标 | 块在文件里的位置 |
| [`iterators`](../engine/src/iterators.rs) | `StorageIterator` 接口；`MergeIterator`、`TwoMergeIterator`、`SstConcatIterator` | 墓碑与上界 |
| [`lsm_iterator`](../engine/src/lsm_iterator.rs) | 跳过墓碑，在扫描范围的上界停下 | 归并 |
| [`resources`](../engine/src/resources.rs) | `SharedResources`：多个库共用的资源（块缓存、flush 池、compaction 池、memtable 全局额度），打开每个库时传入；`SharedOptions` 是资源的总量 | 每个库自己的选项（在 `LsmStorageOptions`） |
| [`write_buffer`](../engine/src/write_buffer.rs) | `WriteBufferManager`：跨 region 的 memtable 两本账计数、双水位判定、防惊群挑选协调（超龄冷表兜底 + 按大小从大到小） | 具体的冻结与刷盘实现 |
| [`error`](../engine/src/error.rs) | `Error` 枚举：`Io`、`Corruption`、`IncompatibleOptions`、`InvalidArgument` | |
| [`stats`](../engine/src/stats.rs) | 原子计数器与快照，算三种放大 | |

依赖上的几条规则：

- **策略不碰磁盘**。`compaction` 的子模块只读 `LsmStorageState`，输出一个任务结构体。执行任务的代码在 `lsm_storage/compact.rs`。因此策略可以用手工搭的状态来测试，加一种策略也不用改执行的代码（[笔记 L09](../notes/09-compaction-execution.md)）。
- **块内格式只在 `block/` 里**。块之外只通过 `BlockBuilder::add`、`Block::encode`、`Block::decode` 和 `BlockIterator` 访问记录。
- **`compact` 是 `lsm_storage` 的子模块**，可以直接使用 `LsmStorage` 的私有字段和私有方法（例如 `write_ssts`、`commit_state`），不必为了拆文件把它们改成公开的。
- 例外：`wal` 用了 `block` 的长度上限 `MAX_KEY_LEN`、`MAX_VALUE_LEN`，以及 `manifest` 的 `sync_parent_dir`。

## 核心数据结构

### `LsmStorage`：引擎

```rust
pub struct LsmStorage {
    state: RwLock<Arc<LsmStorageState>>, // 指向当前状态
    state_lock: Mutex<Manifest>,         // 改变结构的操作在这里排队；manifest 在锁里
    flush_lock: Mutex<()>,               // 同一时刻只做一次 flush
    compaction_lock: Mutex<()>,          // 同一时刻只做一次合并
    path: PathBuf,
    next_sst_id: AtomicUsize,            // SST 与 memtable 共用的编号
    resources: Arc<SharedResources>,     // 与别的库共用：块缓存、flush 池、compaction 池、memtable 全局额度
    stats: Arc<Stats>,
    options: LsmStorageOptions,
}
```

`LsmStorage` 自己不起线程，所有方法都在调用方的线程里执行。`Db` 用 `Arc` 包住它，分给后台线程。

`resources` 由打开库的一方建好传进来：`lsm-store` 给全部 region 一份（元数据库另有一份、不带缓存），单独使用一个库时建一份只给它用的。块缓存的键是 `(文件的唯一 ID, 块的起点)`，不同库的文件不会撞；库关掉、文件被删之后，它们的块不主动清出，留给淘汰。

### `LsmStorageState`：某一时刻由哪些表组成

```rust
pub struct LsmStorageState {
    pub memtable: Arc<MemTable>,              // 可写的表，恰好一张
    pub imm_memtables: Vec<Arc<MemTable>>,    // 冻结的表，新的在前
    pub l0_sstables: Vec<Arc<SsTable>>,       // L0，新的在前，范围可以重叠
    pub levels: Vec<Vec<Arc<SsTable>>>,       // L1 往下各层；或者全部的 tier
}
```

**一份状态建好之后不再修改。** 要改变结构，就在拿到 `state_lock` 之后复制当前状态，改副本，再用写锁把指针换成副本（见[换状态的协议](recovery.md#换状态的协议)）。读者取快照时只在复制 `Arc` 的一瞬间持有读锁，之后在自己的那份上慢慢读，不会看到它变化。复制只复制 `Arc` 指针，不复制表和文件。

各个列表的排列方式是读写两边共同遵守的约定，归并时靠它判断新旧：

| 列表 | 排列 | 谁会改它 |
| --- | --- | --- |
| `imm_memtables` | 新的在前；冻结插到开头，flush 从末尾取 | 冻结、flush |
| `l0_sstables` | 新的在前；flush 插到开头 | flush 加，合并按编号移除 |
| `levels`（分层） | 长度固定为 `max_levels`，`levels[0]` 是 L1；层内按 key 排好、互不重叠 | 只有合并 |
| `levels`（tiered） | `levels[0]` 最新；每个 tier 内按 key 排好、互不重叠；没有空的 tier | flush 插到开头，合并替换连续的几个 |

用 tiered 策略时 `l0_sstables` 始终是空的。状态是"分层"还是"tier"，由打开时选的策略决定，写进 manifest 的第一条记录，之后打开时会核对（`Shape`）。

### `Db`：对外的句柄

`Db` 持有 `Arc<LsmStorage>`，以及当前 region 在共享 flush 池、共享 compaction 池（开启自动合并时）和全局 memtable 额度管理器里的登记。它的读写方法直接转给 `LsmStorage`；写入冻结一张表时提交 flush 登记并检查全局 memtable 水位，后台 flush 提交新 SST 时提交 compaction 登记。

线程的生命周期和锁顺序见[线程与并发](concurrency.md)。

## 各操作的调用链

下面的缩进表示调用关系，方括号里是这一步持有的锁。

### 写入

```text
Db::put / delete / write_batch(_opt)
└─ LsmStorage::put_opt / delete_opt / write_batch_opt     空 key、Put 的空 value：panic
   └─ LsmStorage::write
      ├─ 检查长度：超过 65535 字节 → Error::InvalidArgument，什么都不写
      ├─ [state 读] 取出可写的表
      │  └─ MemTable::put_batch
      │     └─ [MemTable::write_lock]
      │        ├─ Wal::append            整批编码成一条记录，一次 write_all，返回记录末尾的位置 wal_end
      │        └─ SkipMap::insert × n
      ├─ 计数：用户字节、WAL 字节
      ├─ sync 为真时：sync_after_write（见下）
      └─ try_freeze                    大小没到上限时直接返回
         └─ [state_lock] 再看一次当前的表 → force_freeze_memtable
            ├─ 分配编号，新建 memtable 和它的 WAL（create_new，并同步目录）
            └─ [state 写] 旧表 mark_frozen（划出全局可写账），插到 imm_memtables 开头，换上新表
Db：本库冻结则提交 flush 登记；随后检查全局 memtable 水位，超限时挑超龄冷表与最大表冻结并通知刷盘
```

开启 WAL 时，成功追加的记录可在进程崩溃后重放；未同步的记录在断电时可能丢失。关闭 WAL 时，尚未 flush 的表只在内存里。写入一旦插进跳表，别的线程就能读到。一个批次是 WAL 里的一条记录，崩溃后整批都在或者都不在；但并发的读者可能读到半批（[笔记 L15](../notes/15-write-batch-and-checksums.md)）。

### 同步

```text
LsmStorage::sync_after_write(memtable, wal_end)         同步写入
├─ 比这张表旧的每张冻结的表：MemTable::sync_wal → Wal::sync
└─ 这张表：MemTable::sync_wal_to(wal_end) → Wal::sync_to(wal_end)

LsmStorage::sync                                         Db::sync
└─ 可写的表与每张冻结的表：Wal::sync

Wal::sync_to(end)                                        group commit
├─ [sync_state] 已同步到 end 之后 → 返回，不做 fsync
├─ [sync_state] 有人正在 fsync → 在 sync_done 上睡下，醒来再看
├─ [sync_state] 标记"正在同步"，记下目前追加到的位置 target
├─ fsync（不拿锁）
└─ [sync_state] 已同步的位置改为 target，清掉标记，叫醒全部等待者
```

一次 fsync 会把开始之前所有已经追加的记录一起带下去，所以并发的同步写入可以共用一次 fsync（[笔记 L15](../notes/15-write-batch-and-checksums.md)）。比这张表旧的冻结表也要同步：否则断电后可能出现"新的写入在，旧的却丢了"。

### flush

```text
flush worker：flush_callback          冻结列表不空就一直做
└─ force_flush_next_imm_memtable
   └─ [flush_lock]
      ├─ 取快照，最旧的冻结表在列表末尾
      ├─ write_ssts(表上的游标, 不限大小, 保留墓碑)    一张表写成一个 SST；空表不写
      │  └─ SsTableBuilder::build → FileObject::create（写入并 fsync）
      ├─ 有文件时 sync_dir
      ├─ [state_lock]
      │  ├─ 复制状态，从末尾拿掉这张表（断言就是刚才写的那张）
      │  ├─ 新 SST 插到 L0 开头（tiered：作为新 tier 插到 levels 开头）
      │  └─ commit_state：VersionEdit { added, placement, flushed_memtable_id: 表的编号 }
      ├─ 锁外显式释放旧 memtable 引用（无扫描游标持有时即触发 Drop 扣回全局总账）
      └─ 删掉这张表的 WAL
```

flush 必须保留墓碑：更旧的 SST 里可能还有这个 key 的值，要靠墓碑盖住。`flushed_memtable_id` 是高水位：flush 总是从最旧的表开始做，所以编号不超过它的表都已经写成 SST（[笔记 L14](../notes/14-wal.md)）。

### 合并

```text
compaction 线程：compact_once
└─ [compaction_lock]
   ├─ 取快照，按策略生成任务：simple_leveled / tiered / leveled::generate_task
   │  没有任务 → 返回 false
   └─ run_*_task
      ├─ leveled 的 trivial move：只做 apply_leveled_result，不读写文件
      ├─ 写新文件：merge_upper_into_lower（简单分层、leveled）或 compact_tiered_task
      │  └─ write_ssts(归并游标, target_sst_size, 下层是不是最底层)
      ├─ 有新文件时 sync_dir
      ├─ apply_*_result：[state_lock] 复制状态，按任务改，commit_state
      └─ remove_sst_files：删掉输入的旧文件
```

任务里的文件列表来自生成任务的那一刻。执行期间 flush 可能往 L0（或者 tier 列表的开头）加了新文件，所以换状态时：

- **L0 按编号移除输入**，合并期间新 flush 出的文件原样留下；
- **L1 往下的层与 tier 只有合并会改**，而同一时刻只有一个合并，所以这些层此时应当和任务里记的完全相同。`apply_*_result` 用断言检查这一点；对不上就 panic，因为继续执行会覆盖别人的改动。

只有输出是最底层（tiered 是包含最旧的 tier）时，才能丢掉墓碑。各策略怎样挑文件，见[笔记 L10～L12](../notes/10-simple-leveled-compaction.md)；`force_full_compaction` 也走同样的四步，只是把全部文件合并成最底层。

### 点查

```text
Db::get → LsmStorage::get
├─ 取快照
├─ 可写的表 → 冻结的表（新的在前）：MemTable::get
├─ L0（新的在前）：get_from_sst
└─ L1、L2…… 或各个 tier：find_sst_index 找到唯一可能的文件 → get_from_sst

get_from_sst
├─ key 不在首末 key 之间 → 跳过
├─ Bloom filter 说没有 → 跳过，计数
└─ SsTableIterator::new_and_seek_to_key
   └─ SsTable::read_block：先查块缓存 (文件的唯一 ID, 块的起点)，没有再读文件、核对 crc32、解码
```

遇到这个 key 的第一条记录就停下：空的 value 是墓碑，返回 `None`。

### 扫描

```text
Db::scan → LsmStorage::scan
├─ 取快照
└─ 按从新到旧拼游标：
   LsmIterator                                 跳过墓碑，在上界停下
   └─ TwoMergeIterator
      ├─ TwoMergeIterator
      │  ├─ MergeIterator<MemTableIterator>    可写的表 + 冻结的表
      │  └─ MergeIterator<SsTableIterator>     与范围相交的 L0 文件
      └─ MergeIterator<SstConcatIterator>      每层（或每个 tier）一个串接游标
```

同一个 key 出现在几个来源里时，归并游标给出排在前面（更新）的那一个。返回的游标拿着快照里各张表和各个 SST 的 `Arc`，用多久它们就活多久。扫描只固定了"有哪些表"，没有固定数据：快照里的可写表在被冻结之前还会接收写入，游标之后的新 key 会被扫到（[笔记 L06](../notes/06-read-path.md)）。

## 不变量

下面每一条都由代码或断言保证，改代码时不能破坏：

1. **状态不可变**：一份 `LsmStorageState` 发布之后不再修改，只能整份替换。
2. **新旧顺序**：同一个 key 的各个版本里，可写的表最新，然后依次是冻结的表（列表靠前的更新）、L0（靠前的更新）、L1、L2……（tiered 是靠前的 tier 更新）。点查、扫描、合并都靠这个顺序决定谁胜出。
3. **层内有序**：L1 往下每层、每个 tier 都是一个 sorted run，按 key 排好、相邻文件的范围不重叠。leveled 换状态后用 `is_sorted_run` 断言检查。
4. **一批写入只进一张表**：写入期间持有 `state` 的读锁，冻结要拿写锁，所以一批不会分到两张表里。
5. **WAL 与表一一对应**：WAL 里记录的顺序就是插入跳表的顺序。
6. **先记后删**：一个文件要等 manifest 里已经没有记录引用它，才能删除；一个 WAL 要等高水位越过它的编号，才能删除。
7. **编号不重复**：`next_sst_id` 只增不减；manifest 里出现的编号都小于它记下的下一个编号，打开时检查这一点。
8. **墓碑只在最底层丢掉**：`drop_tombstones` 只在输出是最底层（或包含最旧的 tier）时为真。
9. **改 L1 往下的层只有合并**：flush 只往 L0（或 tier 列表的开头）加文件。

## 架构上的限制

这里只列和结构有关的几条，完整的列表见 README 的[已知问题](../README.md#已知问题与限制)。

- **没有目录锁**：两个进程同时打开同一个目录，不会被发现。
- **manifest 的 fsync 在 `state_lock` 里**：冻结要排在它后面，所以写入的最大延迟会有几毫秒。
- **合并单线程，不会被叫醒**：每 50 毫秒轮询一次，没有写入停顿，L0 和冻结的表都可能无限积压。
- **开了 WAL 后，所有写入在 `MemTable::write_lock` 里排成一列。**
- **没有序号**：写入不带时间戳，所以读者可能读到半批，覆盖写时可能短暂地读到更旧的值。计划用 MVCC 解决（[笔记 L16 起](../notes/16-timestamped-keys.md)）。

## 改代码时从哪里下手

| 要做的事 | 要改的地方 |
| --- | --- |
| 加一种合并策略 | 在 `compaction/` 下新建一个模块，提供参数、任务和 `generate_task`；在 `CompactionOptions` 里加一项；在 `compact.rs` 里加 `run_*_task` 与 `apply_*_result`；如果状态的形状不同，还要改 `Shape` 与 `apply_edit` |
| 改块内的格式 | 只改 `block/` 的三个文件 |
| 改 SST 的格式 | `table.rs`、`table/builder.rs`：把 `SST_FORMAT_VERSION` 加一，同步更新打开时的版本检查和[磁盘格式规范](on-disk-format.md) |
| 改 WAL 或 manifest 的记录格式 | `wal.rs` 或 `manifest.rs` 的编码与解码。按[版本与兼容](on-disk-format.md#版本与兼容)同步更新读写约定 |
| 加一个改变结构的操作 | 按[换状态的协议](recovery.md#换状态的协议)的顺序：在 `state_lock` 里复制、修改，通过 `commit_state` 发布，删文件放在最后 |
| 加一个统计项 | `stats.rs` 加计数器和快照字段，在发生的地方调用 `add_*`；基准驱动在 `bench/src/main.rs` 里报告 |
| 加一个对外的方法 | `LsmStorage` 上实现，`Db` 上转发；要唤醒后台线程的话在 `Db` 里发信号 |

## 测试在哪里

- **单元测试**：写在被测代码所在文件末尾的 `tests` 子模块里，每个测试上方用一行注释说明它检查的性质。策略的测试只用手工搭的状态，不碰磁盘。
- **并发与 group commit**：`wal.rs` 与 `lsm_storage.rs` 的测试里有只在测试中启用的钩子（`make_syncs_slow`、`hold_fsyncs` 等），用来把一次 fsync 停在半路，确定地制造出交错。
- **真实进程崩溃**：[`engine/tests/crash.rs`](../engine/tests/crash.rs) 用 SIGKILL 杀掉一直在写的子进程，检查重新打开后读到的恰好是前若干次写入的结果。
- **基准**：[`bench`](../bench) 跑固定的负载，结果记录在 [`bench/results`](../bench/results/README.md)。

运行方式见 README 的[快速开始](../README.md#快速开始)。
