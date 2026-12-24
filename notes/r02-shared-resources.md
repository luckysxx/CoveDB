# 多个 region 共享资源

状态：已有正文（块缓存、flush 池、compaction 池与 memtable 全局额度均已实现并接入）

## 位置

R01 让一个管理者（`Store`）管多个 region，每个 region 是一个完整的 `Db`。本篇把 `Db` 各自独占的资源收成整个引擎一份，由各 region 共用；R03 分裂会用到本篇准备的"停下一个 region 的后台工作"。本篇只用普通的同步线程，换成 worker 模式或异步 Rust 是 [R04](r04-concurrency-model.md)（不在主线）。

## 背景：资源跟着 region 数涨

`Db` 是按"进程里唯一的数据库"设计的：打开时自己起后台线程、自己留一块缓存、自己定内存预算。一个 `Db` 时这样没有问题；一个管理者手里有 N 个时：

| 资源 | 每个 `Db` 一份 | N 个 region |
|---|---|---|
| flush 线程 | 1 个，每 50 毫秒醒一次 | N 个 |
| compaction 线程 | 1 个，每 50 毫秒醒一次 | N 个 |
| 块缓存 | `block_cache_size` 字节 | N 倍 |
| memtable | 到 `memtable_size_limit` 就冻结 | N 倍，没有总上限 |

region 数会一直变大：分裂让 region 变多；到了分布式阶段，region 是复制与迁移的单位，要保持小，一台机器上常有成百上千个。于是出现两个问题：

- **总量跟着 region 数涨，不跟着机器涨。** 核数与内存不变，region 从 4 个到 400 个，占用涨 100 倍。
- **切开的资源互相借不了。** 热 region 的缓存不够用，冷 region 的闲着；一个 region 积压了合并任务，别的 region 的空闲线程帮不上。

目标是倒过来：**资源按机器定额度，由引擎统一持有，region 按需取用。**

## 三种共享

四样资源虽然都叫"共享"，共享的东西不一样：

- **flush 线程、compaction 线程：共享干活的人。** 一组线程替所有 region 干活，数据仍是各 region 自己的。
- **块缓存：共享容器。** 所有 region 的块放进一个缓存，一个总容量，一起淘汰；热 region 自然多占。
- **memtable：只共享额度。** 表本身必须留在各 region 里：region 要能单独分裂、单独搬走，数据混进一张表，flush 出的 SST 也会混在一起，再也切不开。共享的只是"一共能用多少字节"。

## 线程池

### 原来的线程靠什么工作

每个 `Db` 的 flush 线程一出生就拿到这个 region 的引擎（`Arc<LsmStorage>`）和一条只有这个 `Db` 会往里发的通道。三件事因此不用操心：flush 谁（手里只有一个引擎）；谁通知它（`put` 发现冻结了一张表，往自己的通道发 `Wake`；没人通知时 `recv_timeout` 每 50 毫秒醒一次）；什么时候结束（`Db` 关闭时发 `Stop` 再 `join`，同生同死）。

线程改成共享的以后，这三件事都要重新设计；"定时醒来"也不再自动存在：共享线程醒来时不知道该看哪个 region，想定时检查只能另起一个线程，把各 region 定期推进队列。

### 结构：线程自己取活

固定 N 个线程，一个共享的任务队列。派活有两种做法：一个调度者看谁空了就塞给谁（线程做完要先通知调度者），或者线程做完自己去队头取下一件、队列空了就睡。后者少一个角色、少一来一回，线程池基本都用它。

"睡下、有任务时被叫醒"就是 `Mutex<VecDeque<任务>>` 加 `Condvar`。标准库的 `mpsc` 只允许一个接收者，不能让几个线程从同一条通道取。

### 消息的含义："去看一眼"

队列里的消息不是"flush 某个 region 的第 5 张表"，而是"**去看一眼这个 region，有冻结的表就写掉**"。线程按 region 那一刻的状态做，消息不保证有活。这样一来：

- 晚到无害：排队时那个 region 已经被别的途径 flush 干净，线程看一眼就返回。
- 重复无害：两条消息只会多跑一趟，不会出错。
- 对象变了也无害：排队时 region 分裂了，父 region 已经 flush 干净、版本号挡住了新写入，线程看到空列表就返回。

消息里放引擎的指针还是 region ID：放指针简单，代价是旧 region 在队列排到它之前不会释放；放 ID 要求线程池维护一张"ID → region"的表，并跟着分裂更新。

### 去重

重复消息虽然无害，却占线程：池子只有 2 个线程，同一个 region 排了两条，两个线程会同时 flush 它（引擎里的 `flush_lock` 让它们轮流拿锁），其他 region 干等。

去重就是把"已经在队列里"记在某处，入队前查一下。可以记在队列里（队列配一个集合，按 key 查，Redis 里常见 List 配 Set、`SADD` 返回 1 才入队，叫合并重复请求），也可以记在 region 身上的一个 `queued` 标记里。后者不要求消息能算哈希，还能和下面的停止状态放在同一把锁里。

`queued` 要在**出队、开始干活时**清掉，而不是干完再清：标记的含义是"队列里有它的消息"，出队后这件事就不成立了。干完再清的话，线程看到冻结列表空了、正要收工的那一刻又冻结了一张表，这次入队会因为"已在队列"被跳过，可再也没有人会处理它；开始时清，最坏只是多跑一趟。

### 停下一个 region：在途计数与停止标志

分裂、删除 region、关闭管理者都需要"这个 region 不再接新活，正在做的做完"：比如分裂正在登记父 region 的文件时，后台还在给它写 SST 或换掉旧文件，子 region 拿到的文件集合就不对。

排队中的消息无害（见上），危险的是正在执行的任务。用一个在途计数：开始时加一，结束时减一，减到零时唤醒等待者；要停的一方 `while running > 0 { wait }`。等待的是发起分裂或关闭的那个线程，这种操作很少，阻塞着等就行，不需要异步。

只有计数不够：停的一方看到计数为 0、开始干自己的事，就在这时一个线程刚好取到一条排队的消息、计数加一、开始写文件。"看计数"与"决定开始"各做各的，中间有空当。补法是**停止标志与计数放在同一把锁里**：

```rust
struct RegionTasks {
    stopped: bool,  // 置上之后不再接新任务；单向，不恢复
    queued: bool,   // 队列里有它的消息
    running: usize, // 正在执行的任务数
}
// 每个 region 一份 Mutex<RegionTasks> 加 Condvar
```

- 入队：已 `stopped` 或已 `queued` 就不入；否则置 `queued`，放锁后推进队列。
- 出队开始：清 `queued`；已 `stopped` 就丢掉；否则 `running += 1`。
- 结束：`running -= 1`，归零时 `notify_all`。
- 停：置 `stopped`，等 `running` 归零。返回之后不会再有任务碰这个 region。

标志叫"停止"而不叫"分裂"：删除、关闭用的是同一个动作。它是单向的，停掉的 region 不再恢复，少一种状态。

回调在锁外执行。如果它在 `try_start` 和 `finish` 之间 panic 并展开调用栈，worker 会跳过普通的后续语句，留下一个再也无法归零的在途计数。`worker_loop` 用 `catch_unwind` 执行回调，收到正常返回值或捕获到 panic 后都调用 `finish`。这里的 `AssertUnwindSafe` 由调用方承担判断责任：调度器可以继续记账，回调已经改动的数据仍需由回调所属模块保证一致性。进程直接 abort 时不会执行这条收尾路径。

## compaction

### 谁来叫醒

原来的 compaction 线程从来没有人发 `Wake`，完全靠每 50 毫秒醒来看一次：最该叫醒它的时刻是 flush 刚写出新文件，而那段代码在 flush 线程里，拿不到 compaction 的发送端。一个 `Db` 时这样足够（最多晚 50 毫秒，一次合并动辄几百毫秒），几百个 region 各自定时轮询就不合适了。

共享以后由**最先知道的人**通知：flush 写出新文件后，往 compaction 队列放一条"去看看这个 region 要不要合并"（同样去重；flush 中途失败但已经写出文件也要放）。此外还有三个入口：打开时（恢复出的形状可能本来就该合并）、合并失败后的重试、分裂之后（子 region 要靠合并清掉范围外的数据）。

### 一个任务一个时间片

一次合并常常引出下一次，原来的内层循环一直做到没有任务。共享线程池里这会让一个 region 的长链占住线程，别的 region 的紧急 L0→L1 干等。这和 CPU 调度是同一类问题：region 是进程，一次 `compact_once` 是一个时间片，**做完一个、还有活就放回队尾**（轮转）。区别是合并不能中途打断，时间片就是一个任务。放回去只是一次加锁入队，和几百毫秒的合并相比可以忽略。RocksDB 也是每个后台任务只做一次合并，做完再重新挑。

轮转只保证公平、不保证急事先办：前面排着几十个 region 时，紧急的 L0→L1 仍要等它们各做一个。按 L0 文件数等指标排优先级（对应 OS 的优先级调度、多级反馈队列）是性能优化，先留 TODO。

### 并发上限

flush 与 compaction 分两个池：一串长合并不能堵住 flush，否则冻结的 memtable 在内存里越积越多（RocksDB 的高、低优先级线程池）。compaction 池在整个引擎只有一个，**池里几个线程，全引擎最多就同时做几个合并**，上限天然按引擎算。GreptimeDB #9932 的问题正是上限按 worker 计算，实际总并发成了"worker 数 × 上限"。

## 块缓存

### 缓存键会撞

缓存键是 `(sst_id, block_idx)`（`engine/src/table.rs` 的 `BlockCache`），而 `sst_id` 是每个 region 各自从头数的。直接共享，两个 region 的 7 号文件第 0 块互相覆盖，读出别的 region 的数据，这是正确性错误。

### 键里放什么

最直接的是加上 region：`(region_id, sst_id, block_idx)`。它不会撞，但分裂后有问题：子 region 用硬链接共享父 region 的文件（R03），同一个物理文件在父、子 region 下各有一个键。

- 两个子 region 读的是同一文件的不同块（各读自己那一侧的 key），真正重复的只有跨切分点的块和索引等公共部分；父 region 退役后它的条目变冷，被 LRU 淘汰。
- 真正的代价是**分裂后缓存全部失效**：热块挂在父 region 的键下，子 region 一个都命中不了，只能回磁盘读；而要分裂的往往正是最热的 region。

所以键要**跟着文件走**：不管哪个 region 打开、文件叫什么名字，键都不变。候选：

| 候选 | 问题 |
|---|---|
| 文件系统的 inode 号 | 硬链接共享 inode，这点符合；但文件删除后号码会被回收，新文件拿到旧号码，就会读到旧文件的缓存块 |
| 文件内容的哈希 | 唯一，但要读完整个文件才算得出 |
| 全引擎统一分配的文件号 | 可行，但要一个跨 region 的持久化计数器，分裂时子 region 还得沿用父 region 的号 |
| 写文件时生成唯一 ID，存进文件 | 硬链接只是多一个名字，内容不变，谁打开都读到同一个 ID；永不复用，删掉的文件留下的条目只会变冷 |

最后一种就是 RocksDB 的做法（块缓存键由创建文件时的会话 ID 与文件号推出，记在 SST 的属性里，文件被硬链接、备份后再打开，键不变）。

### 键的后半部分：块号还是偏移

只看数据块，块号与块在文件里的偏移都能唯一确定一个块。区别在缓存以后放不放别的块。现在每个打开的 SST 把索引与 Bloom filter 整个常驻内存、不计入缓存容量；region 多了，文件数是 region 数乘每个 region 的文件数，这部分内存跟着涨、没有上限，和本篇要解决的是同一类问题。工业里的解法是把索引块与 filter 块也放进块缓存，统一受容量约束（RocksDB 的 `cache_index_and_filter_blocks`，TiKV 默认打开；文件大时再把索引与 filter 切成分区，各自进缓存）。

用块号做键，索引、filter、各个分区都没有"第几个数据块"，键里就得加一个块的种类，每多一种块改一次。用偏移做键，文件里每个块的起点都不同，`(文件 ID, 偏移)` 天然唯一，缓存不用知道块的种类；读的一方是从索引或目录里查到这个偏移的，本来就知道读的是什么。RocksDB 的缓存键也是由文件的基础值加块的偏移推出（`OffsetableCacheKey`）。

### ID 存在文件的哪里：可扩展的布局

ID 只是 SST 里第一项"关于文件本身的信息"，之后每个阶段都会再加：分裂要的分段大小与条数（估算一个范围多大、挑切分点，TiKV 的 `RangePropertiesCollector`）、范围删除（分裂后 trim 切分点另一侧的数据）、MVCC 的最小与最大时间戳与删除数（读快照时整个跳过文件，GC 与合并挑文件，TiKV 的 `MvccPropertiesCollector`）、导入外来 SST 时补的统一序号（Raft 快照，RocksDB 的 `rocksdb.external_sst_file.global_seqno`）、条目数与字节数等统计。所以要定的不是 ID 放哪，而是 SST 以后怎样加东西。

| 放法 | 加一项新东西时 |
|---|---|
| 末尾的固定区加字段 | 末尾的布局与长度改一次，格式版本加一，打开文件的代码按版本再分一支；整段的数据（范围删除块）放不进去 |
| 单独一段属性块（"名字 → 值"，带校验和），末尾记它的起点 | 加属性只是多一个名字，版本不变；但加一种新的数据块，末尾仍要多一个起点 |
| 末尾只指向目录块（"名字 → 位置"），filter、属性块与以后的各种块都在目录里按名字找 | 新的属性进属性块，新的数据块在目录里登记一行，末尾不再变 |

第三种是 RocksDB block-based table 的结构：末尾指向 metaindex 块，filter、`rocksdb.properties`、`rocksdb.range_del` 都是在它下面登记的元数据块；format_version 6 又给末尾本身加了校验和。末尾只剩"目录在哪"之后，它指错了后面全错，所以末尾要有自己的校验和。

按名字查找还带来一条兼容规则的可能：读的一方遇到不认得的名字怎么办。缺了也不影响读出正确数据的（统计类属性）可以跳过，旧程序照样能打开新文件；缺了会读错的（范围删除块，缺了会看到已删的数据）必须拒绝打开。TiKV 往 RocksDB 的属性块里加 `tikv.*` 属性、RocksDB 自己不认得也照常工作，靠的就是前一种。名字带上前缀（`lsm.`、`tikv.`）给不同的组件分开命名空间。

### ID 怎样生成

ID 要在没有事先商量的生成者之间唯一：同一进程的各个 region、不同机器（Raft 快照把发送方写的 SST 直接导入接收方）、不同集群（从备份恢复）；还要重启后不变，留给以后的持久化二级缓存。

| 做法 | 唯一靠什么 | 问题 |
|---|---|---|
| 进程内的伪随机数发生器（种子取启动时间等） | 各进程的状态不同 | 状态在进程内存里：种子相同、`fork`、从同一个虚拟机快照启动，都会生成整串相同的 ID |
| 雪花 ID（时间戳、机器号、序号） | 机器号由协调者分配，时钟不回退 | 要先有全局唯一的节点身份；跨集群恢复时机器号会重复；要处理时钟回拨 |
| RocksDB 的会话 ID 加文件号 | 会话内文件号不同 | 本项目的文件号每个 region 各自从头数，会话 ID 必须每个 `Db` 每次打开各生成一个，唯一性落回会话 ID 的位数 |
| 每次向操作系统要 128 位随机数 | 内核的密码学安全随机源 | 唯一性是概率上的：n 个文件里有一对相撞的概率约 n² / 2¹²⁹，10¹² 个文件时约 10⁻¹⁵ |

最后一种不依赖分配与时钟，跨机器、跨集群都成立；状态在内核里，进程被复制也复制不到它。位数取 128 是因为生日问题：64 位时文件数到 2³² 左右就有一半的概率相撞，而合并不停地生成新文件。GreptimeDB 的 `FileId` 是 UUID v4，同属这一种。

"能看出来历""能按时间排"是结构化 ID 的好处，但可以另记成属性（生成时的文件号、生成时间），不必编进 ID：ID 只管唯一，来历只管排查。

### manifest 也记下文件的身份

manifest 原来只记文件编号，重启时按编号拼出文件名再打开，它只知道名字，不知道名字下面是不是当初那个文件。别处拷来的同名文件、指错的硬链接（分裂的 bug）、混进来的另一次备份，格式与校验和都合法，会被照常打开，悄悄读出别的数据。manifest 记下每个文件的 ID，打开时与文件里的 ID 核对，对不上返回 `Corruption`、整个库拒绝打开（跳过这个文件等于丢数据）。RocksDB 的 `verify_sst_unique_id_in_manifest` 做的就是这个核对。

往前看一步，问题是 manifest 只记编号，还是给每个文件记一份元数据。文件多了以后冷文件要关掉、用到时再打开（RocksDB 的 table cache 与 `max_open_files`），合并挑文件、判断文件与查询范围有没有交集，都要在不打开文件时做，所需的信息只能在 manifest 里。RocksDB 的 `FileMetaData` 记编号、大小、最小与最大 key、序号范围、唯一 ID、创建时间、整个文件的校验和。所以先引入一个每文件一份的元数据结构，ID 是第一项，以后往里加字段；不要每加一项就在记录里多一张平行的"编号 → 值"表。

### 格式稳定之前的兼容规则

升一次格式，就要决定旧数据怎么办。兼容分两个方向：

- **新读旧**（向后兼容，backward compatibility）：新代码读旧代码写的数据。有了重建不起的数据（别人在用，或者装一次要很久的数据集）才成为刚需；在那之前，升级时重建数据最便宜。
- **旧读新**（向前兼容，forward compatibility）：旧代码读新代码写的数据。同一时刻有两个版本在跑、并且互相交换数据时才成为刚需：滚动升级时新旧节点混着跑，新节点写的 Raft 日志与快照里的 SST 会到旧节点；升级失败回滚时，旧代码要读新代码已经写下的文件。工业里常见的做法不是让旧代码读懂新格式，而是整个集群升级完之前不写新格式：TiKV 用 PD 记的集群版本，把新功能挂在 `FeatureGate` 后面；RocksDB 让用户选写哪个 `format_version`，升级期间继续写旧的。

**为以后预留**与**兼容旧数据**是两件事。前者是格式里的扩展点：版本号、按名字查找的目录块与属性块、"不认得的名字跳过、会读错的部分必须认得"的规则；它们为以后要加的东西准备位置。后者是为已有数据保留的旧读法，没有需要保留的数据时，它只增加分支与测试，而且每升一次格式叠一层。

所以格式宣布稳定之前：每次升格式只认当前一版，遇到旧版本返回说明原因的错误，删掉旧的读法；但要保证每种文件都能认出自己的版本，否则旧数据会被当成新格式去解。宣布稳定的时机定在第一次需要两个版本同时存在、或第一次舍不得重建数据的时候，按路线最可能是分布式阶段做滚动升级时；从那一版起才开始保留旧读法。到那时开关很便宜，因为版本号与扩展点已经在了。

## 共享资源怎样交给每个库

### 一个结构，由打开者建

共享的资源放进一个结构，由打开这些库的一方建一份，打开每个库时传进去；库只拿一份指针，不自己建。单独使用一个库时也走这条路，只是这份资源只给它一个库用：引擎里只有一条打开的路径，不会出现"共享时一套代码、单独用时另一套代码"。

这个结构以 `Arc<SharedResources>` 的形式传，而不是把结构做成可以随便复制的句柄（内部每个成员各是一个 `Arc`）。差别在线程池进来以后：池子里的线程要有一个明确的所有者负责叫停、等它们结束；句柄可以随便复制时，"谁负责停"说不清，最后一个句柄放手时在哪个线程里等、等多久都不确定。用一个 `Arc` 包住整个结构，所有者是"最后一个持有者"，释放的时机和顺序都看得清。

### 配置分成两份

配置随之分成两份：**每个库自己的**（memtable 上限、块大小、合并策略、要不要 WAL）与**资源的总量**（块缓存的容量，以后是线程数与 memtable 的总额度）。总量不该放在每个库的配置里：一个库接收共享资源时，它配置里的"缓存容量"要么被忽略，要么与别的库的冲突，一个时有效、时无效的字段只会让人读错。TiKV 也是这样分的：所有 tablet 共用的 `CfResources` 与每个 tablet 的列族配置分开。

### 元数据另有一份

管理元数据的那个库（存 region 记录的元数据库）不与 region 共用资源，另建一份、不带缓存。共用的话，以后元数据的写入会算进 memtable 的总额度、元数据的 flush 会排在数据的 flush 后面，而 region 能不能打开、路由能不能更新都取决于它。代价只是它自己多两个后台线程。

### 占用只能整体报

块缓存共享之后，"某个库占了多少缓存"拿不到了：缓存按键淘汰，不按所有者计数，要知道只能遍历全部条目、再按文件 ID 找回所属的库。所以占用改为共享资源整体报一次；每个库自己的计数（从文件读出了多少块）不受影响，命中情况照样看得出。

### 不再用到的块

文件被合并删掉、库被关掉之后，它们的块还留在共享的缓存里，直到被淘汰。ID 不会重复，留着不会读错，只是暂时占着容量。主动清（遍历缓存、按 ID 删）要扫描整个缓存；更重要的是分裂之后父 region 的文件由子 region 共用，父 region 关闭时清掉这些块，子 region 就命中不了它们了。RocksDB 也是让这些块自然淘汰。

## memtable 的总额度

### 为什么单个上限不够

每个 region 到 `memtable_size_limit` 就冻结，总量是"region 数 × 上限"。为了控制总量把单个上限调小，每次 flush 出的 SST 就很小，L0 被小文件淹没，合并更重。所以单个上限照旧，另加一条全局规则：**所有 region 的 memtable 加起来超过总额度时，挑几个 region 冻结并 flush。**

把总额度静态平分给各 region 同样不行。写入集中在少数热点 region 时，热点 region 只有 1/N 的额度，很快写满，不停 flush 出小文件；冷门 region 的额度一直空着。SST 的总字节数不因切分而变，变的是文件个数：L0 的合并按文件个数触发（`level0_file_num_compaction_trigger`），文件小了，同样多的数据触发更多轮合并，每轮都要重写 L1 里重叠的部分，写放大上升；L0 的文件 key 范围互相重叠，点查要看的文件也更多。全局额度让热点 region 用上冷门 region 用不到的内存，flush 出的文件自然变大。

有了全局额度，flush 出的文件大小随额度与挑选结果变化，不再等于某个固定的上限，所以 SST 的目标大小（合并输出的文件大小）要与 memtable 上限脱钩，单独设一个固定值。RocksDB 也是两个独立的选项：`write_buffer_size` 与 `target_file_size_base`。

### 挑谁

- **最大的**：一次腾出最多内存（mito2）。
- **最老的**：最早开始写、一直没 flush 的（TiKV 默认 `write_buffer_flush_oldest_first = true`）。

只挑最大的会漏掉又小又冷的 region：它攒不满单个上限、也轮不到全局挑选，于是永远不 flush。它的 WAL 一直删不掉（WAL 要等 flush 之后才能删，见 [L14](14-wal.md)），重启时每次重放；在用 Raft 复制的系统里，是 Raft 日志一直截不掉；WAL 放在对象存储上时，是旧的 WAL 对象一直删不掉。几百个这样的 region 加起来，还会占住总额度里不小的一块。只挑最老的则对大的那头不敏感，最老的可能很小、腾不出多少。mito2 两者都用：距上次 flush 超过 `auto_flush_interval` 的先 flush（按时间兜底），其余按大小从大到小。

### 计数与水位

- 冻结不会立刻释放内存，只是把表从“继续接收写入”转为“排队等待落盘”；内存真正归还要等到后台 flush 写出 SST、旧表从状态摘除且没有任何扫描游标继续引用它。
- 因此记账拆成两本账：
  - **可写账**（`active_bytes`）：尚未冻结的可写 memtable 之和，用于指挥“何时冻结、何时停手”；
  - **总账**（`total_bytes`）：可写表 + 已冻结尚未释放的全部表之和，用于守住真实物理内存天花板（mito2 对应 `memory_active` 与 `memory_used`）。
- 如果只有总账、没有可写账，当后台刷盘滞后、总账仍压在上限之上时，后续每笔小写入都会再次触发挑选，把剩余 region 的可写表全冻成微小碎片。反之，如果只有可写账、没有总账，后台积压的冻结表会悄悄把内存撑爆。
- 账必须绑在 memtable 自身生命周期上自动平账：写入同时增两本账；冻结时在引擎换表的独占写锁窗口内（此时无并发写落入旧表）通过 CAS 将旧表大小从可写账划出一次；表真正析构（`Drop`）时先兜底划出可写账、再扣减总账；重启从 WAL 恢复出的表一出生即冻结态，只记总账、不记可写账。这样正常刷盘、刷盘失败、WAL 恢复与未关闭直接丢弃都不会泄漏或下溢。
- 超额后按迟滞双水位工作：总预算为 `L` 时，给正在刷盘的冻结表留一半空间，可写高水位设为 `L / 2`（`L > 0` 时至少 1 字节），低水位停手目标设为 `L / 4`。当 `active >= L / 2`，或 `total >= L && active > L / 4` 时触发挑选，一直压到 `active <= L / 4` 再停。当 `total >= L` 但 `active <= L / 4` 时不再切碎剩余零星可写表（此时瓶颈在后台刷盘）。
- 远超额度时让写入等待或拒绝（stall / reject，mito2 的 `should_stall` 与 `should_reject_write`）是另一层保护。同步多线程模型下直接阻塞写线程会引入后台 flush 永久停止或慢扫描握表时的卡死风险，留到阶段 1 定下同步/异步边界并切向高延迟对象存储上传时再配套实现（`TODO(STO-39)`）。

### 并发挑选与生命周期边界

- **防惊群与单向锁顺序**：多条写入线程同时触达水位时，先在锁外快速判断，再用 `try_lock` 抢占协调锁，只放一个线程执行挑选，其余直接跳过。遍历已登记的 region 只在短锁内抓取非空候选快照并顺手清理失效弱引用，放开注册表锁后再逐个冻结并通知 flush 池；写入路径也在释放单库内部锁之后才检查全局水位，保证锁方向严格单向。
- **关闭顺序与交错**：关闭或释放一个库时，最先将其从全局额度候选列表注销并置停止标记，再依次停 compaction 与 flush 登记。即使在注销前刚好有外部线程拿到该库指针，冻结入口只冻结非空可写表且 `close` 随后会刷完冻结列表，不会丢数据或泄漏后台任务。
- **锁外释放旧表**：flush 提交新状态后，不应在换状态写锁里销毁大跳表（释放节点耗时久会拖慢读写），也不应在删旧 WAL 的磁盘 I/O 期间继续握着旧表；应先释放旧快照、游标和旧表引用（让总账尽快回落），再删除旧 WAL。即便如此，新状态发布与旧表析构之间仍存在极短间隙（且存在慢扫描游标时旧表本来就会更晚释放），这是如实反映内存占用的正常并发语义。

## 不放进本篇的

- **打开的文件数。** 每个 SST 一直开着一个文件句柄（`FileObject` 持有 `File`），region 与文件多了会碰到进程的文件数上限（macOS 终端默认软上限约 256）。RocksDB 用 `max_open_files` 加表缓存管理。
- **每个 region 一份 WAL。** 同步写各自 fsync，group commit 只能在一个 region 内攒批。用 Raft 复制的系统里 Raft 日志就是 WAL，各 region 的引擎关掉自己的 WAL（TiKV 的 tablet 就是这样）；WAL 放在对象存储上时，可以把多个 region 的写入攒进同一个对象（本项目在列存与 HTAP 阶段换成对象存储 WAL 时处理）。
- 合并的优先级、块缓存分片、调度器的锁竞争：性能优化，留 TODO。

### flush 回调怎样找到自己的引擎

每个 region 的 `Db` 拿着自己的 `Arc<LsmStorage>`，共享队列里的通知则拿着 `Arc<RegionTaskRegistration>`。写入线程冻结 memtable 后，只要提交本 region 的任务。worker 取走任务，经过 `try_start` 登记，才调用回调去检查冻结列表。相同的文件编号可以出现在不同 region 中，因此回调需要找到创建它的那个引擎。

共享 flush 池的设计是在创建任务时用 `Arc::downgrade(&storage)` 保存弱引用。排队期间，这条通知不会延长引擎的寿命。执行时调用 `upgrade()`，拿到 `Some(Arc<LsmStorage>)` 就持有它直到本次 flush 结束；拿到 `None` 说明引擎已经释放，可以直接返回。

引擎仍然存在时也可能已经开始关闭，因此能取得强引用只说明对象还在。是否允许开工由 `try_start` 在任务锁下决定。关闭先得到锁，排队的旧通知就会跳过回调；worker 先登记，关闭方就等它 `finish` 后再做最后的 flush。其他 region 可以继续用同一个池。

### 打开时怎样通知 flush 池

WAL 重放可能留下多张冻结表。共享 flush 池在 `Db::open` 成功返回前接收首次通知：先完成引擎恢复、创建本 region 的任务并完成其余可能失败的初始化，然后检查 `imm_memtable_count()`。大于零就提交一条通知，等于零就直接返回。worker 按该 region 的冻结列表执行 flush，打开方提交后即可返回。

验收时，重开一个能从 WAL 恢复出多张冻结表的库，此后保持库打开且不再写入，观察后台是否把冻结表全部写成 SST；在提交入口检查恢复有表时仅提交一次，空库打开时提交零次。

### flush 失败后何时重试

共享池的设计由引擎根据失败发生的位置决定能否重做。调度器只接收引擎明确标为可重试的通知。

| 失败位置 | 引擎的处理 |
| --- | --- |
| 创建新 SST 时磁盘已满，尚未追加 MANIFEST | 冻结表仍在，等空间可用后可以重新生成 SST。 |
| MANIFEST 追加或同步出错 | 记录可能只写了一部分，也可能已经完整落盘。停止向受影响的 MANIFEST 追加并上报错误，避免再次提交同一张表。 |
| 提交已成功，删除旧 WAL 失败 | 保留已提交的结果，报告清理错误；重开时按已提交的 WAL 高水位清理残留。 |

对可重试的失败，worker 结束本次回调，由共享调度器在到期后重新提交。等待期间 worker 可以处理其他 region。每个 region 最多保留一条待重试通知，首次延迟以原轮询间隔 50 毫秒为起点，连续失败时延长，成功后重置。任务停止后，旧的重试通知也受同一停止标记约束。

### compaction 池的接入、重排与失败重试

compaction 池与 flush 池复用同一套通用调度器（`engine/src/scheduler.rs`），在 `SharedResources` 中各自独立懒初始化：线程分别命名为 `lsm-flush-{index}` 与 `lsm-compaction-{index}`。策略为 `NoCompaction` 的库不登记合并任务，也不触发 compaction 池创建。

**四处唤醒入口（不再轮询）**：
- flush 提交新 SST 时（`flush_next` 返回 `Ok(true)`，或 `Cleanup { wrote_sst: true }` 失败但新状态已提交；空表不叫醒）；
- `Db::open` 完成恢复和全部可能失败的初始化后，若 `has_pending_compaction()` 为真，提交一次通知；
- 合并回调单次最多调用一次 `compact_next()`，提交成功后若仍有待合并任务，向调度器返回 `TaskOutcome::Reschedule`，调度器清除退避并在同一把任务锁内检查未停止、未排队后将其放回就绪队尾（时间片轮转）；
- 可重试失败后由调度器按指数退避重新排队。

**失败分类**：

| 失败位置 | 引擎的处理 |
| --- | --- |
| `Prepare`（读输入 SST、写新 SST、同步目录） | 状态与 MANIFEST 未变，半成品新 SST 是孤儿（重开时清理）。`Error::Io` 返回 `Retry` 退避重试；其余错误（如 `Corruption`）返回 `Stop`。 |
| `Manifest`（`commit_state` 追加/同步，含 trivial move） | 记录落盘结果不确定，返回 `Stop` 永久停止本 region 的后台合并。 |
| `Cleanup`（删除已摘出状态的旧 SST） | 新状态已提交，旧文件重开时按 MANIFEST 清理；上报错误后视为本步完成，按 `has_pending_compaction()` 决定 `Reschedule` 或 `Done`。 |

**关闭顺序**：`Db::close` 与 `Drop` 均先调用 `compaction.stop_and_wait()`，再调用 `flush.stop_and_wait()`。先置上 compaction 的停止标记，确保在途 flush 收尾时即使调用 `compaction.notify()` 也不会启动新的合并，之后 `close` 自身同步刷盘也不会再触发合并。

## 本项目的做法

已定：

- engine 里新增共享资源结构，`Db` 打开时接收它；`Store` 建一份分给每个 region；单独使用的 `Db` 是只有一个成员的共享资源，不留两条代码路径。
- 块缓存整个引擎一个；SST 写出时生成 128 位随机 ID 存进文件（格式升到版本 3），缓存键为 `(文件 ID, 块的偏移)`；这一步只定键的形式，索引与 filter 进缓存留在欠账里。
- 共享资源是 `engine/src/resources.rs` 的 `SharedResources`，以 `Arc` 传；`LsmStorage::open` 与 `Db::open` 多一个参数 `resources`，`Db::resources()` 取回它。资源的总量在 `SharedOptions`（`block_cache_size`、`flush_workers`、`compaction_workers`、`memtable_memory_limit`、`memtable_auto_flush_age`），`LsmStorageOptions` 不再有块缓存的容量。
- `Store` 按 `StoreOptions::shared` 建一份给全部 region；元数据库另建一份、不带缓存且不设全局 memtable 额度。块缓存占用由 `SharedResources::block_cache_usage`（`Store::block_cache_usage`）整体报，memtable 占用由 `SharedResources::memtable_usage`（`Store::memtable_usage`）按两本账整体报，`Db` 与 `RegionUsage` 不再报块缓存。
- 删掉的文件、关掉的库，它们的块不主动清出，留给淘汰。
- 基准的两种预算：`split` 是一整份共享块缓存与一整份全局 memtable 额度（每个 region 仍保持整份单表上限，不再把单表上限静态除以 region 数），`per-region` 是一整份乘以 region 数。
- SST 版本 3 改为目录式布局：末尾（带 crc32）只记目录块与索引块的位置；目录块是"名字 → 位置"，登记 filter 与属性块，以后的数据块也在这里登记；属性块是"名字 → 值"，ID 是其中一项；名字带 `lsm.` 前缀。
- ID 是写 SST 时向操作系统要的 16 字节随机数（`getrandom`，失败时返回 I/O 错误），属性名 `lsm.unique_id`；来历另记 `lsm.file_number` 与 `lsm.created_at`（Unix 毫秒）。
- manifest 的 `VersionEdit.added` 改为每文件一份的 `FileMeta`（编号、ID、文件大小、最小与最大 key，以后再加字段；每一项打开时都与文件核对，对不上返回 `Corruption`、整个库拒绝打开）；`removed` 仍只记编号，删掉一个文件只需要知道是哪一个。ID 与 key 在 JSON 里写成小写十六进制字符串（ID 固定 32 个字符），与数字数组相比体积约一半、和 ID 是同一套写法，也不用加依赖。
- 格式宣布稳定之前只认当前一版：SST 版本 3 起不再读版本 1、2，manifest 不再读没有 `FileMeta` 的旧记录；manifest 文件开头加 8 字节的文件头（魔数 `LSMM` 与格式版本，版本 1），没有或不对时拒绝打开。版本号不放进 `Init` 记录：放在 JSON 里，要先按 JSON 解析才读得到它，记录的编码方式一变（以后很可能改成二进制）它就失去作用；放在记录之外，读的人先看版本再决定怎样解后面的内容，与 SST 末尾的魔数和版本是同一个思路。文件头只写了一半（新建时崩溃）时是它的开头一段，重写即可；不到 8 字节又不是开头一段时是别的内容，返回 `Corruption`。所以旧文件没有 ID 的问题不存在。
- flush 与 compaction 各一个固定线程数的池，线程从共享队列自己取活；消息的含义是"去看一眼"；每个 region 的每类任务各有一份 `{stopped, queued, running}` 加条件变量，入队去重、出队清 `queued`、停 region 时等在途任务。
- 通用调度器在 `engine/src/scheduler.rs`。队列持有 `Arc<RegionTaskRegistration>`，worker 出队后释放队列锁，再检查该任务的状态。活跃任务可以重新入队，所以同一个 region 的回调可能被两个 worker 同时进入。调度器负责通知去重，实际 flush 的互斥由引擎的 `flush_lock` 保证。
- flush 回调捕获 `Weak<LsmStorage>`，由 worker 在获准开工后临时取得强引用，见上文“flush 回调怎样找到自己的引擎”。
- compaction 回调同样捕获 `Weak<LsmStorage>`，由 flush 提交新 SST、region 打开恢复、合并完成后 `TaskOutcome::Reschedule` 排回队尾、可重试失败退避重试这几处叫醒，不再轮询；每次做一个任务，池子大小就是全引擎的合并并发上限；失败按 `Prepare` / `Manifest` / `Cleanup` 分类，见上文“compaction 池的接入、重排与失败重试”。
- memtable 全局额度在 `engine/src/write_buffer.rs` 的 `WriteBufferManager`，默认 `memtable_memory_limit = 0`（仅统计不触发全局冻结）。维护 `total_bytes` 与 `active_bytes` 两本账，绑定在 `MemTable` 生命周期上自动平账（`OnceLock<Instant>` 记首写时间、`state` 写锁内 CAS 划出可写账、`Drop` 兜底划可写账并扣总账、WAL 恢复表一出生即标冻结只记总账）。
- 触发全局挑选时不另起定时轮询线程，由抢到协调锁的写入线程先按从老到新冻掉超过 `memtable_auto_flush_age` 的非空冷表，再按可写大小从大到小冻结并通知刷盘池，压回低水位（`L / 4`）以下停手；单库冻结遇 I/O 错误时打印错误并继续下一个候选。跨 region 挑选不改变单 region 内部从最旧冻结表开始 flush 的顺序，WAL 高水位不变量不受影响。
- 写入等待 / 拒绝反压（write stall / reject）暂缓，记入 `TODO(STO-39)`，留到阶段 1 切换对象存储底座、定下同步/异步边界时一并实现。
- SST 的目标大小与 memtable 上限脱钩，是一个固定值；多 region 基准平分资源时它也保持整份。

## 工业对照

- **TiKV**（raftstore-v2 每个 region 一个 RocksDB，结构与本项目相同）：
  - `src/config/mod.rs` 的 `CfResources` 是所有 tablet 共用的资源：`cache`（块缓存）、`compaction_thread_limiters`（合并的并发上限，RocksDB 的 `ConcurrentTaskLimiter`）、`write_buffer_managers`（memtable 总额度）。
  - 同一文件的 `build_shared_rocks_env`：所有实例共用一个 Env（后台线程池），注释说明 RocksDB 只保证每个实例的 flush 线程数，多个实例共用时要手动调大高优先级线程数。
  - `write_buffer_flush_oldest_first` 默认为真：超额时先 flush 最老的。
- **GreptimeDB mito2**：
  - `src/mito2/src/flush.rs` 的 `WriteBufferManagerImpl`：`reserve_mem`（写入）、`schedule_free_mem`（冻结，移出可写部分）、`free_mem`（释放）；`should_flush_engine`、`should_stall`、`flush_limit`（总额度的一半）。
  - `src/mito2/src/memtable.rs` 的 `AllocTracker`：挂在每张 memtable 上，`on_allocation` 递增，`done_allocating` 在写锁内用 CAS 划出可写部分，`Drop` 自动补调并 `free_mem` 归还总账。
  - `src/mito2/src/worker/handle_flush.rs` 的 `flush_regions_on_engine_full`：先 flush 超过 `auto_flush_interval` 没 flush 的，再按 memtable 大小从大到小，直到低于 `flush_limit`。
  - `src/mito2/src/worker/handle_write.rs` 的 `handle_write_requests`：写前检查 `should_stall` 与 `should_reject_write`，等 `handle_flush_finished` 释放内存后唤醒暂存请求。
  - 文件 ID 是 UUID（`src/store-api/src/storage/file.rs` 的 `FileId`），全局唯一；SST 元数据缓存键为 `(RegionId, FileId)`（`src/mito2/src/cache.rs` 的 `SstMetaKey`）。
  - `src/mito2/src/worker/handle_flush.rs` 的 `handle_flush_finished` 在 flush 完成后调用 `schedule_compaction`，`src/mito2/src/worker/handle_compaction.rs` 的 `handle_compaction_finished` 在单次合并结束后再调度下一次合并。
  - `src/mito2/src/worker.rs` 的 `WorkerGroup::start` 按 region ID 把 region 映射到固定数量的 worker（`region_id_to_index`）；`src/mito2/src/memtable/bulk.rs` 的 `CompactDispatcher` 是 #9932 修过的并发上限。
- **RocksDB**：Env 的高、低优先级线程池分别跑 flush 与 compaction；每个后台任务只做一次合并；块缓存键与文件路径无关，硬链接、备份后仍能命中。

## 常见错误

- **共享块缓存却沿用每个 region 自己的文件号做键。** 两个 region 的同号文件互相覆盖，读到别人的数据。
- **用 inode 号做缓存键。** 文件删掉后号码被复用，新文件读到旧文件的块。
- **缓存键里带 region。** 不会出错，但分裂后热数据全部失效。
- **用 `mpsc` 做多线程的任务队列。** 它只有一个接收者。
- **`queued` 等任务做完才清。** 收工前那一刻的新请求被当成重复丢掉，没有人再处理。
- **只有在途计数，没有和它同锁的停止标志。** 停的一方看到 0 之后，一条排队的消息仍能溜进来开始执行。
- **一个 region 的合并链一口气做完。** 线程被长链占住，别的 region 的紧急合并饿着。
- **每个 worker 或每个 region 各有一份并发上限。** 总并发随 worker 数或 region 数涨（#9932）。
- **全局额度只按大小挑。** 小而冷的 region 永不 flush，WAL 一直删不掉。
- **刚降到额度以下就停止 flush。** 下一次写入又超，反复触发。
- **只记总账不拆可写账，或停手条件死盯总账。** 后台刷盘滞后时，总账降不下来，后续写入会把剩余 region 的可写表全冻成碎文件。
- **在业务路径手动加减额度，不绑进表生命周期。** WAL 恢复、出错丢弃、未 `close` 直接 `drop` 或重复冻结容易漏扣、重复扣导致无符号原子计数回绕。
- **不区分 `active` 划账的锁窗口。** 在换表写锁外读表大小扣可写账，并发写仍可能落进旧表导致计数漂移。

## 资料

- TiKV（commit `6cdd89619`）：`src/config/mod.rs`（`CfResources`、`build_shared_rocks_env`、`write_buffer_flush_oldest_first`）。
- GreptimeDB（`references/greptimedb/`）：`src/mito2/src/flush.rs`、`src/mito2/src/memtable.rs`、`src/mito2/src/worker/handle_flush.rs`、`src/mito2/src/worker/handle_write.rs`、`src/mito2/src/worker.rs`、`src/mito2/src/memtable/bulk.rs`、`src/mito2/src/cache.rs`、`src/store-api/src/storage/file.rs`。
- 本项目：`engine/src/resources.rs`（`SharedResources`）、`engine/src/write_buffer.rs`（`WriteBufferManager`）、`engine/src/mem_table.rs`（生命周期平账）、`engine/src/scheduler.rs`（通用调度器）、`engine/src/db.rs`（`RegionFlush`、`RegionCompaction`、`RegionBudget`）、`engine/src/table.rs`（`BlockCache`）、`store/src/store.rs`（每个 region 一个 `Db`，共用一份 `SharedResources`）。
- 基准对比：[R02 之前](../bench/results/2026-11-28-r02-before.md) 与 [R02 之后（含 SVG 对比图与热点写入对照）](../bench/results/2026-12-24-r02-after.md)。
