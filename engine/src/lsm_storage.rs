//! 引擎层：把 memtable 与 SST 组织起来，对外提供 `put`、`delete`、`get`、`scan`。
//!
//! 同一时刻有一张可写的 memtable、若干张冻结的 memtable、L0 的若干个 SST，
//! 以及 L1 往下固定数目的几层 SST。写入只进可写的那张表；它写满后被冻结，换上一张新的。
//! 读取从新到旧依次查找：可写的表、冻结的表、L0 的 SST、L1、L2……
//! 冻结的表由 flush 写成 L0 的 SST；compaction 把上层的文件合并进下层。
//!
//! 选用 tiered 策略时不用 L0：flush 出的 SST 成为 `levels` 最前面的一个新 tier，
//! `levels` 是一列按新旧排列、个数会变的 tier。读取的顺序不变，仍是从 `levels` 的前面往后。
//!
//! 每次 flush 与合并换状态，都先往 manifest 追加一条记录，记下文件列表的变化；
//! 打开时重放 manifest，恢复各层有哪些 SST，删掉目录里不在其中的残留文件。
//! 开了 WAL 时，每张 memtable 有自己的 WAL 文件（`<编号>.wal`），写入先追加到它，再插入表。
//! flush 在 manifest 里记下写成了哪张表（高水位），之后删掉它的 WAL；打开时重放高水位之上的
//! WAL，重建还没写成 SST 的表。
//!
//! 这一层自己不起线程：flush 由调用方触发。平时触发它的是 `db::Db` 的后台线程。

mod compact;

pub(crate) use compact::{CompactionAction, CompactionFailure};

use std::collections::HashSet;
use std::fs::File;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};
use std::time::Instant;

use bytes::Bytes;

use crate::block::{MAX_KEY_LEN, MAX_VALUE_LEN};
use crate::compaction::{CompactionOptions, sorted_by_first_key};
use crate::error::{Error, Result};
use crate::iterators::StorageIterator;
use crate::iterators::concat_iterator::{SstConcatIterator, find_sst_index};
use crate::iterators::merge_iterator::MergeIterator;
use crate::iterators::two_merge_iterator::TwoMergeIterator;
use crate::lsm_iterator::LsmIterator;
use crate::manifest::{
    MANIFEST_FILE_NAME, Manifest, ManifestRecord, Placement, RecoveredLayout, Shape, VersionEdit,
    replay,
};
use crate::mem_table::{MemTable, MemTableIterator, bound_to_owned};
use crate::resources::SharedResources;
use crate::stats::{Stats, StatsSnapshot};
use crate::table::{FileMeta, FileObject, SsTable, SsTableBuilder, SsTableIterator, key_hash};
use crate::wal;
use crate::write_buffer::WriteBufferManager;

/// flush 失败的位置决定后台能否重做这一张表。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FlushStage {
    Prepare,
    Manifest,
    /// 新状态已提交（`wrote_sst` 表示这次是否向状态添加了新 SST），仅删除旧 WAL 失败。
    Cleanup {
        wrote_sst: bool,
    },
}

#[derive(Debug)]
pub(crate) struct FlushFailure {
    pub(crate) stage: FlushStage,
    pub(crate) error: Error,
}

impl FlushStage {
    fn failure(self, error: impl Into<Error>) -> FlushFailure {
        FlushFailure {
            stage: self,
            error: error.into(),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FlushAction {
    Retry,
    Stop,
    Continue,
}

impl FlushFailure {
    /// 后台怎样处理这次失败：
    ///
    /// - `Prepare`：状态没变，写了一半的 SST 是孤儿，重试会写一个新文件。I/O 错误可能
    ///   是暂时的，重试；其他错误（如损坏）重做一遍结果相同，停止。
    /// - `Manifest`：不知道记录是否落盘，尾部可能有半帧，再追加会造成中间损坏，停止。
    /// - `Cleanup`：已经提交，只是旧 WAL 没删掉；它在高水位以下，打开时会被删除，继续。
    ///
    /// 不写兜底分支：以后新增阶段时编译器会要求在这里决定它的处理方式。
    pub(crate) fn action(&self) -> FlushAction {
        match (self.stage, &self.error) {
            (FlushStage::Prepare, Error::Io(_)) => FlushAction::Retry,
            (FlushStage::Prepare, _) => FlushAction::Stop,
            (FlushStage::Manifest, _) => FlushAction::Stop,
            (FlushStage::Cleanup { .. }, _) => FlushAction::Continue,
        }
    }

    /// 这次失败是否发生在状态已提交之后，且确实向状态添加了新的 SST。
    pub(crate) fn committed_sst(&self) -> bool {
        matches!(self.stage, FlushStage::Cleanup { wrote_sst: true })
    }
}

/// `scan` 返回的游标类型，从里往外读：
/// memtable 那一组归并成一个，L0 的 SST 归并成一个，两路归并把它们合起来；
/// L1 往下每层的 SST 串接成一个，各层再归并成一个，用两路归并接在后面；
/// 最外面去掉墓碑并在上界处停下。
/// 两路归并里同一个 key 都是前一个胜出，前一个总是更新的一侧。
pub type ScanIterator = LsmIterator<
    TwoMergeIterator<
        TwoMergeIterator<MergeIterator<MemTableIterator>, MergeIterator<SsTableIterator>>,
        MergeIterator<SstConcatIterator>,
    >,
>;

/// 某一时刻引擎由哪些表组成。
///
/// 一份状态创建之后不再修改。要改变结构，就复制一份、改副本、再把副本整份换上去。
/// 读者手里的旧状态因此永远不会变。
#[derive(Clone)]
pub struct LsmStorageState {
    /// 可写的 memtable，恰好一张。
    pub memtable: Arc<MemTable>,
    /// 冻结的 memtable，新的在前。
    pub imm_memtables: Vec<Arc<MemTable>>,
    /// L0 的 SST，新的在前。它们之间的 key 范围可以重叠，所以读的时候都要看。
    pub l0_sstables: Vec<Arc<SsTable>>,
    /// L1 往下的各层，`levels[0]` 是 L1，`levels[i]` 是 L(i+1)；层数固定为
    /// `max_levels`，空的层也占一项。每层的 SST 按 key 从小到大、范围互不重叠：
    /// 合起来是一个排好序的序列。由 compaction 产生；上层的数据比下层的新，
    /// L1 的数据比 L0 的旧。
    ///
    /// 选用 tiered 策略时，这里是全部的 tier，`levels[0]` 最新；每个 tier 同样按 key 排好、
    /// 互不重叠。个数随 flush 与合并变化，没有空的 tier，L0 一直是空的。
    pub levels: Vec<Vec<Arc<SsTable>>>,
}

impl LsmStorageState {
    /// 第 `n` 层（Ln，n 从 1 开始）的 SST，可以修改。L0 不在这里，用 `l0_sstables`。
    pub fn level_mut(&mut self, n: usize) -> &mut Vec<Arc<SsTable>> {
        assert!(n >= 1, "level_mut 只管 L1 往下的层，L0 用 l0_sstables");
        &mut self.levels[n - 1]
    }

    /// 第 `n` 层（Ln，n 从 1 开始）的 SST，只读。L0 不在这里，用 `l0_sstables`。
    pub fn level_at(&self, n: usize) -> &[Arc<SsTable>] {
        assert!(n >= 1, "level_at 只管 L1 往下的层，L0 用 l0_sstables");
        &self.levels[n - 1]
    }
}

/// 一个库自己的配置。与别的库共用的资源（块缓存等）不在这里，见
/// [`crate::resources::SharedOptions`]。
#[derive(Debug, Clone)]
pub struct LsmStorageOptions {
    /// 可写的 memtable 估算大小达到这个字节数就冻结。这是一条软线，允许略微超出。
    pub memtable_size_limit: usize,
    /// SST 里每个数据块的目标大小，字节。
    pub block_size: usize,
    /// compaction 写出的每个 SST 的目标大小，字节。一个文件写到这么大就封口，换下一个；
    /// 和块一样是一条软线，文件会稍大一点。flush 不受它限制，一张 memtable 写成一个文件。
    pub target_sst_size: usize,
    /// L0 之下有几层（L1 到 L`max_levels`），至少 1 层。最后一层是最底层：
    /// 合并到这一层时，墓碑与被它盖住的值可以一起丢掉。选用 tiered 策略时不用它：
    /// tier 的个数是变的。
    pub max_levels: usize,
    /// 用哪种合并策略。它决定状态的形状（有没有 L0、层数是否固定）与 flush 把文件放在哪里。
    /// `LsmStorage` 自己不起线程，由 `db::Db` 读取这一项：不是 `NoCompaction` 才启动
    /// 后台的 compaction 线程。
    pub compaction: CompactionOptions,
    /// 写入是否先追加到 WAL。关掉时写入只进内存，进程崩溃会丢掉还没写成 SST 的数据。
    pub enable_wal: bool,
}

/// 一次写入的选项。默认不同步：写进操作系统的页缓存就返回，进程崩溃不丢，断电可能丢。
#[derive(Debug, Clone, Copy, Default)]
pub struct WriteOptions {
    /// 返回之前把 WAL 同步到磁盘：断电也不丢这次写入，以及它之前完成的全部写入。
    /// 没开 WAL 时不起作用。
    pub sync: bool,
}

/// 写批次里的一条：写入一对 key 与 value，或者删除一个 key。
///
/// key 与 value 可以是任何能借出 `&[u8]` 的类型，例如 `&[u8]`、`Vec<u8>`、`Bytes`。
#[derive(Debug, Clone)]
pub enum WriteBatchRecord<T: AsRef<[u8]>> {
    /// 写入，与 `put` 相同：key 与 value 都不能为空。
    Put(T, T),
    /// 删除，与 `delete` 相同：写入一条墓碑。key 不能为空。
    Delete(T),
}

pub struct LsmStorage {
    /// 指向当前状态的指针。读写锁保护的是"当前状态是哪一份"，不是表里的内容。
    state: RwLock<Arc<LsmStorageState>>,
    /// 让改变结构的操作（冻结、flush 与 compaction 最后换状态的那一步）排队。
    ///
    /// 锁里放着 manifest：只有拿着这把锁才能追加记录，所以记录在文件里的先后
    /// 与状态生效的先后一致，重放得到的就是最后一份状态的文件列表。
    state_lock: Mutex<Manifest>,
    /// 同一时刻只做一次 flush。写文件比较慢，这期间不占着 `state_lock`，
    /// 冻结和写入照常进行。
    flush_lock: Mutex<()>,
    /// 同一时刻只做一次 compaction。它与 flush 可以同时进行：两者只在最后换状态时
    /// 通过 `state_lock` 排队。
    compaction_lock: Mutex<()>,
    /// 数据库所在的目录，SST 文件都放在这里。
    path: PathBuf,
    /// 下一个 SST 文件的编号。新建的数据库从 1 开始，打开已有的数据库时接着 manifest
    /// 记下的往后；只增不减，编号不重复使用。
    next_sst_id: AtomicUsize,
    /// 与别的库共用的资源，现在是块缓存：这个库的 SST 都接上它的块缓存。
    resources: Arc<SharedResources>,
    /// 统计计数器：写入的字节、flush 写出的字节、点查进入的 SST、从文件读出的块。
    stats: Arc<Stats>,
    options: LsmStorageOptions,
}

impl LsmStorage {
    /// 在 `path` 这个目录里打开引擎；目录不存在就创建。
    ///
    /// 目录里没有 manifest 时新建一个空的数据库。已有 manifest 时重放它，打开其中记下的
    /// SST，删除目录里不在其中的 SST 文件（崩溃时写了一半的新文件，或者换了状态还没来得及
    /// 删的旧文件）。
    ///
    /// 还没写成 SST 的表：重放编号在高水位之上的 WAL，按新旧重建成冻结的表，等 flush 写成 SST；
    /// 高水位以下的 WAL 已经没用，删掉。再换上一张新的可写的表。没开 WAL 时，上次留下的 WAL
    /// 照样重放；从来没开过 WAL 的数据库，memtable 里没写成 SST 的数据重启后就没有了。
    ///
    /// - 选项与数据库的形状对不上（分层与 tiered 互换，或者 `max_levels` 变了）：
    ///   [`Error::IncompatibleOptions`]。不合并、简单分层与 leveled 的形状相同，可以互换。
    /// - manifest 损坏、manifest 记下的 SST 不在了、目录里有 SST 或 WAL 却没有 manifest、
    ///   WAL 中间损坏：[`Error::Corruption`]。
    ///
    /// `resources` 是与别的库共用的资源，这个库的 SST 用它的块缓存。单独使用一个库时，
    /// 建一份只给它用的。
    pub fn open(
        path: &Path,
        options: LsmStorageOptions,
        resources: Arc<SharedResources>,
    ) -> Result<Self> {
        assert!(options.max_levels >= 1, "L0 之下至少要有 1 层");
        std::fs::create_dir_all(path)?;

        let block_cache = resources.block_cache();
        let stats = Arc::new(Stats::new());

        // 文件列表：重放 manifest 得到每个文件的元数据，再逐个打开、与文件本身核对。
        let shape = shape_of(&options);
        let (manifest, layout) = open_manifest(path, shape)?;
        let open_sst = |meta: &FileMeta| -> Result<Arc<SsTable>> {
            let file_path = sst_path(path, meta.id);
            let file = FileObject::open(&file_path).map_err(|error| match error {
                Error::Io(io_error) if io_error.kind() == std::io::ErrorKind::NotFound => {
                    Error::Corruption(format!(
                        "manifest 记下的 SST {} 不在目录里",
                        file_path.display()
                    ))
                }
                other => other,
            })?;
            // SST 自己的错误只说是哪一段坏了，这里补上是哪个文件。
            let sst =
                SsTable::open(meta, block_cache.clone(), file).map_err(|error| match error {
                    Error::Corruption(message) => {
                        Error::Corruption(format!("{}：{message}", file_path.display()))
                    }
                    other => other,
                })?;
            Ok(Arc::new(sst.with_stats(Arc::clone(&stats))))
        };
        let mut l0_sstables = Vec::new();
        for meta in &layout.l0 {
            l0_sstables.push(open_sst(meta)?);
        }
        let mut levels = Vec::new();
        for metas in &layout.levels {
            let mut level = Vec::new();
            for meta in metas {
                level.push(open_sst(meta)?);
            }
            // 分层时 manifest 不记层内的顺序：每层是按 key 排好、互不重叠的一列，按首 key
            // 排一次就是原来的顺序。tier 内的顺序 manifest 记着，不用排。
            if options.compaction.flush_to_l0() {
                level = sorted_by_first_key(&level);
            }
            levels.push(level);
        }

        remove_unlisted_ssts(path, &layout)?;

        // 还没写成 SST 的表：重放高水位之上的 WAL，新的在前，都作为冻结的表等 flush。
        let write_buffer = Some(Arc::clone(resources.write_buffer()));
        let imm_memtables = recover_memtables(path, &layout, write_buffer.clone())?;

        // 可写的表也要一个编号。两边各知道一部分编号：manifest 记着 flush 与合并分给 SST 的，
        // 还在的 WAL 是冻结时分给表的、不进 manifest。取两者中较大的往后分，谁都不重名，
        // 新表的编号也比重放出的表都大。
        let mut next_sst_id: usize = if imm_memtables.is_empty() {
            layout.next_sst_id
        } else {
            layout
                .next_sst_id
                .max(imm_memtables.first().unwrap().id() + 1)
        };
        let memtable_id = next_sst_id;
        next_sst_id += 1;
        let memtable = new_memtable(path, memtable_id, options.enable_wal, write_buffer)?;
        let initial_state = LsmStorageState {
            memtable: Arc::new(memtable),
            imm_memtables,
            l0_sstables,
            levels,
        };
        Ok(Self {
            state: RwLock::new(Arc::new(initial_state)),
            state_lock: Mutex::new(manifest),
            flush_lock: Mutex::new(()),
            compaction_lock: Mutex::new(()),
            path: path.to_path_buf(),
            next_sst_id: AtomicUsize::new(next_sst_id),
            resources,
            stats,
            options,
        })
    }

    /// 可写的与冻结的 memtable 一共占了多少字节：各表 `approximate_size` 之和。
    ///
    /// 只数写进去的 key 与 value，不含跳表节点等额外开销，所以比真实占用的内存小。
    pub fn memtable_bytes(&self) -> usize {
        let snapshot = self.snapshot();
        let frozen_bytes: usize = snapshot
            .imm_memtables
            .iter()
            .map(|memtable| memtable.approximate_size())
            .sum();
        frozen_bytes + snapshot.memtable.approximate_size()
    }

    /// 当前有几张冻结的 memtable。它们还没有落盘，点查与扫描都要逐张去看。
    pub fn imm_memtable_count(&self) -> usize {
        self.snapshot().imm_memtables.len()
    }

    /// 当前 L0 有几个 SST。
    pub fn l0_sstable_count(&self) -> usize {
        self.snapshot().l0_sstables.len()
    }

    /// 是否选用了 tiered 策略：不用 L0，`levels` 是一列 tier。
    pub fn uses_tiers(&self) -> bool {
        !self.options.compaction.flush_to_l0()
    }

    /// 当前 L1 往下各层分别有几个 SST，第 0 项是 L1。选用 tiered 策略时是各个 tier 的，
    /// 第 0 项最新。
    pub fn level_sstable_counts(&self) -> Vec<usize> {
        let snapshot = self.snapshot();
        snapshot.levels.iter().map(|level| level.len()).collect()
    }

    /// 打开时传进来的共享资源。它的块缓存是与别的库共用的，占用是所有库加在一起的。
    pub fn resources(&self) -> &Arc<SharedResources> {
        &self.resources
    }

    /// 统计计数器当前的值。
    pub fn stats(&self) -> StatsSnapshot {
        self.stats.snapshot()
    }

    /// 编号为 `id` 的 SST 文件的路径，例如 `目录/00007.sst`。
    fn path_of_sst(&self, id: usize) -> PathBuf {
        sst_path(&self.path, id)
    }

    /// 取一个新的 SST 编号。
    fn allocate_sst_id(&self) -> usize {
        self.next_sst_id.fetch_add(1, Ordering::SeqCst)
    }

    /// 同步数据库的目录：让"目录里多了一个文件"这件事落到磁盘上。
    fn sync_dir(&self) -> Result<()> {
        File::open(&self.path)?.sync_all()?;
        Ok(())
    }

    /// 一次换状态在 manifest 里的记录：去掉 `removed`（只记编号），加上 `added`（每个文件
    /// 记一份元数据），放在 `placement`。
    /// 下一个编号取现在的值：分配编号不拿锁，但已经分配出去的编号都比它小。
    fn version_edit<'a>(
        &self,
        removed: impl Iterator<Item = &'a Arc<SsTable>>,
        added: &[Arc<SsTable>],
        placement: Placement,
    ) -> VersionEdit {
        VersionEdit {
            removed: removed.map(|sst| sst.id()).collect(),
            added: added.iter().map(|sst| sst.meta()).collect(),
            placement,
            next_sst_id: self.next_sst_id.load(Ordering::SeqCst),
            flushed_memtable_id: None,
        }
    }

    /// 换状态的最后一步：先把 `edit` 追加进 manifest 并同步，成功之后才换上 `new_state`。
    ///
    /// `manifest` 来自调用方持有的 `state_lock`，`new_state` 是拿到锁之后在当前状态的副本上
    /// 改好的。fsync 在 `state_lock` 里、在 `state` 的写锁外：等它的只有冻结与别的换状态，
    /// 读者取快照不受影响。追加失败时返回错误，状态不变；这次写出的新文件没有任何记录
    /// 提到，下次打开时被当作残留删掉。
    fn commit_state(
        &self,
        manifest: &mut Manifest,
        new_state: LsmStorageState,
        edit: VersionEdit,
    ) -> Result<()> {
        manifest.append(&ManifestRecord::Edit(edit))?;
        *self.state.write().unwrap() = Arc::new(new_state);
        Ok(())
    }

    /// 取走当前状态的一份快照。
    ///
    /// 只在复制指针的一瞬间持有读锁；之后调用方在快照上慢慢查，不挡住别人。
    /// crate 内的测试也用它查看各层的文件。
    pub(crate) fn snapshot(&self) -> Arc<LsmStorageState> {
        let guard = self.state.read().unwrap();
        Arc::clone(&guard)
    }

    /// 查找一个 key；不存在或已被删除时返回 `None`。
    ///
    /// 从新到旧依次查找，遇到这个 key 的记录（值或墓碑）就停。查到 SST 时要读磁盘，
    /// 所以可能失败。
    pub fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.stats.add_get();
        let snapshot = self.snapshot();

        // 从新到旧：先查可写的表。
        if let Some(value) = snapshot.memtable.get(key) {
            return Ok(visible_value(value));
        }

        // 再查冻结的表，列表里新的在前。
        for table in &snapshot.imm_memtables {
            if let Some(value) = table.get(key) {
                return Ok(visible_value(value));
            }
        }

        // 再查 L0 的 SST，列表里新的在前。
        // 哈希值只和 key 有关，每个文件的 filter 都用同一个，循环之前算一次。
        let hash = key_hash(key);
        for sst in &snapshot.l0_sstables {
            if let Some(value) = self.get_from_sst(sst, key, hash)? {
                return Ok(visible_value(value));
            }
        }

        // 最后从上往下逐层查 L1、L2……上层的更新，先查到的就是最新的。
        // 每层的文件范围互不重叠，最多一个文件可能有这个 key。tiered 的各个 tier 也是这样，
        // 列表里新的在前。
        for level in &snapshot.levels {
            let sst_index = find_sst_index(level, key);
            if let Some(sst) = level.get(sst_index)
                && let Some(value) = self.get_from_sst(sst, key, hash)?
            {
                return Ok(visible_value(value));
            }
        }

        Ok(None)
    }

    /// 在一个 SST 里找 `key`；`hash` 是 `key_hash(key)`。
    ///
    /// 文件里有这个 key 时返回它的 value（墓碑是空的 value），没有时返回 `None`。
    /// 范围或 Bloom filter 能排除时一个块都不读。
    fn get_from_sst(&self, sst: &Arc<SsTable>, key: &[u8], hash: u32) -> Result<Option<Bytes>> {
        // 范围之外的文件一定没有它。
        if !sst.may_contain_key(key) {
            return Ok(None);
        }
        // filter 说一定没有。
        if !sst.bloom_may_contain(hash) {
            self.stats.add_tables_skipped_by_bloom(1);
            return Ok(None);
        }
        // 定位到第一条不小于 key 的记录；它的 key 恰好相等才算文件里有。
        self.stats.add_tables_probed(1);
        let iterator = SsTableIterator::new_and_seek_to_key(Arc::clone(sst), key)?;
        if iterator.is_valid() && iterator.key() == key {
            let value = Bytes::copy_from_slice(iterator.value());
            return Ok(Some(value));
        }
        Ok(None)
    }

    /// 按 key 从小到大扫描范围内的记录，已删除的 key 不出现。
    ///
    /// 游标建立在调用这一刻的状态快照上：之后发生的冻结不影响它，冻结之后
    /// 写入新表的 key 它看不到。但它看到的不是数据的快照：快照里那张可写的表
    /// 在被冻结之前仍在接收写入，排在游标之后的新 key 会被扫到。
    ///
    /// 建立游标时要读每个 SST 的第一个相关的块，所以可能失败。
    pub fn scan(&self, lower: Bound<&[u8]>, upper: Bound<&[u8]>) -> Result<ScanIterator> {
        let snapshot = self.snapshot();

        // 每一组里来源都从新到旧排列，归并时排在前面的胜出。
        // memtable 这一组：可写的表最新，放在最前；冻结的表在列表里本来就是新的在前。
        let mut memtable_iters = Vec::new();
        memtable_iters.push(MemTableIterator::new(
            Arc::clone(&snapshot.memtable),
            lower,
            upper,
        ));
        for imm_memtable in &snapshot.imm_memtables {
            memtable_iters.push(MemTableIterator::new(
                Arc::clone(imm_memtable),
                lower,
                upper,
            ));
        }

        // L0 这一组：列表里也是新的在前。SST 的游标只管下界，上界由最外层处理。
        let mut l0_iters = Vec::new();
        for sst in &snapshot.l0_sstables {
            // 与范围不相交的文件不建游标：建游标要读它的一个块。
            if !sst.overlaps_range(lower, upper) {
                continue;
            }
            l0_iters.push(sst_iterator_from(Arc::clone(sst), lower)?);
        }

        // L1 往下：每层只留下与范围相交的文件，串接起来，它们仍然按 key 排好、互不重叠。
        // 列表从 L1 开始，上层更新，排在前面。
        let mut level_iters: Vec<SstConcatIterator> = Vec::new();
        for level in &snapshot.levels {
            let level_sstables: Vec<Arc<SsTable>> = level
                .iter()
                .filter(|sst| sst.overlaps_range(lower, upper))
                .cloned()
                .collect();
            level_iters.push(concat_iterator_from(level_sstables, lower)?);
        }

        // 从新到旧：memtable 比 L0 新，L0 比 L1 往下的各层新，新的一侧放在两路归并的前一个位置。
        let memtable_and_l0 = TwoMergeIterator::new(
            MergeIterator::new(memtable_iters),
            MergeIterator::new(l0_iters),
        )?;
        let all = TwoMergeIterator::new(memtable_and_l0, MergeIterator::new(level_iters))?;
        LsmIterator::new(all, bound_to_owned(upper))
    }

    /// 写入一条记录，用默认的选项（不同步）。key 与 value 都不能为空：空 value 留给墓碑使用。
    ///
    /// 返回这次写入有没有冻结一张表。冻结了，就有一张表等着 flush。
    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<bool> {
        self.put_opt(key, value, WriteOptions::default())
    }

    /// 删除一个 key：写入一条墓碑，用默认的选项。返回值与 `put` 的含义相同。
    pub fn delete(&self, key: &[u8]) -> Result<bool> {
        self.delete_opt(key, WriteOptions::default())
    }

    /// 写入一条记录，选项由调用方给。就是只有一条的写批次，错误与返回值见 `write_batch_opt`。
    ///
    /// 不经过 `write_batch_opt`：那里要在堆上建一个 `Vec` 放换好的 key 与 value，
    /// 单条写入每次都付这一次分配，不写 WAL 时慢两成。
    pub fn put_opt(&self, key: &[u8], value: &[u8], options: WriteOptions) -> Result<bool> {
        assert!(!key.is_empty(), "key 不能为空");
        assert!(!value.is_empty(), "value 不能为空，空 value 表示删除");
        self.write(&[(key, value)], options)
    }

    /// 删除一个 key，选项由调用方给。
    pub fn delete_opt(&self, key: &[u8], options: WriteOptions) -> Result<bool> {
        assert!(!key.is_empty(), "key 不能为空");
        self.write(&[(key, b"")], options)
    }

    /// 写入一批记录，用默认的选项（不同步）。错误与返回值见 `write_batch_opt`。
    pub fn write_batch<T: AsRef<[u8]>>(&self, batch: &[WriteBatchRecord<T>]) -> Result<bool> {
        self.write_batch_opt(batch, WriteOptions::default())
    }

    /// 写入一批记录，选项由调用方给。返回这次写入有没有冻结一张表。
    ///
    /// 整批是 WAL 里的一条记录，崩溃之后要么全在、要么全不在；同一个 key 出现几次时，
    /// 后面的覆盖前面的。不保证别的线程读不到半批（要等有了序号）。
    ///
    /// 空的 key、`Put` 的空 value 会 panic，与 `put`、`delete` 相同。错误见 `write`。
    pub fn write_batch_opt<T: AsRef<[u8]>>(
        &self,
        batch: &[WriteBatchRecord<T>],
        options: WriteOptions,
    ) -> Result<bool> {
        let mut pairs: Vec<(&[u8], &[u8])> = Vec::with_capacity(batch.len());
        for record in batch {
            match record {
                WriteBatchRecord::Put(key, value) => {
                    let key = key.as_ref();
                    let value = value.as_ref();
                    assert!(!key.is_empty(), "key 不能为空");
                    assert!(!value.is_empty(), "value 不能为空，空 value 表示删除");
                    pairs.push((key, value));
                }
                WriteBatchRecord::Delete(key) => {
                    let key = key.as_ref();
                    assert!(!key.is_empty(), "key 不能为空");
                    pairs.push((key, b""));
                }
            }
        }
        self.write(&pairs, options)
    }

    /// 所有写入共用的步骤：把一批 key 与 value（value 为空是墓碑）写进可写的表。
    /// 返回这次写入有没有冻结一张表。
    ///
    /// - 有一个 key 超过 `MAX_KEY_LEN` 或 value 超过 `MAX_VALUE_LEN` 字节：
    ///   [`Error::InvalidArgument`]，整批什么都没有写。
    /// - 追加 WAL、同步或者冻结时建新的 WAL 失败：[`Error::Io`]。
    /// - 批次是空的：什么都不写；`sync` 为真时照样同步，之前完成的写入落盘之后再返回。
    ///
    /// 写入期间持有 `state` 的读锁：冻结要拿写锁，所以不会有表在写入途中被冻结，
    /// 追加 WAL 与插入的是同一张表，一批不会分到两张表里。表本身允许多个线程同时写入。
    fn write(&self, batch: &[(&[u8], &[u8])], options: WriteOptions) -> Result<bool> {
        for &(key, value) in batch {
            if key.len() > MAX_KEY_LEN {
                return Err(Error::InvalidArgument(format!(
                    "key 有 {} 字节，超过了上限 {MAX_KEY_LEN}",
                    key.len()
                )));
            }
            if value.len() > MAX_VALUE_LEN {
                return Err(Error::InvalidArgument(format!(
                    "value 有 {} 字节，超过了上限 {MAX_VALUE_LEN}",
                    value.len()
                )));
            }
        }
        if batch.is_empty() {
            if options.sync {
                self.sync()?;
            }
            return Ok(false);
        }
        let size_after_write;
        let memtable;
        let wal_end;
        {
            let guard = self.state.read().unwrap();
            memtable = Arc::clone(&guard.memtable);
            wal_end = memtable.put_batch(batch)?;
            size_after_write = memtable.approximate_size();
        }
        // 写入成功之后才计入：追加 WAL 失败时，这次写入没有被接受，文件里也没有多出这些字节。
        let user_bytes: usize = batch
            .iter()
            .map(|(key, value)| key.len() + value.len())
            .sum();
        self.stats.add_user_bytes_written(user_bytes as u64);
        if self.options.enable_wal {
            let wal_bytes = wal::encoded_len(batch);
            self.stats.add_wal_bytes_written(wal_bytes as u64);
        }
        // 同步要在读锁外：同步时 `snapshot` 还要拿一次读锁，同一个线程持着读锁再拿读锁，
        // 遇上排队的冻结（写锁）会死锁；而且同步要等几毫秒，持着读锁会让冻结一直等着。
        if options.sync {
            self.sync_after_write(&memtable, wal_end)?;
        }
        // 读锁已经放开：冻结要拿写锁，持着读锁去冻结会等自己，造成死锁。
        self.try_freeze(size_after_write)
    }

    /// 把还在内存里的每一张表（可写的与冻结的）的 WAL 同步到磁盘；没开 WAL 时什么都不做。
    ///
    /// 返回之后，调用之前完成的写入断电也不会丢。冻结的表也要同步：它们的 WAL 里可能还有
    /// 没同步过的写入，只同步可写的表，断电后会留下"新的写入在、更旧的却没了"。
    /// 没有新内容的文件同步起来很快。已经写成 SST 的表不在状态里，它的数据已经落盘。
    pub fn sync(&self) -> Result<()> {
        if self.options.enable_wal {
            let snapshot = self.snapshot();
            let mut fsyncs = 0;
            fsyncs += u64::from(snapshot.memtable.sync_wal()?);
            for memtable in &snapshot.imm_memtables {
                fsyncs += u64::from(memtable.sync_wal()?);
            }
            self.stats.add_wal_syncs(fsyncs);
        }
        Ok(())
    }

    /// 同步写入返回之前调用：让这次写入与它之前完成的全部写入落盘。
    ///
    /// 这次写入所在的表（`memtable`，写完之后可能已经被冻结）只同步到这次写入的末尾
    /// `wal_end`：排队期间别人的 fsync 已经带下去时不再做，并发的同步写入由此共用一次 fsync。
    /// 比它旧的冻结的表整个同步：里面可能还有更早完成、没同步过的写入；多半已经同步过，
    /// 不做 fsync。比它新的表里的写入都晚于这次写入，不用管。已经写成 SST 的表不在状态里。
    fn sync_after_write(&self, memtable: &MemTable, wal_end: u64) -> Result<()> {
        if !self.options.enable_wal {
            return Ok(());
        }
        let snapshot = self.snapshot();
        let mut fsyncs = 0;
        for older in &snapshot.imm_memtables {
            if older.id() < memtable.id() {
                fsyncs += u64::from(older.sync_wal()?);
            }
        }
        fsyncs += u64::from(memtable.sync_wal_to(wal_end)?);
        self.stats.add_wal_syncs(fsyncs);
        Ok(())
    }

    /// 可写的表到了上限就冻结它。返回这一次有没有冻结。
    ///
    /// 先在锁外用写入时看到的大小快速判断；到了上限再拿 `state_lock` 排队。
    /// 排队期间别的线程可能已经冻结过了，所以拿到锁之后要重新检查当前的表。
    fn try_freeze(&self, size_after_write: usize) -> Result<bool> {
        let limit = self.options.memtable_size_limit;
        if size_after_write < limit {
            return Ok(false);
        }

        let state_lock = self.state_lock.lock().unwrap();
        let current_size = self.snapshot().memtable.approximate_size();
        if current_size < limit {
            return Ok(false);
        }
        self.force_freeze_memtable(&state_lock)?;
        Ok(true)
    }

    /// 当前可写 memtable 的估算大小与首次写入时间，供全局额度挑选使用。
    pub(crate) fn active_memtable_info(&self) -> (usize, Option<Instant>) {
        let snapshot = self.snapshot();
        (
            snapshot.memtable.approximate_size(),
            snapshot.memtable.first_write_at(),
        )
    }

    /// 如果当前可写 memtable 非空就冻结它，返回本次是否真的冻结了一张表。
    ///
    /// 供全局 memtable 额度挑选调用：空表不白冻，也不会多发一次 flush 通知。
    pub(crate) fn freeze_if_nonempty(&self) -> Result<bool> {
        if self.snapshot().memtable.approximate_size() == 0 {
            return Ok(false);
        }
        let state_lock = self.state_lock.lock().unwrap();
        if self.snapshot().memtable.approximate_size() == 0 {
            return Ok(false);
        }
        self.force_freeze_memtable(&state_lock)?;
        Ok(true)
    }

    /// 不管可写的表有多大，现在就冻结它。表是空的也照样冻结：flush 遇到空表会直接丢掉。
    ///
    /// 开了 WAL 时要为新表建 WAL 文件，失败时返回错误，状态不变。
    pub fn freeze_memtable(&self) -> Result<()> {
        let state_lock = self.state_lock.lock().unwrap();
        self.force_freeze_memtable(&state_lock)
    }

    /// 把冻结的 memtable 一张一张写成 SST，直到一张不剩。
    ///
    /// 中途有一张写失败就停下并返回错误，那张表和它之后的表都留在冻结列表里。
    pub fn flush_all_imm_memtables(&self) -> Result<()> {
        // 每一圈都重新看列表：写文件的这段时间里可能又有表被冻结。
        while self.imm_memtable_count() > 0 {
            self.force_flush_next_imm_memtable()?;
        }
        Ok(())
    }

    /// 把最旧的一张冻结的 memtable 写成 SST，放进 L0；选用 tiered 策略时，它自己成为
    /// 最前面的一个新 tier。没有冻结的表时什么都不做。
    ///
    /// 写文件期间不挡住读写：先在锁外把文件写好、同步，最后只用一瞬间换状态。
    /// 换状态是一步完成的，读者要么看到"表还在、文件不在"，要么看到"表不在了、
    /// 文件在"，不会出现两边都没有的时刻。
    ///
    /// 写文件或追加 manifest 失败时返回错误，状态不变，那张表仍然留在冻结列表里。
    pub fn force_flush_next_imm_memtable(&self) -> Result<()> {
        self.flush_next()
            .map(|_| ())
            .map_err(|failure| failure.error)
    }

    /// 把最旧的一张冻结表落盘并提交状态。返回值表示这次是否向状态添加了新的 SST
    /// （无冻结表或空冻结表被直接丢弃时为 `false`）。
    pub(crate) fn flush_next(&self) -> std::result::Result<bool, FlushFailure> {
        // 同一时刻只做一次 flush：下面要先看"最旧的表是哪张"，最后再把它拿掉，
        // 这中间不能有另一次 flush 插进来。冻结不受影响，它只往列表的开头加。
        let _flush_lock = self.flush_lock.lock().unwrap();

        // 最旧的冻结表在列表的末尾；取完指针即释放旧快照，避免把整份旧状态握到 flush 结束。
        let Some(memtable) = self.snapshot().imm_memtables.last().cloned() else {
            return Ok(false);
        };

        // 写文件：墓碑照常写进去，更旧的 SST 里可能还有这个 key 的值，要靠它盖住。
        // 不限大小，一张表写成一个文件；表是空的时候不写，得到 None。
        let mut ssts = {
            let mut memtable_iter =
                MemTableIterator::new(Arc::clone(&memtable), Bound::Unbounded, Bound::Unbounded);
            self.write_ssts(&mut memtable_iter, usize::MAX, false)
                .map_err(|e| FlushStage::Prepare.failure(e))?
        };
        assert!(ssts.len() <= 1, "不限大小时最多写出一个文件");
        let sst = ssts.pop();
        let wrote_sst = sst.is_some();
        if let Some(sst) = &sst {
            self.stats.add_flush_bytes_written(sst.file_size());
            self.sync_dir()
                .map_err(|e| FlushStage::Prepare.failure(e))?;
        }

        // 换状态：复制一份，去掉末尾那张表，把新的 SST 放到 L0 的最前面（tiered 是放到
        // `levels` 的最前面），先记进 manifest，再换指针。
        // 与冻结一样先拿 `state_lock` 排队；状态只在这把锁里改变，拿到锁之后取的快照就是最新的。
        let mut manifest = self.state_lock.lock().unwrap();
        let mut new_state = self.snapshot().as_ref().clone();
        let removed = new_state.imm_memtables.pop();
        // 拿掉的必须就是刚才写成文件的那一张。
        assert!(
            removed.is_some_and(|removed| Arc::ptr_eq(&removed, &memtable)),
            "flush 期间冻结列表的末尾变了"
        );
        if !wrote_sst && !memtable.has_wal() {
            // 空表没有写出文件，也没有要作废的 WAL：文件列表没变，不用记进 manifest。
            *self.state.write().unwrap() = Arc::new(new_state);
            return Ok(false);
        }
        let placement = if self.options.compaction.flush_to_l0() {
            Placement::L0
        } else {
            Placement::Tier
        };
        // 其余情况都记一条，带上高水位。空表没有文件，但它的 WAL 也要作废，所以照样记。
        // Some(x) → [x]，None → []：有没有文件都走下面同一段。
        let added: Vec<Arc<SsTable>> = sst.into_iter().collect();
        let mut edit = self.version_edit(std::iter::empty(), &added, placement);
        let memtable_id = memtable.id();
        let has_wal = memtable.has_wal();
        edit.flushed_memtable_id = Some(memtable_id);
        for sst in added {
            if self.options.compaction.flush_to_l0() {
                new_state.l0_sstables.insert(0, sst);
            } else {
                new_state.levels.insert(0, vec![sst]);
            }
        }
        self.commit_state(&mut manifest, new_state, edit)
            .map_err(|e| FlushStage::Manifest.failure(e))?;
        drop(manifest);
        // 新状态已经发布且旧表已从状态摘除，先释放旧 memtable（归还全局总账），再去删 WAL。
        drop(memtable);

        // 先记高水位、后删文件：删之前崩溃，重启时它在高水位以下，同样被删掉；反过来的话，
        // 删了文件、高水位还没记下时崩溃，这张表的写入就丢了。
        if has_wal {
            std::fs::remove_file(wal_path(&self.path, memtable_id))
                .map_err(|e| FlushStage::Cleanup { wrote_sst }.failure(e))?;
        }
        Ok(wrote_sst)
    }

    /// 把游标从当前位置走到头，按顺序写成一个或多个 SST 文件，返回它们（按 key 排列）。
    ///
    /// flush 与 compaction 共用这一段：
    ///
    /// - 每个文件写到大约 `target_sst_size` 字节就封口，后面的记录写进下一个文件。
    ///   给 `usize::MAX` 就只写一个文件。游标按 key 有序，所以写出的文件按 key 排好、
    ///   范围互不重叠。
    /// - `drop_tombstones` 为真时墓碑不写进文件。只有输出是最底层、下面不可能再有
    ///   这个 key 的更旧版本时才可以这样做，否则被删除的值会复活。
    ///
    /// 一条要写的记录都没有时不写文件，返回空的列表。文件同步到磁盘，但目录的同步
    /// 与计数器由调用方负责。
    fn write_ssts(
        &self,
        iter: &mut impl StorageIterator,
        target_sst_size: usize,
        drop_tombstones: bool,
    ) -> Result<Vec<Arc<SsTable>>> {
        let mut ssts = Vec::new();
        let mut builder = SsTableBuilder::new(self.options.block_size);
        while iter.is_valid() {
            let key = iter.key();
            let value = iter.value();
            // 要丢掉的墓碑不写，其余照写。
            if !(drop_tombstones && value.is_empty()) {
                builder.add(key, value);
                // 写够了就封口，换一个新的构建器接着写。
                if builder.estimated_size() >= target_sst_size {
                    let new_builder = SsTableBuilder::new(self.options.block_size);
                    let full_builder = std::mem::replace(&mut builder, new_builder);
                    ssts.push(self.finish_sst(full_builder)?);
                }
            }
            iter.next()?;
        }
        // 最后一个文件没写满也要写出去；它是空的就不写。
        if !builder.is_empty() {
            ssts.push(self.finish_sst(builder)?);
        }
        Ok(ssts)
    }

    /// 给构建器分配一个文件编号，写成文件，接上块缓存与计数器。构建器至少要有一条记录。
    fn finish_sst(&self, builder: SsTableBuilder) -> Result<Arc<SsTable>> {
        let sst_id = self.allocate_sst_id();
        let block_cache = self.resources.block_cache();
        let sst = builder
            .build(sst_id, block_cache, &self.path_of_sst(sst_id))?
            .with_stats(Arc::clone(&self.stats));
        Ok(Arc::new(sst))
    }

    /// 把可写的表移进冻结列表，换上一张新的空表。
    ///
    /// 调用方必须持有 `state_lock`，参数就是持有它的凭证。
    ///
    /// 当前状态可能正被读者的快照引用，不能原地修改：复制一份，在副本上换表，
    /// 再用写锁把指针换成副本。新表在拿写锁之前就准备好，写锁只持有一瞬间。
    ///
    /// 开了 WAL 时，新表的 WAL 文件也在拿写锁之前建好（连同目录的同步）；建不成就返回错误，
    /// 状态不变。旧表的 WAL 不在这里同步，由 [`LsmStorage::sync`] 负责。
    pub fn force_freeze_memtable(&self, _state_lock: &MutexGuard<'_, Manifest>) -> Result<()> {
        let id = self.allocate_sst_id();
        let new_memtable = Arc::new(new_memtable(
            &self.path,
            id,
            self.options.enable_wal,
            Some(Arc::clone(self.resources.write_buffer())),
        )?);

        let mut guard = self.state.write().unwrap();
        let mut new_state = guard.as_ref().clone();
        let old_memtable = Arc::clone(&new_state.memtable);
        // 关键并发不变量：必须在持有 `state` 写锁期间划出旧表的可写账。
        // 所有写入都持有 `state` 读锁，因此在写锁内绝不会有在途写入再增加 `old_memtable` 的大小，
        // 此时读到的估算大小就是旧表的最终值，不会漂移。
        old_memtable.mark_frozen();
        // 冻结列表新的在前：刚冻结的这张最新。
        new_state.imm_memtables.insert(0, old_memtable);
        new_state.memtable = new_memtable;
        *guard = Arc::new(new_state);
        Ok(())
    }

    /// 供测试模拟 MANIFEST 已进入拒绝追加的状态，用来验证后台遇到 Manifest 失败后会停止。
    #[cfg(test)]
    pub(crate) fn fail_manifest_appends(&self) {
        self.state_lock.lock().unwrap().mark_append_failed();
    }
}

/// 编号为 `id` 的 SST 文件在目录 `dir` 里的路径，例如 `目录/00007.sst`。
fn sst_path(dir: &Path, id: usize) -> PathBuf {
    dir.join(format!("{id:05}.sst"))
}

/// 编号为 `id` 的 memtable 的 WAL 在目录 `dir` 里的路径，例如 `目录/00007.wal`。
fn wal_path(dir: &Path, id: usize) -> PathBuf {
    dir.join(format!("{id:05}.wal"))
}

/// 一张编号为 `id` 的空 memtable；`enable_wal` 时同时在 `dir` 里建好它的 WAL。
fn new_memtable(
    dir: &Path,
    id: usize,
    enable_wal: bool,
    write_buffer: Option<Arc<WriteBufferManager>>,
) -> Result<MemTable> {
    if enable_wal {
        MemTable::create_with_wal_with_buffer(id, &wal_path(dir, id), write_buffer)
    } else {
        Ok(MemTable::new_with_buffer(id, write_buffer))
    }
}

/// 按选项算出数据库的形状：分层的策略是 L0 加 `max_levels` 层，tiered 是一列 tier。
fn shape_of(options: &LsmStorageOptions) -> Shape {
    if options.compaction.flush_to_l0() {
        Shape::Levels {
            max_levels: options.max_levels,
        }
    } else {
        Shape::Tiers
    }
}

/// 打开目录 `dir` 里的 manifest，返回它和重放得到的文件列表。
///
/// - 没有 manifest：新建一个，写下第一条 [`ManifestRecord::Init`]。目录里却已经有 SST 时
///   返回 [`Error::Corruption`]：这些文件不是本引擎按 manifest 管理的，不能当作残留删掉。
/// - 有 manifest 但一条记录也没有（新建之后、第一条写完之前崩溃）：补上第一条，当作新的。
///   这时还不可能有任何 SST 被记下，目录里的 SST 都是残留。
/// - 否则重放；形状与 `shape` 不同时返回 [`Error::IncompatibleOptions`]。
fn open_manifest(dir: &Path, shape: Shape) -> Result<(Manifest, RecoveredLayout)> {
    let manifest_path = dir.join(MANIFEST_FILE_NAME);
    if !manifest_path.exists() {
        let existing = list_sst_ids(dir)?.len() + list_wal_ids(dir)?.len();
        if existing > 0 {
            return Err(Error::Corruption(format!(
                "{} 里有 {existing} 个 SST 或 WAL 文件，却没有 {MANIFEST_FILE_NAME}",
                dir.display()
            )));
        }
        let mut manifest = Manifest::create(&manifest_path)?;
        manifest.append(&ManifestRecord::Init(shape))?;
        return Ok((manifest, RecoveredLayout::new(shape)));
    }

    let (mut manifest, records) = Manifest::recover(&manifest_path)?;
    if records.is_empty() {
        manifest.append(&ManifestRecord::Init(shape))?;
        return Ok((manifest, RecoveredLayout::new(shape)));
    }
    let layout = replay(&records)?;
    if layout.shape != shape {
        return Err(Error::IncompatibleOptions(format!(
            "数据库的形状是 {:?}，选项要求的是 {shape:?}",
            layout.shape
        )));
    }
    Ok((manifest, layout))
}

/// 目录 `dir` 里全部 SST 文件的编号（文件名是"数字.sst"的），顺序不定。
fn list_sst_ids(dir: &Path) -> Result<Vec<usize>> {
    let mut ids = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let name = entry?.file_name();
        let name = name.to_string_lossy();
        let Some(stem) = name.strip_suffix(".sst") else {
            continue;
        };
        if let Ok(id) = stem.parse::<usize>() {
            ids.push(id);
        }
    }
    Ok(ids)
}

/// 删除目录 `dir` 里不在 `layout` 中的 SST 文件：崩溃时写了一半、还没记进 manifest 的
/// 新文件，或者 manifest 已经去掉、还没来得及删的旧文件。
///
/// manifest 里的编号不小于记下的下一个编号时返回 [`Error::Corruption`]：那样的编号以后
/// 还会分配出去，与已有的文件重名。
fn remove_unlisted_ssts(dir: &Path, layout: &RecoveredLayout) -> Result<()> {
    let listed: HashSet<usize> = layout
        .l0
        .iter()
        .chain(layout.levels.iter().flatten())
        .map(|meta| meta.id)
        .collect();
    if let Some(&too_large) = listed.iter().find(|&&id| id >= layout.next_sst_id) {
        return Err(Error::Corruption(format!(
            "manifest 里的 SST 编号 {too_large} 不小于下一个编号 {}",
            layout.next_sst_id
        )));
    }
    for id in list_sst_ids(dir)? {
        if !listed.contains(&id) {
            std::fs::remove_file(sst_path(dir, id))?;
        }
    }
    Ok(())
}

/// 目录里全部 WAL 文件的编号，没有顺序。名字不是"数字.wal"的文件不算。
fn list_wal_ids(dir: &Path) -> Result<Vec<usize>> {
    let mut ids = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let name = entry?.file_name();
        let name = name.to_string_lossy();
        let Some(stem) = name.strip_suffix(".wal") else {
            continue;
        };
        if let Ok(id) = stem.parse::<usize>() {
            ids.push(id);
        }
    }
    Ok(ids)
}

/// 重放目录里还有用的 WAL，返回重建的表，新的在前（编号大的在前）。
///
/// 编号不超过 `layout.flushed_memtable_id`（高水位）的 WAL 已经写成 SST：删掉，不重放，
/// 否则旧的值会盖住更新的 SST。其余的按编号从小到大逐个重放。
fn recover_memtables(
    dir: &Path,
    layout: &RecoveredLayout,
    write_buffer: Option<Arc<WriteBufferManager>>,
) -> Result<Vec<Arc<MemTable>>> {
    let mut memtables = Vec::new();
    let mut ids = list_wal_ids(dir)?;
    // 从旧到新重放；read_dir 给出的顺序没有保证。
    ids.sort();
    for id in ids {
        // 高水位以下的已经写成 SST：删掉，不重放，否则旧值会盖住更新的 SST。
        if layout
            .flushed_memtable_id
            .is_some_and(|high_water| id <= high_water)
        {
            std::fs::remove_file(wal_path(dir, id))?;
            continue;
        }
        memtables.push(Arc::new(MemTable::recover_from_wal_with_buffer(
            id,
            &wal_path(dir, id),
            write_buffer.clone(),
        )?));
    }
    // 冻结列表新的在前。
    memtables.reverse();
    Ok(memtables)
}

/// 在一个 SST 上建游标，指着范围下界之后的第一条记录。
fn sst_iterator_from(sst: Arc<SsTable>, lower: Bound<&[u8]>) -> Result<SsTableIterator> {
    // 三种情况各自直接建在该去的位置上。先建在第一条、再定位的话，
    // 每个 SST 会白读一次它的第一个块。
    match lower {
        Bound::Included(key) => SsTableIterator::new_and_seek_to_key(sst, key),
        Bound::Excluded(key) => {
            // 定位只有"大于等于"一种，不包含下界时多走一步跳过它本身。
            let mut iterator = SsTableIterator::new_and_seek_to_key(sst, key)?;
            if iterator.is_valid() && iterator.key() == key {
                iterator.next()?;
            }
            Ok(iterator)
        }
        Bound::Unbounded => SsTableIterator::new_and_seek_to_first(sst),
    }
}

/// 在一层按 key 排好的 SST 上建串接游标，指着范围下界之后的第一条记录。
fn concat_iterator_from(
    sstables: Vec<Arc<SsTable>>,
    lower: Bound<&[u8]>,
) -> Result<SstConcatIterator> {
    match lower {
        Bound::Included(key) => SstConcatIterator::create_and_seek_to_key(sstables, key),
        Bound::Excluded(key) => {
            let mut iterator = SstConcatIterator::create_and_seek_to_key(sstables, key)?;
            if iterator.is_valid() && iterator.key() == key {
                iterator.next()?;
            }
            Ok(iterator)
        }
        Bound::Unbounded => SstConcatIterator::create_and_seek_to_first(sstables),
    }
}

/// 读到的记录怎样呈现给调用方：空 value 是墓碑，表现为不存在。
fn visible_value(value: Bytes) -> Option<Bytes> {
    if value.is_empty() { None } else { Some(value) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iterators::vec_iterator::{collect_all, expected};
    use crate::test_util::{no_cache_resources, run_with_deadline, test_resources};
    use std::collections::BTreeMap;
    use std::thread;

    /// 扫描整个引擎，收集结果。
    pub(super) fn scan_all(storage: &LsmStorage) -> Vec<(String, String)> {
        let mut iter = storage.scan(Bound::Unbounded, Bound::Unbounded).unwrap();
        collect_all(&mut iter)
    }

    /// 测试用的引擎：开在一个临时目录里，目录随它一起清理。
    ///
    /// 实现了 `Deref`，所以可以直接当作 `LsmStorage` 用：`storage.put(…)`、`&storage`。
    pub(super) struct TestStorage {
        storage: LsmStorage,
        dir: tempfile::TempDir,
    }

    impl std::ops::Deref for TestStorage {
        type Target = LsmStorage;

        fn deref(&self) -> &LsmStorage {
            &self.storage
        }
    }

    impl TestStorage {
        /// 引擎所在的目录。
        fn dir(&self) -> &Path {
            self.dir.path()
        }

        /// 释放引擎，用同样的选项在同一个目录里重新打开，模拟一次没有 `close` 的重启（崩溃）：
        /// memtable 里没有写成 SST 的数据，开了 WAL 时从 WAL 重建，没开时就没有了。
        pub(super) fn reopen(self) -> TestStorage {
            let options = self.storage.options.clone();
            let resources = Arc::clone(&self.storage.resources);
            let TestStorage { storage, dir } = self;
            drop(storage);
            let storage = LsmStorage::open(dir.path(), options, resources).unwrap();
            TestStorage { storage, dir }
        }

        /// 目录里现有的 SST 文件名，按名字排序。
        pub(super) fn sst_file_names(&self) -> Vec<String> {
            let mut names: Vec<String> = std::fs::read_dir(self.dir())
                .unwrap()
                .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
                .filter(|name| name.ends_with(".sst"))
                .collect();
            names.sort();
            names
        }
    }

    /// 编号为 `id` 的 SST 的文件名，例如 `00007.sst`。
    pub(super) fn sst_file_name(id: usize) -> String {
        format!("{id:05}.sst")
    }

    /// 状态里各处的文件编号：L0（新的在前），以及 L1 往下各层（或各个 tier）。
    pub(super) fn state_ids(storage: &LsmStorage) -> (Vec<usize>, Vec<Vec<usize>>) {
        let snapshot = storage.snapshot();
        let ids_of =
            |ssts: &[Arc<SsTable>]| -> Vec<usize> { ssts.iter().map(|sst| sst.id()).collect() };
        let l0 = ids_of(&snapshot.l0_sstables);
        let levels = snapshot.levels.iter().map(|level| ids_of(level)).collect();
        (l0, levels)
    }

    /// 状态里各处文件的元数据：L0（新的在前），以及 L1 往下各层（或各个 tier）。
    pub(super) fn state_metas(storage: &LsmStorage) -> (Vec<FileMeta>, Vec<Vec<FileMeta>>) {
        let snapshot = storage.snapshot();
        let metas_of = |ssts: &[Arc<SsTable>]| -> Vec<FileMeta> {
            ssts.iter().map(|sst| sst.meta()).collect()
        };
        let l0 = metas_of(&snapshot.l0_sstables);
        let levels = snapshot
            .levels
            .iter()
            .map(|level| metas_of(level))
            .collect();
        (l0, levels)
    }

    /// 读出目录里的 manifest 并重放，检查得到的文件列表与引擎现在的状态相同：每个文件的
    /// 元数据都要一样，不只是编号。
    ///
    /// L0 与 tier 的顺序要一样；分层时 manifest 不记层内的顺序，各层按编号排好再比。
    pub(super) fn assert_manifest_matches_state(storage: &TestStorage) {
        let path = storage.dir().join(MANIFEST_FILE_NAME);
        let (_, records) = Manifest::recover(&path).unwrap();
        let layout = replay(&records).unwrap();
        let (l0, mut levels) = state_metas(storage);
        let mut manifest_levels = layout.levels.clone();
        if storage.options.compaction.flush_to_l0() {
            for level in levels.iter_mut().chain(manifest_levels.iter_mut()) {
                level.sort_by_key(|meta| meta.id);
            }
        }
        assert_eq!(layout.shape, shape_of(&storage.options));
        assert_eq!(layout.l0, l0, "manifest 里的 L0 与状态不同");
        assert_eq!(manifest_levels, levels, "manifest 里的各层与状态不同");
    }

    fn open_with_limit(memtable_size_limit: usize) -> TestStorage {
        open_with_options(LsmStorageOptions {
            memtable_size_limit,
            // 块给得很小，让测试里的 SST 也有好几个块。
            block_size: 64,
            target_sst_size: 1024,
            max_levels: 3,
            compaction: CompactionOptions::NoCompaction,
            enable_wal: false,
        })
    }

    /// 用给定的选项在一个新的临时目录里打开引擎，用一份 1 MB 块缓存的共享资源。
    pub(super) fn open_with_options(options: LsmStorageOptions) -> TestStorage {
        open_with_resources(options, test_resources())
    }

    /// 与 `open_with_options` 相同，共享资源由调用方给出。
    pub(super) fn open_with_resources(
        options: LsmStorageOptions,
        resources: Arc<SharedResources>,
    ) -> TestStorage {
        let dir = tempfile::tempdir().unwrap();
        let storage = LsmStorage::open(dir.path(), options, resources).unwrap();
        TestStorage { storage, dir }
    }

    /// 上限大到测试里不会触发自动冻结。
    pub(super) fn open_without_auto_freeze() -> TestStorage {
        open_with_limit(usize::MAX)
    }

    fn freeze(storage: &LsmStorage) {
        storage.freeze_memtable().unwrap();
    }

    // ---------- 写入、删除与读取 ----------

    // 空的引擎里什么都查不到。
    #[test]
    fn write_nothing_then_get_returns_none() {
        let storage = open_without_auto_freeze();

        assert_eq!(storage.get(b"a").unwrap(), None);
    }

    // 写入之后能读到；没写过的 key 读不到。
    #[test]
    fn write_put_then_get_returns_value() {
        let storage = open_without_auto_freeze();

        storage.put(b"a", b"1").unwrap();

        assert_eq!(storage.get(b"a").unwrap(), Some(Bytes::from_static(b"1")));
        assert_eq!(storage.get(b"b").unwrap(), None);
    }

    // 删除之后读不到：引擎把墓碑解释成"不存在"，而不是返回空值。
    #[test]
    fn write_delete_hides_value() {
        let storage = open_without_auto_freeze();

        storage.put(b"a", b"1").unwrap();
        storage.delete(b"a").unwrap();

        assert_eq!(storage.get(b"a").unwrap(), None);
    }

    // 删除之后再写入，读到的是新值。
    #[test]
    fn write_put_after_delete_is_visible() {
        let storage = open_without_auto_freeze();

        storage.put(b"a", b"1").unwrap();
        storage.delete(b"a").unwrap();
        storage.put(b"a", b"2").unwrap();

        assert_eq!(storage.get(b"a").unwrap(), Some(Bytes::from_static(b"2")));
    }

    // 空 value 留给墓碑，put 拒绝它。
    #[test]
    #[should_panic(expected = "value 不能为空")]
    fn write_put_rejects_empty_value() {
        let storage = open_without_auto_freeze();

        storage.put(b"a", b"").unwrap();
    }

    // ---------- 冻结 ----------

    // 冻结后：原来的表进了冻结列表，可写的是一张新的空表。
    #[test]
    fn freeze_moves_memtable_to_frozen_list() {
        let storage = open_without_auto_freeze();
        storage.put(b"a", b"1").unwrap();

        freeze(&storage);

        let state = storage.snapshot();
        assert_eq!(state.imm_memtables.len(), 1);
        assert_eq!(storage.imm_memtable_count(), 1);
        assert_eq!(state.memtable.approximate_size(), 0);
        assert_eq!(
            state.imm_memtables[0].get(b"a"),
            Some(Bytes::from_static(b"1"))
        );
    }

    // memtable 的字节数把可写的表与冻结的表都算上；冻结不改变总数，flush 之后才减少。
    #[test]
    fn memtable_bytes_counts_mutable_and_frozen_tables() {
        let storage = open_without_auto_freeze();
        assert_eq!(storage.memtable_bytes(), 0);

        storage.put(b"a", b"1").unwrap();
        freeze(&storage);
        storage.put(b"bb", b"22").unwrap();

        assert_eq!(storage.memtable_bytes(), 2 + 4);

        storage.flush_all_imm_memtables().unwrap();

        assert_eq!(storage.memtable_bytes(), 4);
    }

    // 冻结不丢数据：冻结前写入的 key 之后照样读得到。
    #[test]
    fn freeze_keeps_data_readable() {
        let storage = open_without_auto_freeze();
        storage.put(b"a", b"1").unwrap();

        freeze(&storage);
        storage.put(b"b", b"2").unwrap();

        assert_eq!(storage.get(b"a").unwrap(), Some(Bytes::from_static(b"1")));
        assert_eq!(storage.get(b"b").unwrap(), Some(Bytes::from_static(b"2")));
    }

    // 可写的表里的值盖住冻结表里的旧值。
    #[test]
    fn freeze_newer_value_wins_over_frozen_value() {
        let storage = open_without_auto_freeze();
        storage.put(b"a", b"old").unwrap();

        freeze(&storage);
        storage.put(b"a", b"new").unwrap();

        assert_eq!(storage.get(b"a").unwrap(), Some(Bytes::from_static(b"new")));
    }

    // 两张冻结表里都有同一个 key 时，读到较新那张里的值：列表必须新的在前。
    #[test]
    fn freeze_newer_frozen_table_wins_over_older_one() {
        let storage = open_without_auto_freeze();
        storage.put(b"a", b"1").unwrap();
        freeze(&storage);
        storage.put(b"a", b"2").unwrap();
        freeze(&storage);

        assert_eq!(storage.snapshot().imm_memtables.len(), 2);
        assert_eq!(storage.get(b"a").unwrap(), Some(Bytes::from_static(b"2")));
    }

    // 较新的表里的墓碑挡住较旧的表里的值：读到墓碑就停，不能继续往旧表里找。
    #[test]
    fn freeze_tombstone_hides_value_in_older_table() {
        let storage = open_without_auto_freeze();
        storage.put(b"a", b"1").unwrap();
        freeze(&storage);
        storage.delete(b"a").unwrap();

        assert_eq!(storage.get(b"a").unwrap(), None);

        freeze(&storage);

        assert_eq!(storage.get(b"a").unwrap(), None);
    }

    // 冻结之前取走的快照不受冻结影响：它看到的仍是当时的结构。
    #[test]
    fn freeze_does_not_change_earlier_snapshot() {
        let storage = open_without_auto_freeze();
        storage.put(b"a", b"1").unwrap();
        let before = storage.snapshot();

        freeze(&storage);
        storage.put(b"b", b"2").unwrap();

        assert_eq!(before.imm_memtables.len(), 0);
        assert_eq!(before.memtable.get(b"a"), Some(Bytes::from_static(b"1")));
        assert_eq!(before.memtable.get(b"b"), None);
    }

    // ---------- 写满自动冻结 ----------

    // 没到上限不冻结。
    #[test]
    fn auto_freeze_does_not_happen_below_limit() {
        let storage = open_with_limit(1000);

        storage.put(b"a", b"1").unwrap();
        storage.put(b"b", b"2").unwrap();

        assert_eq!(storage.snapshot().imm_memtables.len(), 0);
    }

    // 写到上限后自动冻结，之后的写入进新表，所有数据都读得到。
    #[test]
    fn auto_freeze_happens_at_limit() {
        // 每条记录 2 字节，上限 4 字节：每写两条冻结一次。
        let storage = open_with_limit(4);

        storage.put(b"a", b"1").unwrap();
        assert_eq!(storage.snapshot().imm_memtables.len(), 0);
        storage.put(b"b", b"2").unwrap();
        assert_eq!(storage.snapshot().imm_memtables.len(), 1);
        storage.put(b"c", b"3").unwrap();
        storage.put(b"d", b"4").unwrap();
        assert_eq!(storage.snapshot().imm_memtables.len(), 2);

        for (key, value) in [(b"a", b"1"), (b"b", b"2"), (b"c", b"3"), (b"d", b"4")] {
            assert_eq!(
                storage.get(key).unwrap(),
                Some(Bytes::copy_from_slice(value))
            );
        }
    }

    // 多个线程同时写并触发冻结：数据一条不丢；每张冻结的表都确实到过上限，
    // 没有哪张几乎空的表因为重复冻结而被冻结。
    #[test]
    fn auto_freeze_under_concurrent_writes() {
        let limit = 256;
        let storage = open_with_limit(limit);
        let threads = 8;
        let puts_per_thread = 2000;

        thread::scope(|scope| {
            for thread_id in 0..threads {
                let storage = &storage;
                scope.spawn(move || {
                    for i in 0..puts_per_thread {
                        let key = format!("t{thread_id}-{i:05}");
                        storage.put(key.as_bytes(), b"v").unwrap();
                    }
                });
            }
        });

        for thread_id in 0..threads {
            for i in 0..puts_per_thread {
                let key = format!("t{thread_id}-{i:05}");
                assert_eq!(
                    storage.get(key.as_bytes()).unwrap(),
                    Some(Bytes::from_static(b"v"))
                );
            }
        }

        let state = storage.snapshot();
        assert!(!state.imm_memtables.is_empty());
        for table in &state.imm_memtables {
            assert!(table.approximate_size() >= limit);
        }
    }

    // ---------- 范围扫描 ----------

    // 空的引擎扫不出任何东西。
    #[test]
    fn scan_on_empty_storage_yields_nothing() {
        let storage = open_without_auto_freeze();

        assert_eq!(scan_all(&storage), expected(&[]));
    }

    // 记录分散在可写的表和两张冻结的表里，扫描把它们合成一个按 key 有序的结果。
    #[test]
    fn scan_merges_all_memtables_in_key_order() {
        let storage = open_without_auto_freeze();
        storage.put(b"e", b"5").unwrap();
        storage.put(b"b", b"2").unwrap();
        freeze(&storage);
        storage.put(b"d", b"4").unwrap();
        storage.put(b"a", b"1").unwrap();
        freeze(&storage);
        storage.put(b"c", b"3").unwrap();

        assert_eq!(
            scan_all(&storage),
            expected(&[("a", "1"), ("b", "2"), ("c", "3"), ("d", "4"), ("e", "5")])
        );
    }

    // 同一个 key 在几张表里都有：扫描给出最新那张表里的值，而且只给一次。
    #[test]
    fn scan_returns_newest_value_for_each_key() {
        let storage = open_without_auto_freeze();
        storage.put(b"a", b"oldest").unwrap();
        storage.put(b"b", b"oldest").unwrap();
        freeze(&storage);
        storage.put(b"a", b"middle").unwrap();
        freeze(&storage);
        storage.put(b"a", b"newest").unwrap();

        assert_eq!(
            scan_all(&storage),
            expected(&[("a", "newest"), ("b", "oldest")])
        );
    }

    // 已删除的 key 不出现，即使更旧的表里还留着它的值。
    #[test]
    fn scan_hides_deleted_keys() {
        let storage = open_without_auto_freeze();
        storage.put(b"a", b"1").unwrap();
        storage.put(b"b", b"2").unwrap();
        storage.put(b"c", b"3").unwrap();
        freeze(&storage);
        storage.delete(b"b").unwrap();

        assert_eq!(scan_all(&storage), expected(&[("a", "1"), ("c", "3")]));

        freeze(&storage);

        assert_eq!(scan_all(&storage), expected(&[("a", "1"), ("c", "3")]));
    }

    // 删除之后又写入的 key 重新出现，值是新写入的。
    #[test]
    fn scan_shows_key_written_again_after_delete() {
        let storage = open_without_auto_freeze();
        storage.put(b"a", b"1").unwrap();
        freeze(&storage);
        storage.delete(b"a").unwrap();
        freeze(&storage);
        storage.put(b"a", b"2").unwrap();

        assert_eq!(scan_all(&storage), expected(&[("a", "2")]));
    }

    // 范围的上下界对每一张表都生效。
    #[test]
    fn scan_respects_bounds_across_memtables() {
        let storage = open_without_auto_freeze();
        storage.put(b"a", b"1").unwrap();
        storage.put(b"c", b"3").unwrap();
        freeze(&storage);
        storage.put(b"b", b"2").unwrap();
        storage.put(b"d", b"4").unwrap();

        let mut iter = storage
            .scan(Bound::Included(b"b"), Bound::Excluded(b"d"))
            .unwrap();
        let b_to_d = collect_all(&mut iter);
        let mut iter = storage
            .scan(Bound::Excluded(b"b"), Bound::Included(b"d"))
            .unwrap();
        let after_b_through_d = collect_all(&mut iter);

        assert_eq!(b_to_d, expected(&[("b", "2"), ("c", "3")]));
        assert_eq!(after_b_through_d, expected(&[("c", "3"), ("d", "4")]));
    }

    // 游标建立在创建时的状态快照上：之后冻结、再写进新表的 key，这个游标看不到；
    // 快照里原有的记录照样扫得出来。
    #[test]
    fn scan_is_not_affected_by_later_freeze() {
        let storage = open_without_auto_freeze();
        storage.put(b"a", b"1").unwrap();
        storage.put(b"c", b"3").unwrap();
        let mut iter = storage.scan(Bound::Unbounded, Bound::Unbounded).unwrap();

        freeze(&storage);
        storage.put(b"b", b"2").unwrap();
        storage.put(b"z", b"26").unwrap();

        assert_eq!(collect_all(&mut iter), expected(&[("a", "1"), ("c", "3")]));
        assert_eq!(
            scan_all(&storage),
            expected(&[("a", "1"), ("b", "2"), ("c", "3"), ("z", "26")])
        );
    }

    // 随机执行写入、删除、冻结，每一步之后引擎的全表扫描与点查都和一张普通的有序表一致。
    #[test]
    fn scan_and_get_match_reference_model_under_random_operations() {
        let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut random = |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };

        for _round in 0..20 {
            let storage = open_without_auto_freeze();
            let mut model: BTreeMap<String, String> = BTreeMap::new();

            for step in 0..200 {
                let key = format!("k{:02}", random(20));
                match random(10) {
                    0 => freeze(&storage),
                    1..=3 => {
                        storage.delete(key.as_bytes()).unwrap();
                        model.remove(&key);
                    }
                    _ => {
                        let value = format!("v{step}");
                        storage.put(key.as_bytes(), value.as_bytes()).unwrap();
                        model.insert(key.clone(), value);
                    }
                }

                let from_model: Vec<(String, String)> =
                    model.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                assert_eq!(scan_all(&storage), from_model);

                let got = storage.get(key.as_bytes()).unwrap();
                let got = got.map(|value| String::from_utf8_lossy(&value).into_owned());
                assert_eq!(got, model.get(&key).cloned());
            }
        }
    }

    // ---------- 读路径：SST ----------

    /// 把一串记录写成一个 SST 文件，放到 L0 的最前面（它成为最新的 SST）。
    /// 记录必须已经按 key 从小到大排好。空字符串的 value 是墓碑。
    pub(super) fn add_l0_sst(
        storage: &LsmStorage,
        dir: &tempfile::TempDir,
        id: usize,
        pairs: &[(&str, &str)],
    ) {
        let path = dir.path().join(format!("{id:05}.sst"));
        // 块的目标大小给得很小，让一个文件里有好几个块。
        let mut builder = crate::table::SsTableBuilder::new(32);
        for (key, value) in pairs {
            builder.add(key.as_bytes(), value.as_bytes());
        }
        let block_cache = storage.resources.block_cache();
        let sst = builder.build(id, block_cache, &path).unwrap();
        let sst = Arc::new(sst.with_stats(Arc::clone(&storage.stats)));

        let _state_lock = storage.state_lock.lock().unwrap();
        let mut guard = storage.state.write().unwrap();
        let mut new_state = guard.as_ref().clone();
        new_state.l0_sstables.insert(0, sst);
        *guard = Arc::new(new_state);
    }

    pub(super) fn get_str(storage: &LsmStorage, key: &str) -> Option<String> {
        storage
            .get(key.as_bytes())
            .unwrap()
            .map(|value| String::from_utf8_lossy(&value).into_owned())
    }

    /// 扫描一个范围，收集结果。
    fn scan_range(
        storage: &LsmStorage,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
    ) -> Vec<(String, String)> {
        let mut iter = storage.scan(lower, upper).unwrap();
        collect_all(&mut iter)
    }

    // 只在 SST 里的 key 查得到；SST 里没有的 key 查不到，包括落在两条记录之间的。
    #[test]
    fn get_finds_keys_in_sst() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        add_l0_sst(&storage, &dir, 1, &[("a", "1"), ("c", "3"), ("e", "5")]);

        assert_eq!(get_str(&storage, "a"), Some("1".to_string()));
        assert_eq!(get_str(&storage, "c"), Some("3".to_string()));
        assert_eq!(get_str(&storage, "e"), Some("5".to_string()));
        assert_eq!(get_str(&storage, "b"), None);
        assert_eq!(get_str(&storage, "A"), None);
        assert_eq!(get_str(&storage, "z"), None);
    }

    // 同一个 key 在 memtable 和 SST 里都有：memtable 更新，以它为准。
    #[test]
    fn get_prefers_memtable_over_sst() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        add_l0_sst(&storage, &dir, 1, &[("a", "old"), ("b", "2")]);
        storage.put(b"a", b"new").unwrap();

        assert_eq!(get_str(&storage, "a"), Some("new".to_string()));
        assert_eq!(get_str(&storage, "b"), Some("2".to_string()));
    }

    // 冻结的 memtable 也比 SST 新。
    #[test]
    fn get_prefers_frozen_memtable_over_sst() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        add_l0_sst(&storage, &dir, 1, &[("a", "old")]);
        storage.put(b"a", b"frozen").unwrap();
        freeze(&storage);

        assert_eq!(get_str(&storage, "a"), Some("frozen".to_string()));
    }

    // 同一个 key 在两个 SST 里都有：后放进 L0 的那个更新，以它为准。
    #[test]
    fn get_prefers_newer_sst() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        add_l0_sst(&storage, &dir, 1, &[("a", "old"), ("b", "only-in-old")]);
        add_l0_sst(&storage, &dir, 2, &[("a", "new"), ("c", "only-in-new")]);

        assert_eq!(get_str(&storage, "a"), Some("new".to_string()));
        assert_eq!(get_str(&storage, "b"), Some("only-in-old".to_string()));
        assert_eq!(get_str(&storage, "c"), Some("only-in-new".to_string()));
    }

    // memtable 里的墓碑盖住 SST 里的值：查不到，不会接着去 SST 里找出旧值。
    #[test]
    fn get_tombstone_in_memtable_hides_sst_value() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        add_l0_sst(&storage, &dir, 1, &[("a", "1")]);
        storage.delete(b"a").unwrap();

        assert_eq!(get_str(&storage, "a"), None);
    }

    // 较新的 SST 里的墓碑盖住较旧的 SST 里的值。
    #[test]
    fn get_tombstone_in_newer_sst_hides_older_value() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        add_l0_sst(&storage, &dir, 1, &[("a", "1"), ("b", "2")]);
        add_l0_sst(&storage, &dir, 2, &[("a", "")]);

        assert_eq!(get_str(&storage, "a"), None);
        assert_eq!(get_str(&storage, "b"), Some("2".to_string()));
    }

    // 较旧的 SST 里是墓碑、较新的 SST 里又写了值：查到的是新值。
    #[test]
    fn get_value_in_newer_sst_overrides_older_tombstone() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        add_l0_sst(&storage, &dir, 1, &[("a", "")]);
        add_l0_sst(&storage, &dir, 2, &[("a", "back")]);

        assert_eq!(get_str(&storage, "a"), Some("back".to_string()));
    }

    // 扫描把 memtable、冻结的表和几个 SST 里的记录合成一个有序的结果。
    #[test]
    fn scan_merges_memtables_and_ssts() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        add_l0_sst(&storage, &dir, 1, &[("a", "sst1"), ("d", "sst1")]);
        add_l0_sst(&storage, &dir, 2, &[("b", "sst2"), ("f", "sst2")]);
        storage.put(b"c", b"imm").unwrap();
        freeze(&storage);
        storage.put(b"e", b"mem").unwrap();

        let result = scan_range(&storage, Bound::Unbounded, Bound::Unbounded);

        assert_eq!(
            result,
            expected(&[
                ("a", "sst1"),
                ("b", "sst2"),
                ("c", "imm"),
                ("d", "sst1"),
                ("e", "mem"),
                ("f", "sst2"),
            ])
        );
    }

    // 同一个 key 出现在多个来源里：只出现一次，是最新来源里的值；被删除的不出现。
    #[test]
    fn scan_takes_newest_version_across_sources() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        add_l0_sst(
            &storage,
            &dir,
            1,
            &[("a", "sst1"), ("b", "sst1"), ("c", "sst1"), ("d", "sst1")],
        );
        add_l0_sst(&storage, &dir, 2, &[("b", "sst2"), ("c", "")]);
        storage.put(b"a", b"mem").unwrap();
        storage.delete(b"d").unwrap();

        let result = scan_range(&storage, Bound::Unbounded, Bound::Unbounded);

        assert_eq!(result, expected(&[("a", "mem"), ("b", "sst2")]));
    }

    // 下界对 SST 里的记录同样生效：包含、不包含、下界不存在三种情况。
    #[test]
    fn scan_lower_bound_applies_to_ssts() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        add_l0_sst(&storage, &dir, 1, &[("a", "1"), ("c", "3"), ("e", "5")]);

        let from_c = scan_range(&storage, Bound::Included(b"c"), Bound::Unbounded);
        let after_c = scan_range(&storage, Bound::Excluded(b"c"), Bound::Unbounded);
        let from_b = scan_range(&storage, Bound::Included(b"b"), Bound::Unbounded);
        let after_b = scan_range(&storage, Bound::Excluded(b"b"), Bound::Unbounded);

        assert_eq!(from_c, expected(&[("c", "3"), ("e", "5")]));
        assert_eq!(after_c, expected(&[("e", "5")]));
        assert_eq!(from_b, expected(&[("c", "3"), ("e", "5")]));
        assert_eq!(after_b, expected(&[("c", "3"), ("e", "5")]));
    }

    // 上界对 SST 里的记录同样生效：SST 的游标自己不会停，由最外层在上界处停下。
    #[test]
    fn scan_upper_bound_applies_to_ssts() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        add_l0_sst(&storage, &dir, 1, &[("a", "1"), ("c", "3"), ("e", "5")]);

        let before_c = scan_range(&storage, Bound::Unbounded, Bound::Excluded(b"c"));
        let up_to_c = scan_range(&storage, Bound::Unbounded, Bound::Included(b"c"));
        let before_d = scan_range(&storage, Bound::Unbounded, Bound::Excluded(b"d"));

        assert_eq!(before_c, expected(&[("a", "1")]));
        assert_eq!(up_to_c, expected(&[("a", "1"), ("c", "3")]));
        assert_eq!(before_d, expected(&[("a", "1"), ("c", "3")]));
    }

    // 范围两头都有界，数据分在 memtable 和 SST 里。
    #[test]
    fn scan_bounded_range_over_memtable_and_sst() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        add_l0_sst(
            &storage,
            &dir,
            1,
            &[("a", "1"), ("c", "3"), ("e", "5"), ("g", "7")],
        );
        storage.put(b"b", b"2").unwrap();
        storage.put(b"d", b"4").unwrap();
        storage.put(b"f", b"6").unwrap();

        let result = scan_range(&storage, Bound::Included(b"b"), Bound::Excluded(b"f"));

        assert_eq!(
            result,
            expected(&[("b", "2"), ("c", "3"), ("d", "4"), ("e", "5")])
        );
    }

    // 随机生成三个 SST、一张冻结的表和一张可写的表，对照有序表这个参考模型：
    // 每个 key 的点查结果、若干随机范围的扫描结果都要一致。
    #[test]
    fn get_and_scan_match_reference_model_with_ssts() {
        let mut seed: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut next_random = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        let key_of = |number: u64| format!("key-{number:03}");

        for round in 0..20 {
            let dir = tempfile::tempdir().unwrap();
            let storage = open_without_auto_freeze();
            // 模型：key → 最新的 value，空字符串表示已删除。从旧到新依次覆盖。
            let mut model: BTreeMap<String, String> = BTreeMap::new();

            // 三个 SST，id 小的更旧。
            for sst_id in 1..=3 {
                let mut records: BTreeMap<String, String> = BTreeMap::new();
                for _ in 0..(5 + next_random() % 30) {
                    let key = key_of(next_random() % 60);
                    let value = if next_random() % 4 == 0 {
                        String::new()
                    } else {
                        format!("sst{sst_id}-{}", next_random() % 1000)
                    };
                    records.insert(key, value);
                }
                let pairs: Vec<(&str, &str)> = records
                    .iter()
                    .map(|(key, value)| (key.as_str(), value.as_str()))
                    .collect();
                add_l0_sst(&storage, &dir, sst_id, &pairs);
                model.extend(records);
            }

            // 然后是两批写入，中间冻结一次：先写的进冻结的表，后写的进可写的表。
            for batch in 0..2 {
                for _ in 0..(next_random() % 25) {
                    let key = key_of(next_random() % 60);
                    if next_random() % 4 == 0 {
                        storage.delete(key.as_bytes()).unwrap();
                        model.insert(key, String::new());
                    } else {
                        let value = format!("mem{batch}-{}", next_random() % 1000);
                        storage.put(key.as_bytes(), value.as_bytes()).unwrap();
                        model.insert(key, value);
                    }
                }
                if batch == 0 {
                    freeze(&storage);
                }
            }

            // 点查：每个可能的 key。
            for number in 0..60 {
                let key = key_of(number);
                let expected_value = model.get(&key).filter(|value| !value.is_empty()).cloned();
                assert_eq!(
                    get_str(&storage, &key),
                    expected_value,
                    "第 {round} 轮，点查 {key}"
                );
            }

            // 扫描：全表，加上若干随机的范围。
            let visible: Vec<(String, String)> = model
                .iter()
                .filter(|(_key, value)| !value.is_empty())
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect();
            assert_eq!(
                scan_range(&storage, Bound::Unbounded, Bound::Unbounded),
                visible,
                "第 {round} 轮，全表扫描"
            );
            for _ in 0..10 {
                let low = key_of(next_random() % 60);
                let high = key_of(next_random() % 60);
                let lower_included = next_random() % 2 == 0;
                let upper_included = next_random() % 2 == 0;
                let lower = if lower_included {
                    Bound::Included(low.as_bytes())
                } else {
                    Bound::Excluded(low.as_bytes())
                };
                let upper = if upper_included {
                    Bound::Included(high.as_bytes())
                } else {
                    Bound::Excluded(high.as_bytes())
                };
                let expected_in_range: Vec<(String, String)> = visible
                    .iter()
                    .filter(|(key, _value)| {
                        let above_lower = if lower_included {
                            *key >= low
                        } else {
                            *key > low
                        };
                        let below_upper = if upper_included {
                            *key <= high
                        } else {
                            *key < high
                        };
                        above_lower && below_upper
                    })
                    .cloned()
                    .collect();
                assert_eq!(
                    scan_range(&storage, lower, upper),
                    expected_in_range,
                    "第 {round} 轮，扫描 {low} 到 {high}（下界包含 {lower_included}，上界包含 {upper_included}）"
                );
            }
        }
    }

    // ---------- 读路径：L1 往下的各层 ----------

    /// 把几组记录各写成一个 SST，按给出的顺序整层换成第 `level` 层（1 是 L1）。
    /// 每组记录必须已经按 key 排好，组与组之间按 key 从小到大、范围互不重叠。
    /// 空字符串的 value 是墓碑。
    pub(super) fn set_level_ssts(
        storage: &LsmStorage,
        dir: &tempfile::TempDir,
        level: usize,
        files: &[(usize, &[(&str, &str)])],
    ) {
        let mut sstables = Vec::new();
        for (id, pairs) in files {
            let path = dir.path().join(format!("{id:05}.sst"));
            let mut builder = crate::table::SsTableBuilder::new(32);
            for (key, value) in pairs.iter() {
                builder.add(key.as_bytes(), value.as_bytes());
            }
            let block_cache = storage.resources.block_cache();
            let sst = builder.build(*id, block_cache, &path).unwrap();
            sstables.push(Arc::new(sst.with_stats(Arc::clone(&storage.stats))));
        }

        let _state_lock = storage.state_lock.lock().unwrap();
        let mut guard = storage.state.write().unwrap();
        let mut new_state = guard.as_ref().clone();
        new_state.levels[level - 1] = sstables;
        *guard = Arc::new(new_state);
    }

    /// 三个 L1 文件：[a, c]、[e, g]、[i, k]，文件之间留着空隙。
    fn set_three_l1_ssts(storage: &LsmStorage, dir: &tempfile::TempDir) {
        set_level_ssts(
            storage,
            dir,
            1,
            &[
                (1, &[("a", "1"), ("b", "2"), ("c", "3")]),
                (2, &[("e", "5"), ("f", "6"), ("g", "7")]),
                (3, &[("i", "9"), ("k", "11")]),
            ],
        );
    }

    // L1 里每个文件的 key 都查得到；落在文件里的空隙、文件之间、两端之外的都查不到。
    #[test]
    fn get_finds_keys_in_l1() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        set_three_l1_ssts(&storage, &dir);

        for (key, value) in [
            ("a", "1"),
            ("c", "3"),
            ("e", "5"),
            ("g", "7"),
            ("i", "9"),
            ("k", "11"),
        ] {
            assert_eq!(get_str(&storage, key), Some(value.to_string()), "{key}");
        }
        for key in ["0", "bb", "d", "h", "j", "z"] {
            assert_eq!(get_str(&storage, key), None, "{key}");
        }
    }

    // L1 的点查最多进入一个文件：范围互不重叠，按 key 直接找到那一个。
    #[test]
    fn get_probes_at_most_one_l1_file() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        set_three_l1_ssts(&storage, &dir);

        assert_eq!(get_str(&storage, "k"), Some("11".to_string()));
        assert_eq!(storage.stats().tables_probed, 1);

        // 落在文件之间的空隙里：找到的那个文件范围也不覆盖它，一个文件都不进入。
        assert_eq!(get_str(&storage, "h"), None);
        assert_eq!(storage.stats().tables_probed, 1);
    }

    // 同一个 key 在 L0 和 L1 都有：L0 的更新，胜出。
    #[test]
    fn get_prefers_l0_over_l1() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        set_three_l1_ssts(&storage, &dir);
        add_l0_sst(&storage, &dir, 10, &[("b", "new"), ("f", "new")]);

        assert_eq!(get_str(&storage, "b"), Some("new".to_string()));
        assert_eq!(get_str(&storage, "f"), Some("new".to_string()));
        assert_eq!(get_str(&storage, "a"), Some("1".to_string()));
    }

    // L0 里的墓碑盖住 L1 里的值；memtable 里的值盖住 L1 里的值。
    #[test]
    fn get_newer_tombstone_and_memtable_hide_l1() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        set_three_l1_ssts(&storage, &dir);
        add_l0_sst(&storage, &dir, 10, &[("e", "")]);
        storage.put(b"i", b"mem").unwrap();

        assert_eq!(get_str(&storage, "e"), None);
        assert_eq!(get_str(&storage, "i"), Some("mem".to_string()));
    }

    // L1 里的墓碑照样表现为不存在。
    #[test]
    fn get_l1_tombstone_reads_as_missing() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        set_level_ssts(&storage, &dir, 1, &[(1, &[("a", "1"), ("b", "")])]);

        assert_eq!(get_str(&storage, "b"), None);
    }

    // 扫描把 memtable、L0、L1 按 key 交错归并，同一个 key 取最新的，墓碑不出现。
    #[test]
    fn scan_merges_l0_and_l1_by_key() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        set_three_l1_ssts(&storage, &dir);
        add_l0_sst(
            &storage,
            &dir,
            10,
            &[("b", "new"), ("d", "4"), ("g", ""), ("x", "24")],
        );
        storage.put(b"h", b"8").unwrap();

        assert_eq!(
            scan_all(&storage),
            expected(&[
                ("a", "1"),
                ("b", "new"),
                ("c", "3"),
                ("d", "4"),
                ("e", "5"),
                ("f", "6"),
                ("h", "8"),
                ("i", "9"),
                ("k", "11"),
                ("x", "24"),
            ])
        );
    }

    // 扫描的两端落在 L1 的文件中间、文件之间，包含与不包含两种下界。
    #[test]
    fn scan_respects_bounds_in_l1() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        set_three_l1_ssts(&storage, &dir);

        assert_eq!(
            scan_range(&storage, Bound::Included(b"b"), Bound::Excluded(b"f")),
            expected(&[("b", "2"), ("c", "3"), ("e", "5")])
        );
        assert_eq!(
            scan_range(&storage, Bound::Excluded(b"c"), Bound::Included(b"i")),
            expected(&[("e", "5"), ("f", "6"), ("g", "7"), ("i", "9")])
        );
        assert_eq!(
            scan_range(&storage, Bound::Included(b"d"), Bound::Included(b"h")),
            expected(&[("e", "5"), ("f", "6"), ("g", "7")])
        );
        assert_eq!(
            scan_range(&storage, Bound::Excluded(b"k"), Bound::Unbounded),
            expected(&[])
        );
    }

    // 扫描范围之外的 L1 文件一个块都不读。
    #[test]
    fn scan_skips_l1_files_outside_the_range() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        set_three_l1_ssts(&storage, &dir);

        let collected = scan_range(&storage, Bound::Included(b"e"), Bound::Included(b"g"));

        assert_eq!(collected, expected(&[("e", "5"), ("f", "6"), ("g", "7")]));
        assert_eq!(storage.stats().blocks_read, 1);
    }

    /// 每一层都有数据，同一个 key 在几层里有不同的版本：
    ///
    /// - L3：[a, c]、[m, n]，值都是 "L3"
    /// - L2：[b, d]，另有一个文件只有 n 的墓碑
    /// - L1：[c, d]，c 是墓碑
    /// - L0：[e, m]
    /// - memtable：a
    ///
    /// 读到的应当是：a=mem、b=L2、d=L1、e=L0、m=L0；c 被 L1 的墓碑删掉，n 被 L2 的墓碑删掉。
    fn set_ssts_in_every_level(storage: &LsmStorage, dir: &tempfile::TempDir) {
        set_level_ssts(
            storage,
            dir,
            3,
            &[
                (101, &[("a", "L3"), ("b", "L3"), ("c", "L3")]),
                (102, &[("m", "L3"), ("n", "L3")]),
            ],
        );
        set_level_ssts(
            storage,
            dir,
            2,
            &[(103, &[("b", "L2"), ("d", "L2")]), (104, &[("n", "")])],
        );
        set_level_ssts(storage, dir, 1, &[(105, &[("c", ""), ("d", "L1")])]);
        add_l0_sst(storage, dir, 110, &[("e", "L0"), ("m", "L0")]);
        storage.put(b"a", b"mem").unwrap();
    }

    // 每一层的 key 都查得到；同一个 key 在几层里都有时，上层的胜出；上层的墓碑盖住下层的值。
    #[test]
    fn get_reads_every_level_and_upper_levels_win() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        set_ssts_in_every_level(&storage, &dir);

        assert_eq!(get_str(&storage, "a"), Some("mem".to_string()));
        assert_eq!(get_str(&storage, "b"), Some("L2".to_string()));
        assert_eq!(get_str(&storage, "c"), None);
        assert_eq!(get_str(&storage, "d"), Some("L1".to_string()));
        assert_eq!(get_str(&storage, "e"), Some("L0".to_string()));
        assert_eq!(get_str(&storage, "m"), Some("L0".to_string()));
        assert_eq!(get_str(&storage, "n"), None);
        assert_eq!(get_str(&storage, "z"), None);
    }

    // 在某一层查到了就停，不再进入下面的层。
    #[test]
    fn get_stops_at_the_first_level_that_has_the_key() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        set_ssts_in_every_level(&storage, &dir);

        // d 在 L1 就查到了，L2 里那个范围覆盖 d 的文件不再进入。
        assert_eq!(get_str(&storage, "d"), Some("L1".to_string()));
        assert_eq!(storage.stats().tables_probed, 1);
    }

    // 中间有空的层：跳过它，照样查到下面的层。
    #[test]
    fn get_and_scan_skip_empty_levels() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        set_level_ssts(&storage, &dir, 1, &[(101, &[("a", "L1")])]);
        set_level_ssts(&storage, &dir, 3, &[(102, &[("a", "L3"), ("b", "L3")])]);

        assert_eq!(get_str(&storage, "a"), Some("L1".to_string()));
        assert_eq!(get_str(&storage, "b"), Some("L3".to_string()));
        assert_eq!(scan_all(&storage), expected(&[("a", "L1"), ("b", "L3")]));
    }

    // 扫描把 memtable、L0 与各层按 key 交错归并：同一个 key 取最上面一层的，墓碑不出现。
    #[test]
    fn scan_merges_every_level_and_upper_levels_win() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        set_ssts_in_every_level(&storage, &dir);

        assert_eq!(
            scan_all(&storage),
            expected(&[
                ("a", "mem"),
                ("b", "L2"),
                ("d", "L1"),
                ("e", "L0"),
                ("m", "L0"),
            ])
        );
    }

    // 扫描的两端落在各层文件的中间：包含与不包含两种下界都对。
    #[test]
    fn scan_respects_bounds_across_levels() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        set_ssts_in_every_level(&storage, &dir);

        assert_eq!(
            scan_range(&storage, Bound::Excluded(b"b"), Bound::Included(b"m")),
            expected(&[("d", "L1"), ("e", "L0"), ("m", "L0")])
        );
        assert_eq!(
            scan_range(&storage, Bound::Included(b"c"), Bound::Excluded(b"e")),
            expected(&[("d", "L1")])
        );
        assert_eq!(
            scan_range(&storage, Bound::Included(b"n"), Bound::Unbounded),
            expected(&[])
        );
    }

    // 每一层里与扫描范围不相交的文件都不读：范围只碰到每层的一个文件，一共只读 3 个块。
    #[test]
    fn scan_skips_files_outside_the_range_in_every_level() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        set_level_ssts(
            &storage,
            &dir,
            1,
            &[
                (101, &[("a", "L1"), ("b", "L1")]),
                (102, &[("e", "L1"), ("f", "L1")]),
                (103, &[("x", "L1"), ("y", "L1")]),
            ],
        );
        set_level_ssts(
            &storage,
            &dir,
            2,
            &[
                (104, &[("a", "L2"), ("c", "L2")]),
                (105, &[("e", "L2"), ("g", "L2")]),
                (106, &[("w", "L2"), ("z", "L2")]),
            ],
        );
        set_level_ssts(
            &storage,
            &dir,
            3,
            &[
                (107, &[("b", "L3"), ("d", "L3")]),
                (108, &[("f", "L3"), ("h", "L3")]),
                (109, &[("v", "L3"), ("y", "L3")]),
            ],
        );

        let collected = scan_range(&storage, Bound::Included(b"e"), Bound::Included(b"g"));

        assert_eq!(
            collected,
            expected(&[("e", "L1"), ("f", "L1"), ("g", "L2")])
        );
        assert_eq!(storage.stats().blocks_read, 3);
    }

    // 只有提交前 I/O 失败允许重做；清理失败要继续处理后续表，MANIFEST 失败要停。
    #[test]
    fn r02_flush_error_action() {
        for (stage, action, committed_sst) in [
            (FlushStage::Prepare, FlushAction::Retry, false),
            (FlushStage::Manifest, FlushAction::Stop, false),
            (
                FlushStage::Cleanup { wrote_sst: true },
                FlushAction::Continue,
                true,
            ),
            (
                FlushStage::Cleanup { wrote_sst: false },
                FlushAction::Continue,
                false,
            ),
        ] {
            let failure = stage.failure(std::io::Error::other("I/O"));
            assert_eq!(failure.action(), action);
            assert_eq!(failure.committed_sst(), committed_sst);
        }
        assert_eq!(
            FlushStage::Prepare
                .failure(Error::Corruption("损坏".into()))
                .action(),
            FlushAction::Stop
        );
    }

    // flush_next 准确报告是否提交了新 SST：无表与空表为 false，非空表为 true，删旧 WAL 失败时照样保留标记。
    #[test]
    fn flush_next_reports_whether_an_sst_was_committed() {
        let options = LsmStorageOptions {
            memtable_size_limit: usize::MAX,
            block_size: 64,
            target_sst_size: 1024,
            max_levels: 3,
            compaction: CompactionOptions::NoCompaction,
            enable_wal: true,
        };
        let storage = open_with_options(options);
        assert!(!storage.flush_next().unwrap());

        // 空表（有 WAL）：提交高水位但不写 SST。
        freeze(&storage);
        assert!(!storage.flush_next().unwrap());

        // 非空表：写出 SST 并提交。
        put_and_freeze(&storage, &[("a", "1")]);
        assert!(storage.flush_next().unwrap());

        // 提前删掉旧 WAL，触发 Cleanup 失败：状态已提交且标记为写出了新 SST。
        put_and_freeze(&storage, &[("b", "2")]);
        let wal_id = storage.snapshot().imm_memtables.last().unwrap().id();
        std::fs::remove_file(wal_path(storage.dir(), wal_id)).unwrap();
        let failure = storage.flush_next().unwrap_err();
        assert_eq!(failure.stage, FlushStage::Cleanup { wrote_sst: true });
        assert!(failure.committed_sst());
        assert_eq!(storage.l0_sstable_count(), 2);
    }

    // ---------- 写路径：flush ----------

    /// 写入几条记录，然后冻结。
    fn put_and_freeze(storage: &LsmStorage, pairs: &[(&str, &str)]) {
        for (key, value) in pairs {
            if value.is_empty() {
                storage.delete(key.as_bytes()).unwrap();
            } else {
                storage.put(key.as_bytes(), value.as_bytes()).unwrap();
            }
        }
        freeze(storage);
    }

    /// 读出一个 SST 里的全部记录，墓碑也在内。
    fn records_in_sst(sst: &Arc<SsTable>) -> Vec<(String, String)> {
        let mut iter = SsTableIterator::new_and_seek_to_first(Arc::clone(sst)).unwrap();
        collect_all(&mut iter)
    }

    // 打开引擎时目录不存在就创建。
    #[test]
    fn open_creates_the_directory() {
        let parent = tempfile::tempdir().unwrap();
        let path = parent.path().join("新目录").join("db");
        let options = LsmStorageOptions {
            memtable_size_limit: 1024,
            block_size: 64,
            target_sst_size: 1024,
            max_levels: 3,
            compaction: CompactionOptions::NoCompaction,
            enable_wal: false,
        };

        let _storage = LsmStorage::open(&path, options, test_resources()).unwrap();

        assert!(path.is_dir());
    }

    // flush 把最旧的那张冻结表写成 SST 放进 L0：冻结的表少一张，L0 多一个文件，
    // 文件里正是那张表的记录。
    #[test]
    fn flush_moves_oldest_frozen_memtable_to_l0() {
        let storage = open_without_auto_freeze();
        put_and_freeze(&storage, &[("a", "1"), ("b", "2")]);
        put_and_freeze(&storage, &[("c", "3")]);
        assert_eq!(storage.imm_memtable_count(), 2);

        storage.force_flush_next_imm_memtable().unwrap();

        assert_eq!(storage.imm_memtable_count(), 1);
        assert_eq!(storage.l0_sstable_count(), 1);
        let state = storage.snapshot();
        assert_eq!(
            records_in_sst(&state.l0_sstables[0]),
            expected(&[("a", "1"), ("b", "2")])
        );
        // 留下的是较新的那张表。
        assert_eq!(
            state.imm_memtables[0].get(b"c"),
            Some(Bytes::from_static(b"3"))
        );
    }

    // flush 前后读到的内容不变：点查、扫描都一样。
    #[test]
    fn flush_keeps_data_readable() {
        let storage = open_without_auto_freeze();
        put_and_freeze(&storage, &[("a", "1"), ("c", "3")]);
        put_and_freeze(&storage, &[("b", "2")]);
        storage.put(b"d", b"4").unwrap();
        let before = scan_all(&storage);

        storage.force_flush_next_imm_memtable().unwrap();

        assert_eq!(scan_all(&storage), before);
        assert_eq!(get_str(&storage, "a"), Some("1".to_string()));
        assert_eq!(get_str(&storage, "b"), Some("2".to_string()));
        assert_eq!(get_str(&storage, "c"), Some("3".to_string()));
        assert_eq!(get_str(&storage, "d"), Some("4".to_string()));
        assert_eq!(get_str(&storage, "e"), None);
    }

    // 每次 flush 在目录里写出一个新文件，文件名是递增的编号；L0 里新的在前。
    #[test]
    fn flush_writes_files_named_by_increasing_ids() {
        let storage = open_without_auto_freeze();
        put_and_freeze(&storage, &[("a", "1")]);
        put_and_freeze(&storage, &[("b", "2")]);
        assert_eq!(storage.sst_file_names(), Vec::<String>::new());

        storage.force_flush_next_imm_memtable().unwrap();
        let first = state_ids(&storage).0;
        assert_eq!(first.len(), 1);
        assert_eq!(storage.sst_file_names(), vec![sst_file_name(first[0])]);

        storage.force_flush_next_imm_memtable().unwrap();
        let ids = state_ids(&storage).0;
        assert_eq!(ids.len(), 2);
        assert_eq!(ids[1], first[0]);
        assert!(ids[0] > ids[1]);
        assert_eq!(
            storage.sst_file_names(),
            vec![sst_file_name(ids[1]), sst_file_name(ids[0])]
        );

        let state = storage.snapshot();
        // 先冻结的先 flush：编号小的文件里是 "a"，编号大的文件里是 "b"。
        assert_eq!(
            records_in_sst(&state.l0_sstables[1]),
            expected(&[("a", "1")])
        );
        assert_eq!(
            records_in_sst(&state.l0_sstables[0]),
            expected(&[("b", "2")])
        );
    }

    // 没有冻结的表时，flush 什么都不做，也不报错。
    #[test]
    fn flush_without_frozen_memtable_does_nothing() {
        let storage = open_without_auto_freeze();
        storage.put(b"a", b"1").unwrap();

        storage.force_flush_next_imm_memtable().unwrap();

        assert_eq!(storage.imm_memtable_count(), 0);
        assert_eq!(storage.l0_sstable_count(), 0);
        assert_eq!(storage.sst_file_names(), Vec::<String>::new());
        assert_eq!(get_str(&storage, "a"), Some("1".to_string()));
    }

    // 冻结的表是空的：把它从列表里拿掉，但不写文件。
    #[test]
    fn flush_drops_empty_frozen_memtable_without_writing_a_file() {
        let storage = open_without_auto_freeze();
        freeze(&storage);
        assert_eq!(storage.imm_memtable_count(), 1);

        storage.force_flush_next_imm_memtable().unwrap();

        assert_eq!(storage.imm_memtable_count(), 0);
        assert_eq!(storage.l0_sstable_count(), 0);
        assert_eq!(storage.sst_file_names(), Vec::<String>::new());
    }

    // 墓碑要写进 SST：它得继续盖住更旧的 SST 里的值。
    #[test]
    fn flush_writes_tombstones() {
        let storage = open_without_auto_freeze();
        put_and_freeze(&storage, &[("a", "1"), ("b", "2")]);
        storage.force_flush_next_imm_memtable().unwrap();
        put_and_freeze(&storage, &[("a", "")]);

        storage.force_flush_next_imm_memtable().unwrap();

        // 两个 SST：新的那个里是 "a" 的墓碑。
        let state = storage.snapshot();
        assert_eq!(
            records_in_sst(&state.l0_sstables[0]),
            expected(&[("a", "")])
        );
        // 读的时候 "a" 已经不存在，旧文件里的值没有复活。
        assert_eq!(get_str(&storage, "a"), None);
        assert_eq!(scan_all(&storage), expected(&[("b", "2")]));
    }

    // 同一个 key 先后落进两个 SST：读到的是后 flush 的那个里的值。
    #[test]
    fn flush_keeps_newer_value_winning_across_ssts() {
        let storage = open_without_auto_freeze();
        put_and_freeze(&storage, &[("a", "old"), ("b", "keep")]);
        put_and_freeze(&storage, &[("a", "new")]);

        storage.force_flush_next_imm_memtable().unwrap();
        storage.force_flush_next_imm_memtable().unwrap();

        assert_eq!(storage.imm_memtable_count(), 0);
        assert_eq!(get_str(&storage, "a"), Some("new".to_string()));
        assert_eq!(scan_all(&storage), expected(&[("a", "new"), ("b", "keep")]));
    }

    // flush 之后继续写入、冻结、再 flush，各处的数据合在一起仍然正确。
    #[test]
    fn flush_then_keep_writing() {
        let storage = open_without_auto_freeze();
        put_and_freeze(&storage, &[("a", "1"), ("b", "2")]);
        storage.force_flush_next_imm_memtable().unwrap();
        storage.put(b"b", b"22").unwrap();
        storage.put(b"c", b"3").unwrap();
        freeze(&storage);
        storage.delete(b"a").unwrap();

        assert_eq!(scan_all(&storage), expected(&[("b", "22"), ("c", "3")]));

        storage.force_flush_next_imm_memtable().unwrap();

        assert_eq!(scan_all(&storage), expected(&[("b", "22"), ("c", "3")]));
        assert_eq!(storage.l0_sstable_count(), 2);
    }

    // flush 之前就建好的扫描游标不受影响：它手里的那张表还在，照样走完。
    #[test]
    fn flush_does_not_disturb_an_open_scan() {
        let storage = open_without_auto_freeze();
        put_and_freeze(&storage, &[("a", "1"), ("b", "2"), ("c", "3")]);
        let mut iter = storage.scan(Bound::Unbounded, Bound::Unbounded).unwrap();
        assert_eq!(iter.key(), b"a");

        storage.force_flush_next_imm_memtable().unwrap();
        assert_eq!(storage.imm_memtable_count(), 0);

        assert_eq!(
            collect_all(&mut iter),
            expected(&[("a", "1"), ("b", "2"), ("c", "3")])
        );
    }

    // 写文件失败（目录被删掉了）：flush 返回读写错误，状态不变，数据仍然读得到。
    #[test]
    fn flush_reports_io_error_and_keeps_state() {
        let storage = open_without_auto_freeze();
        put_and_freeze(&storage, &[("a", "1")]);
        std::fs::remove_dir_all(storage.dir()).unwrap();

        let result = storage.force_flush_next_imm_memtable();

        assert!(matches!(result, Err(crate::error::Error::Io(_))));
        assert_eq!(storage.imm_memtable_count(), 1);
        assert_eq!(storage.l0_sstable_count(), 0);
        assert_eq!(get_str(&storage, "a"), Some("1".to_string()));
    }

    // 记录很多、块很小：一张表 flush 成的 SST 有很多个块，读回来一条不少。
    #[test]
    fn flush_large_memtable_into_many_blocks() {
        let storage = open_without_auto_freeze();
        let mut model = Vec::new();
        for i in 0..500 {
            let key = format!("key-{i:04}");
            let value = format!("value-{i:04}");
            storage.put(key.as_bytes(), value.as_bytes()).unwrap();
            model.push((key, value));
        }
        freeze(&storage);

        storage.force_flush_next_imm_memtable().unwrap();

        let state = storage.snapshot();
        assert!(state.l0_sstables[0].block_count() > 50);
        assert_eq!(scan_all(&storage), model);
    }

    // 随机的写入、删除、冻结、flush 混在一起，每一步之后的点查与最后的扫描
    // 都与有序表这个参考模型一致。
    #[test]
    fn flush_matches_reference_model_under_random_operations() {
        let mut seed: u64 = 0xD1B5_4A32_D192_ED03;
        let mut next_random = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };

        for round in 0..20 {
            let storage = open_without_auto_freeze();
            let mut model: BTreeMap<String, String> = BTreeMap::new();

            for step in 0..300 {
                let key = format!("key-{:02}", next_random() % 40);
                match next_random() % 20 {
                    0..=11 => {
                        let value = format!("v{step}");
                        storage.put(key.as_bytes(), value.as_bytes()).unwrap();
                        model.insert(key.clone(), value);
                    }
                    12..=15 => {
                        storage.delete(key.as_bytes()).unwrap();
                        model.remove(&key);
                    }
                    16..=17 => freeze(&storage),
                    _ => storage.force_flush_next_imm_memtable().unwrap(),
                }

                assert_eq!(
                    get_str(&storage, &key),
                    model.get(&key).cloned(),
                    "第 {round} 轮第 {step} 步，点查 {key}"
                );
            }

            let expected_records: Vec<(String, String)> = model.into_iter().collect();
            assert_eq!(
                scan_all(&storage),
                expected_records,
                "第 {round} 轮，全表扫描"
            );
        }
    }

    // 几个线程不停写入（上限很小，频繁自动冻结），另一个线程不停 flush：
    // 全部结束并把剩下的表都 flush 掉之后，每一条写入都读得到。
    #[test]
    fn flush_concurrently_with_writes() {
        let storage = open_with_limit(256);
        let writers = 4;
        let puts_per_writer = 500;
        let done = std::sync::atomic::AtomicBool::new(false);

        thread::scope(|scope| {
            let storage = &storage;
            let done = &done;
            let flusher = scope.spawn(move || {
                while !done.load(Ordering::SeqCst) {
                    storage.force_flush_next_imm_memtable().unwrap();
                }
            });

            let mut handles = Vec::new();
            for writer in 0..writers {
                handles.push(scope.spawn(move || {
                    for i in 0..puts_per_writer {
                        let key = format!("w{writer}-{i:04}");
                        storage.put(key.as_bytes(), b"v").unwrap();
                        // 写完立刻读：不管它此刻在表里还是已经在文件里，都读得到。
                        assert_eq!(get_str(storage, &key), Some("v".to_string()));
                    }
                }));
            }
            // 先等所有线程结束、让 flush 的线程停下，再检查有没有线程出错。
            // 顺序不能反：写入的线程出错时如果直接在这里 panic，`done` 就永远
            // 不会被置位，flush 的线程会一直转下去，测试卡死而看不到报错。
            let writer_results: Vec<_> = handles.into_iter().map(|handle| handle.join()).collect();
            done.store(true, Ordering::SeqCst);
            let flusher_result = flusher.join();
            for result in writer_results {
                result.expect("写入的线程出错了，看上面的报错");
            }
            flusher_result.expect("flush 的线程出错了，看上面的报错");
        });

        // 把剩下的冻结表都 flush 掉。每次 flush 应当让冻结的表少一张；
        // 次数设了上限，flush 如果没有把表拿掉，这里会失败而不是永远转下去。
        let frozen_before = storage.imm_memtable_count();
        for _ in 0..frozen_before {
            storage.force_flush_next_imm_memtable().unwrap();
        }
        assert_eq!(
            storage.imm_memtable_count(),
            0,
            "flush 之后冻结的表没有减少"
        );
        assert!(storage.l0_sstable_count() > 1);
        for writer in 0..writers {
            for i in 0..puts_per_writer {
                let key = format!("w{writer}-{i:04}");
                assert_eq!(get_str(&storage, &key), Some("v".to_string()));
            }
        }
        assert_eq!(scan_all(&storage).len(), writers * puts_per_writer);
    }

    // ---------- 游标写成 SST：write_ssts ----------

    /// 在一个新引擎上把记录交给 `write_ssts`，返回引擎和写出的文件。
    ///
    /// 放在另一个线程里、设了时限：循环里漏了让游标前进时，测试报"卡住"而不是停在那里。
    fn write_strs(
        pairs: &[(&str, &str)],
        target_sst_size: usize,
        drop_tombstones: bool,
    ) -> (TestStorage, Vec<Arc<SsTable>>) {
        let storage = open_without_auto_freeze();
        let records: Vec<(Bytes, Bytes)> = pairs
            .iter()
            .map(|(key, value)| {
                (
                    Bytes::copy_from_slice(key.as_bytes()),
                    Bytes::copy_from_slice(value.as_bytes()),
                )
            })
            .collect();
        run_with_deadline("write_ssts", move || {
            let mut iter = crate::iterators::vec_iterator::VecIterator::new(records);
            let ssts = storage
                .write_ssts(&mut iter, target_sst_size, drop_tombstones)
                .unwrap();
            (storage, ssts)
        })
    }

    /// 一组按 key 排好、互不重叠的 SST 里的全部记录，墓碑原样给出。
    fn records_of(ssts: &[Arc<SsTable>]) -> Vec<(String, String)> {
        let mut iter = SstConcatIterator::create_and_seek_to_first(ssts.to_vec()).unwrap();
        collect_all(&mut iter)
    }

    // 游标里一条记录都没有：不写文件。
    #[test]
    fn write_ssts_writes_nothing_for_empty_input() {
        let (storage, ssts) = write_strs(&[], usize::MAX, false);

        assert!(ssts.is_empty());
        assert!(storage.sst_file_names().is_empty());
    }

    // 不限大小：全部记录写进一个文件，墓碑照常写。
    #[test]
    fn write_ssts_without_limit_writes_one_file_with_tombstones() {
        let pairs = [("a", "1"), ("b", ""), ("c", "3")];

        let (_storage, ssts) = write_strs(&pairs, usize::MAX, false);

        assert_eq!(ssts.len(), 1);
        assert_eq!(records_of(&ssts), expected(&pairs));
    }

    // 要求丢掉墓碑时，墓碑不写进文件，其余记录照写。
    #[test]
    fn write_ssts_drops_tombstones_when_asked() {
        let (_storage, ssts) = write_strs(&[("a", "1"), ("b", ""), ("c", "3")], usize::MAX, true);

        assert_eq!(records_of(&ssts), expected(&[("a", "1"), ("c", "3")]));
    }

    // 只有墓碑、又要求丢掉墓碑：一条要写的都没有，不写文件。
    #[test]
    fn write_ssts_writes_nothing_when_only_dropped_tombstones() {
        let (storage, ssts) = write_strs(&[("a", ""), ("b", "")], usize::MAX, true);

        assert!(ssts.is_empty());
        assert!(storage.sst_file_names().is_empty());
    }

    // 写到目标大小就换文件：除最后一个外每个文件都不小于目标大小，文件按 key 排好、
    // 互不重叠，合起来正好是全部记录。
    #[test]
    fn write_ssts_splits_at_target_size() {
        let keys: Vec<String> = (0..100).map(|i| format!("key-{i:03}")).collect();
        let pairs: Vec<(&str, &str)> = keys.iter().map(|key| (key.as_str(), "value")).collect();

        let (storage, ssts) = write_strs(&pairs, 300, false);

        assert!(ssts.len() > 1);
        for sst in &ssts[..ssts.len() - 1] {
            assert!(sst.file_size() >= 300, "文件只有 {} 字节", sst.file_size());
        }
        for pair in ssts.windows(2) {
            assert!(pair[0].last_key() < pair[1].first_key());
        }
        assert_eq!(records_of(&ssts), expected(&pairs));
        assert_eq!(storage.sst_file_names().len(), ssts.len());
    }

    // 目标大小小到一条记录就超过：每条记录独占一个文件。
    #[test]
    fn write_ssts_tiny_target_puts_each_record_in_its_own_file() {
        let pairs = [("a", "1"), ("b", "2"), ("c", "3")];

        let (_storage, ssts) = write_strs(&pairs, 1, false);

        assert_eq!(ssts.len(), 3);
        assert_eq!(records_of(&ssts), expected(&pairs));
    }

    // 刚换了新文件、后面只剩要丢掉的墓碑：不写出空文件。
    #[test]
    fn write_ssts_does_not_write_empty_file_after_split() {
        let (_storage, ssts) = write_strs(&[("a", "1"), ("b", ""), ("c", "")], 1, true);

        assert_eq!(ssts.len(), 1);
        assert_eq!(records_of(&ssts), expected(&[("a", "1")]));
    }

    // ---------- 写路径：冻结的通知与 flush 到一张不剩 ----------

    /// 调用 `flush_all_imm_memtables`，设了时限：循环停不下来时测试失败而不是卡死。
    fn flush_all_with_deadline(storage: &Arc<TestStorage>) -> Result<()> {
        let storage = Arc::clone(storage);
        run_with_deadline("flush_all_imm_memtables ", move || {
            storage.flush_all_imm_memtables()
        })
    }

    // 写入的返回值：这一次写入让表到了上限并被冻结时为真，其余时候为假。
    #[test]
    fn write_reports_whether_it_froze_a_memtable() {
        let storage = open_with_limit(40);

        let first = storage.put(b"key-1", b"0123456789").unwrap();
        assert!(!first);
        assert_eq!(storage.imm_memtable_count(), 0);

        // 一直写到发生冻结为止：只有那一次返回真。
        let mut froze_count = 0;
        for i in 2..10 {
            let froze = storage
                .put(format!("key-{i}").as_bytes(), b"0123456789")
                .unwrap();
            if froze {
                froze_count += 1;
            }
            assert_eq!(storage.imm_memtable_count(), froze_count);
        }
        assert!(froze_count >= 1);

        // 删除写入的是墓碑，同样会让表变大、被冻结。
        let frozen_before = storage.imm_memtable_count();
        let mut froze_by_delete = false;
        for i in 0..40 {
            froze_by_delete |= storage.delete(format!("gone-{i:02}").as_bytes()).unwrap();
        }
        assert!(froze_by_delete);
        assert!(storage.imm_memtable_count() > frozen_before);
    }

    // 立即冻结：不管表有多大，原来的表进冻结列表，换上一张空表。
    #[test]
    fn freeze_memtable_freezes_regardless_of_size() {
        let storage = open_without_auto_freeze();
        storage.put(b"a", b"1").unwrap();

        storage.freeze_memtable().unwrap();
        storage.freeze_memtable().unwrap();

        assert_eq!(storage.imm_memtable_count(), 2);
        assert_eq!(storage.snapshot().memtable.approximate_size(), 0);
        assert_eq!(get_str(&storage, "a"), Some("1".to_string()));
    }

    // flush 到一张不剩：冻结了几张表，一次调用全部写成 SST。
    #[test]
    fn flush_all_leaves_no_frozen_memtable() {
        let storage = Arc::new(open_without_auto_freeze());
        put_and_freeze(&storage, &[("a", "1")]);
        put_and_freeze(&storage, &[("b", "2")]);
        put_and_freeze(&storage, &[("c", "3")]);

        flush_all_with_deadline(&storage).unwrap();

        assert_eq!(storage.imm_memtable_count(), 0);
        assert_eq!(storage.l0_sstable_count(), 3);
        assert_eq!(
            scan_all(&storage),
            expected(&[("a", "1"), ("b", "2"), ("c", "3")])
        );
    }

    // 没有冻结的表：什么都不做，直接成功。
    #[test]
    fn flush_all_without_frozen_memtable_does_nothing() {
        let storage = Arc::new(open_without_auto_freeze());
        storage.put(b"a", b"1").unwrap();

        flush_all_with_deadline(&storage).unwrap();

        assert_eq!(storage.l0_sstable_count(), 0);
        assert!(storage.sst_file_names().is_empty());
    }

    // 中途写失败（目录被删掉了）：停下并返回错误，没写成的表都还在。
    #[test]
    fn flush_all_stops_at_the_first_error() {
        let storage = Arc::new(open_without_auto_freeze());
        put_and_freeze(&storage, &[("a", "1")]);
        put_and_freeze(&storage, &[("b", "2")]);
        std::fs::remove_dir_all(storage.dir()).unwrap();

        let result = flush_all_with_deadline(&storage);

        assert!(matches!(result, Err(crate::error::Error::Io(_))));
        assert_eq!(storage.imm_memtable_count(), 2);
        assert_eq!(get_str(&storage, "a"), Some("1".to_string()));
        assert_eq!(get_str(&storage, "b"), Some("2".to_string()));
    }

    // flush 出来的 SST 用的是引擎的块缓存：点查读过的块留在缓存里，再查不增加块数。
    #[test]
    fn reads_fill_the_block_cache() {
        let storage = open_with_limit(usize::MAX);
        for i in 0..100 {
            storage
                .put(format!("key-{i:03}").as_bytes(), b"value")
                .unwrap();
        }
        storage.freeze_memtable().unwrap();
        storage.flush_all_imm_memtables().unwrap();
        assert_eq!(storage.resources.block_cache_usage(), (0, 0));

        assert_eq!(
            storage.get(b"key-042").unwrap(),
            Some(Bytes::from_static(b"value"))
        );
        let (blocks_after_first_get, bytes_after_first_get) = storage.resources.block_cache_usage();
        assert_eq!(blocks_after_first_get, 1);
        assert!(bytes_after_first_get > 0);

        assert_eq!(
            storage.get(b"key-042").unwrap(),
            Some(Bytes::from_static(b"value"))
        );
        assert_eq!(storage.resources.block_cache_usage().0, 1);
    }

    // ---------- 按 key 范围跳过 SST ----------

    /// 三个 key 范围互不重叠的 SST，从新到旧是 [g, i]、[a, c]、[d, f]。
    /// 每个文件只有一个块，所以块缓存里的块数就是读过的文件数。
    fn storage_with_three_disjoint_ssts() -> (TestStorage, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        add_l0_sst(&storage, &dir, 1, &[("d", "4"), ("e", "5"), ("f", "6")]);
        add_l0_sst(&storage, &dir, 2, &[("a", "1"), ("b", "2"), ("c", "3")]);
        add_l0_sst(&storage, &dir, 3, &[("g", "7"), ("h", "8"), ("i", "9")]);
        assert_eq!(storage.resources.block_cache_usage().0, 0);
        (storage, dir)
    }

    // 点查只读范围包含这个 key 的文件。比它新的两个文件，一个在它之后、一个在它之前，都被跳过。
    #[test]
    fn get_reads_only_the_sst_whose_range_contains_the_key() {
        let (storage, _dir) = storage_with_three_disjoint_ssts();

        assert_eq!(get_str(&storage, "e"), Some("5".to_string()));

        assert_eq!(
            storage.resources.block_cache_usage().0,
            1,
            "读了范围之外的文件"
        );
    }

    // 落在所有文件范围之外、或者两个文件之间的 key：一个块都不读。
    #[test]
    fn get_reads_no_block_for_keys_outside_every_sst() {
        let (storage, _dir) = storage_with_three_disjoint_ssts();

        assert_eq!(get_str(&storage, "0"), None);
        assert_eq!(get_str(&storage, "cc"), None);
        assert_eq!(get_str(&storage, "z"), None);

        assert_eq!(
            storage.resources.block_cache_usage().0,
            0,
            "读了范围之外的文件"
        );
    }

    // 扫描只为与范围相交的文件建游标，结果不受影响。
    #[test]
    fn scan_reads_only_the_ssts_overlapping_the_range() {
        let (storage, _dir) = storage_with_three_disjoint_ssts();

        let records = scan_range(&storage, Bound::Included(b"d"), Bound::Excluded(b"g"));

        assert_eq!(records, expected(&[("d", "4"), ("e", "5"), ("f", "6")]));
        assert_eq!(
            storage.resources.block_cache_usage().0,
            1,
            "读了与范围不相交的文件"
        );
    }

    // 跨过文件边界的扫描与不设范围的扫描：结果完整，按 key 排好。
    #[test]
    fn scan_across_ssts_still_returns_everything_in_range() {
        let (storage, _dir) = storage_with_three_disjoint_ssts();

        let middle = scan_range(&storage, Bound::Excluded(b"b"), Bound::Included(b"h"));
        let all = scan_range(&storage, Bound::Unbounded, Bound::Unbounded);

        assert_eq!(
            middle,
            expected(&[
                ("c", "3"),
                ("d", "4"),
                ("e", "5"),
                ("f", "6"),
                ("g", "7"),
                ("h", "8")
            ])
        );
        assert_eq!(all.len(), 9);
    }

    // ---------- 统计计数器 ----------

    // 写入记下 key 与 value 的字节；flush 记下文件的长度；点查记下进入的 SST 与从文件读出的块。
    #[test]
    fn counters_follow_writes_flushes_and_gets() {
        let storage = open_without_auto_freeze();
        storage.put(b"a", b"1").unwrap();
        storage.put(b"bb", b"22").unwrap();
        storage.delete(b"c").unwrap();
        assert_eq!(storage.stats().user_bytes_written, 2 + 4 + 1);

        storage.freeze_memtable().unwrap();
        storage.flush_all_imm_memtables().unwrap();
        let sst_file_size = storage.snapshot().l0_sstables[0].file_size();
        assert_eq!(storage.stats().flush_bytes_written, sst_file_size);

        assert_eq!(get_str(&storage, "a"), Some("1".to_string()));
        assert_eq!(get_str(&storage, "a"), Some("1".to_string()));
        // 范围之外：不进入 SST。
        assert_eq!(get_str(&storage, "z"), None);

        let stats = storage.stats();
        assert_eq!(stats.gets, 3);
        assert_eq!(stats.tables_probed, 2);
        // 第二次查同一个块命中缓存，不再读文件。
        assert_eq!(stats.blocks_read, 1);
    }

    // 两个文件的 key 范围重叠：较新的文件里没有要查的 key，被 filter 排除，只进入较旧的那个。
    #[test]
    fn get_skips_sst_rejected_by_bloom_filter() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        add_l0_sst(
            &storage,
            &dir,
            1,
            &[("a", "1"), ("c", "3"), ("e", "5"), ("g", "7")],
        );
        add_l0_sst(
            &storage,
            &dir,
            2,
            &[("b", "2"), ("d", "4"), ("f", "6"), ("h", "8")],
        );

        assert_eq!(get_str(&storage, "c"), Some("3".to_string()));

        let stats = storage.stats();
        assert_eq!(stats.tables_skipped_by_bloom, 1);
        assert_eq!(stats.tables_probed, 1);
    }

    // 查一个落在每个文件范围里、却哪里都没有的 key：全部被 filter 排除，一个块都不读。
    // 被 key 范围排除的文件不算在 filter 排除的个数里。
    #[test]
    fn get_missing_key_inside_every_range_reads_no_block() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open_without_auto_freeze();
        for id in 1..=5 {
            // 每个文件都有 "a" 和 "z"，范围都覆盖 "m"。
            add_l0_sst(&storage, &dir, id, &[("a", "1"), ("z", "26")]);
        }
        // 这个文件的范围不覆盖 "m"。
        add_l0_sst(&storage, &dir, 6, &[("x", "1"), ("y", "2")]);

        assert_eq!(get_str(&storage, "m"), None);

        let stats = storage.stats();
        assert_eq!(stats.tables_skipped_by_bloom, 5);
        assert_eq!(stats.tables_probed, 0);
        assert_eq!(stats.blocks_read, 0);
    }

    // 内存里查到的点查也算一次点查，但不进入任何 SST。
    #[test]
    fn gets_answered_from_memory_probe_no_sst() {
        let storage = open_without_auto_freeze();
        storage.put(b"a", b"1").unwrap();

        assert_eq!(get_str(&storage, "a"), Some("1".to_string()));

        let stats = storage.stats();
        assert_eq!(stats.gets, 1);
        assert_eq!(stats.tables_probed, 0);
        assert_eq!(stats.blocks_read, 0);
    }

    // 共享资源里块缓存的容量设为 0 时没有缓存：每次读块都从文件读，结果照样正确。
    #[test]
    fn zero_block_cache_size_disables_the_cache() {
        let dir = tempfile::tempdir().unwrap();
        let options = LsmStorageOptions {
            memtable_size_limit: usize::MAX,
            block_size: 64,
            target_sst_size: 1024,
            max_levels: 3,
            compaction: CompactionOptions::NoCompaction,
            enable_wal: false,
        };
        let storage = LsmStorage::open(dir.path(), options, no_cache_resources()).unwrap();
        storage.put(b"a", b"1").unwrap();
        storage.freeze_memtable().unwrap();
        storage.flush_all_imm_memtables().unwrap();

        for _ in 0..3 {
            assert_eq!(get_str(&storage, "a"), Some("1".to_string()));
        }

        assert_eq!(storage.resources.block_cache_usage(), (0, 0));
        assert_eq!(storage.stats().blocks_read, 3);
    }

    // ---------- 共享资源 ----------

    /// 两个库用同一份共享资源，各自写入同一个 key、不同的 value 并 flush。两个库的文件
    /// 编号都从 1 开始分，第一个 SST 的编号相同。
    fn two_storages_sharing(resources: &Arc<SharedResources>) -> (TestStorage, TestStorage) {
        let options = open_without_auto_freeze().options.clone();
        let first = open_with_resources(options.clone(), Arc::clone(resources));
        let second = open_with_resources(options, Arc::clone(resources));
        first.put(b"k", b"first").unwrap();
        second.put(b"k", b"second").unwrap();
        for storage in [&first, &second] {
            storage.freeze_memtable().unwrap();
            storage.flush_all_imm_memtables().unwrap();
        }
        (first, second)
    }

    // 两个库共用一个块缓存：文件编号相同也不会读到对方的块，缓存里两个库的块各有一个。
    #[test]
    fn storages_sharing_a_block_cache_do_not_mix_blocks() {
        let resources = test_resources();
        let (first, second) = two_storages_sharing(&resources);
        assert_eq!(
            state_ids(&first),
            state_ids(&second),
            "两个库的文件编号应当相同"
        );

        // 各读两遍：第二遍从缓存里拿，拿到的仍是自己的块。
        for _ in 0..2 {
            assert_eq!(get_str(&first, "k"), Some("first".to_string()));
            assert_eq!(get_str(&second, "k"), Some("second".to_string()));
        }

        assert_eq!(resources.block_cache_usage().0, 2);
        assert_eq!(first.stats().blocks_read, 1);
        assert_eq!(second.stats().blocks_read, 1);
    }

    // 库关掉之后，它的块留在共享的缓存里，等淘汰；另一个库照常使用缓存。
    #[test]
    fn blocks_of_a_dropped_storage_stay_in_the_shared_cache() {
        let resources = test_resources();
        let (first, second) = two_storages_sharing(&resources);
        assert_eq!(get_str(&first, "k"), Some("first".to_string()));
        assert_eq!(get_str(&second, "k"), Some("second".to_string()));

        drop(first);

        assert_eq!(resources.block_cache_usage().0, 2);
        assert_eq!(get_str(&second, "k"), Some("second".to_string()));
        assert_eq!(second.stats().blocks_read, 1, "第二次读应当命中缓存");
    }

    // 重新打开时换上新的共享资源：原来那份缓存里的块不再被用到，新缓存从空开始。
    #[test]
    fn reopen_with_new_resources_starts_with_an_empty_cache() {
        let old_resources = test_resources();
        let storage = open_with_resources(
            open_without_auto_freeze().options.clone(),
            Arc::clone(&old_resources),
        );
        flush_pairs(&storage, &[("a", "1")]);
        assert_eq!(get_str(&storage, "a"), Some("1".to_string()));
        let options = storage.options.clone();
        let TestStorage { storage, dir } = storage;
        drop(storage);

        let new_resources = test_resources();
        let storage = LsmStorage::open(dir.path(), options, Arc::clone(&new_resources)).unwrap();
        assert_eq!(get_str(&storage, "a"), Some("1".to_string()));

        assert_eq!(old_resources.block_cache_usage().0, 1);
        assert_eq!(new_resources.block_cache_usage().0, 1);
        assert_eq!(storage.stats().blocks_read, 1);
    }

    // ---------- 重启：manifest ----------

    /// 在 L0 上写入并 flush 一组记录，成为一个新的 SST。空字符串的 value 是墓碑。
    fn flush_pairs(storage: &LsmStorage, pairs: &[(&str, &str)]) {
        for (key, value) in pairs {
            if value.is_empty() {
                storage.delete(key.as_bytes()).unwrap();
            } else {
                storage.put(key.as_bytes(), value.as_bytes()).unwrap();
            }
        }
        storage.freeze_memtable().unwrap();
        storage.flush_all_imm_memtables().unwrap();
    }

    /// 不合并、L0 之下 3 层的选项。
    fn no_compaction_options() -> LsmStorageOptions {
        LsmStorageOptions {
            memtable_size_limit: usize::MAX,
            block_size: 64,
            target_sst_size: 1024,
            max_levels: 3,
            compaction: CompactionOptions::NoCompaction,
            enable_wal: false,
        }
    }

    /// 期望 `open` 返回 `IncompatibleOptions`。
    fn assert_incompatible(result: Result<LsmStorage>) {
        match result {
            Err(Error::IncompatibleOptions(_)) => {}
            Err(other) => panic!("应当是 IncompatibleOptions，实际是 {other:?}"),
            Ok(_) => panic!("应当打不开"),
        }
    }

    /// 期望 `open` 返回 `Corruption`，返回错误信息。
    fn assert_open_corruption(result: Result<LsmStorage>) -> String {
        match result {
            Err(Error::Corruption(message)) => message,
            Err(other) => panic!("应当是 Corruption，实际是 {other:?}"),
            Ok(_) => panic!("应当打不开"),
        }
    }

    // 新的目录：打开时建好 manifest，里面只有第一条，记着形状。
    #[test]
    fn open_creates_a_manifest_with_only_the_shape() {
        let storage = open_without_auto_freeze();

        let path = storage.dir().join(MANIFEST_FILE_NAME);
        let (_, records) = Manifest::recover(&path).unwrap();
        assert_eq!(
            records,
            vec![ManifestRecord::Init(Shape::Levels { max_levels: 3 })]
        );
    }

    // flush 出的 SST 在重启之后还在：L0 的顺序、读到的值都与重启前相同；之后的 flush
    // 接着用新编号，不与已有的文件重名。
    #[test]
    fn reopen_keeps_flushed_ssts() {
        let storage = open_without_auto_freeze();
        flush_pairs(&storage, &[("a", "1"), ("b", "1")]);
        flush_pairs(&storage, &[("a", "2"), ("c", "2")]);
        flush_pairs(&storage, &[("b", ""), ("d", "3")]);
        let before = scan_all(&storage);
        let ids_before = state_ids(&storage).0;
        assert_eq!(ids_before.len(), 3);

        let storage = storage.reopen();

        assert_eq!(state_ids(&storage).0, ids_before);
        assert_eq!(scan_all(&storage), before);
        assert_eq!(get_str(&storage, "a"), Some("2".to_string()));
        assert_eq!(get_str(&storage, "b"), None);
        flush_pairs(&storage, &[("e", "4")]);
        let ids_after = state_ids(&storage).0;
        assert!(ids_after[0] > ids_before[0]);
        assert_eq!(ids_after[1..], ids_before[..]);
        assert_manifest_matches_state(&storage);
    }

    // 没开 WAL：没写成 SST 的数据重启之后没有了。
    #[test]
    fn reopen_loses_the_unflushed_memtable() {
        let storage = open_without_auto_freeze();
        flush_pairs(&storage, &[("a", "1")]);
        storage.put(b"b", b"2").unwrap();

        let storage = storage.reopen();

        assert_eq!(get_str(&storage, "a"), Some("1".to_string()));
        assert_eq!(get_str(&storage, "b"), None);
    }

    // 目录里不在 manifest 中的 SST 是崩溃留下的残留，打开时删掉；其他文件不动。
    // 残留的编号可能不小于下一个编号（写了一半的新文件），删掉之后新 flush 才不会重名。
    #[test]
    fn reopen_removes_unlisted_ssts() {
        let storage = open_without_auto_freeze();
        flush_pairs(&storage, &[("a", "1")]);
        let listed = state_ids(&storage).0[0];
        let half_written = sst_file_name(listed + 1);
        std::fs::write(storage.dir().join(&half_written), b"half written").unwrap();
        std::fs::write(
            storage.dir().join(sst_file_name(listed + 100)),
            b"left over",
        )
        .unwrap();
        std::fs::write(storage.dir().join("notes.txt"), b"not ours").unwrap();

        let storage = storage.reopen();

        assert_eq!(storage.sst_file_names(), vec![sst_file_name(listed)]);
        assert!(storage.dir().join("notes.txt").exists());
        flush_pairs(&storage, &[("b", "2")]);
        let newest = state_ids(&storage).0[0];
        assert!(newest > listed);
        assert_eq!(
            storage.sst_file_names(),
            vec![sst_file_name(listed), sst_file_name(newest)]
        );
        assert_eq!(get_str(&storage, "b"), Some("2".to_string()));
    }

    // 合并换完状态、还没来得及删旧文件时崩溃：旧文件留在目录里。重启时它不在 manifest 里，
    // 被删掉；合并时丢掉的墓碑盖住的值不会复活。
    #[test]
    fn reopen_does_not_resurrect_a_deleted_key() {
        let storage = open_without_auto_freeze();
        flush_pairs(&storage, &[("k", "old")]);
        let old_id = state_ids(&storage).0[0];
        flush_pairs(&storage, &[("k", "")]);
        let old_file = storage.dir().join(sst_file_name(old_id));
        let old_bytes = std::fs::read(&old_file).unwrap();
        storage.force_full_compaction().unwrap();
        assert_eq!(storage.sst_file_names(), Vec::<String>::new());
        // 模拟崩溃：旧文件没有删成。
        std::fs::write(&old_file, &old_bytes).unwrap();

        let storage = storage.reopen();

        assert_eq!(get_str(&storage, "k"), None);
        assert_eq!(storage.sst_file_names(), Vec::<String>::new());
    }

    // 形状不同的选项打不开：分层换成 tiered、tiered 换成分层、层数变了。目录里的文件不动。
    #[test]
    fn reopen_rejects_another_shape() {
        let dir = tempfile::tempdir().unwrap();
        let storage =
            LsmStorage::open(dir.path(), no_compaction_options(), test_resources()).unwrap();
        flush_pairs(&storage, &[("a", "1")]);
        let sst_name = sst_file_name(storage.snapshot().l0_sstables[0].id());
        drop(storage);
        let tiered = CompactionOptions::Tiered(crate::compaction::tiered::TieredOptions {
            num_tiers: 4,
            max_size_amplification_percent: 200,
            size_ratio: 1,
            min_merge_width: 2,
            max_merge_width: None,
        });

        assert_incompatible(LsmStorage::open(
            dir.path(),
            LsmStorageOptions {
                compaction: tiered.clone(),
                ..no_compaction_options()
            },
            test_resources(),
        ));
        assert_incompatible(LsmStorage::open(
            dir.path(),
            LsmStorageOptions {
                max_levels: 4,
                ..no_compaction_options()
            },
            test_resources(),
        ));
        assert!(dir.path().join(&sst_name).exists());

        let tiered_dir = tempfile::tempdir().unwrap();
        let tiered_options = LsmStorageOptions {
            compaction: tiered,
            ..no_compaction_options()
        };
        drop(LsmStorage::open(tiered_dir.path(), tiered_options, test_resources()).unwrap());
        assert_incompatible(LsmStorage::open(
            tiered_dir.path(),
            no_compaction_options(),
            test_resources(),
        ));
    }

    // 不合并、简单分层、leveled 的形状相同，可以换着打开，数据照常读得到。
    #[test]
    fn reopen_allows_switching_between_layered_strategies() {
        let dir = tempfile::tempdir().unwrap();
        let storage =
            LsmStorage::open(dir.path(), no_compaction_options(), test_resources()).unwrap();
        flush_pairs(&storage, &[("a", "1")]);
        flush_pairs(&storage, &[("b", "2")]);
        drop(storage);

        let simple = LsmStorageOptions {
            compaction: CompactionOptions::SimpleLeveled(
                crate::compaction::simple_leveled::SimpleLeveledOptions {
                    level0_file_num_compaction_trigger: 2,
                    size_ratio_percent: 200,
                },
            ),
            ..no_compaction_options()
        };
        let storage = LsmStorage::open(dir.path(), simple, test_resources()).unwrap();
        while storage.compact_once().unwrap() {}
        flush_pairs(&storage, &[("c", "3")]);
        drop(storage);

        let leveled = LsmStorageOptions {
            compaction: CompactionOptions::Leveled(crate::compaction::leveled::LeveledOptions {
                level0_file_num_compaction_trigger: 1,
                level_size_multiplier: 10,
                base_level_size_bytes: 1 << 20,
            }),
            ..no_compaction_options()
        };
        let storage = LsmStorage::open(dir.path(), leveled, test_resources()).unwrap();
        while storage.compact_once().unwrap() {}
        assert_eq!(
            scan_all(&storage),
            expected(&[("a", "1"), ("b", "2"), ("c", "3")])
        );
    }

    // manifest 是空的（新建之后、第一条写完之前崩溃）：当作新的数据库，补上第一条；
    // 这时不可能有 SST 被记下，目录里的 SST 都是残留。
    #[test]
    fn empty_manifest_is_a_new_database() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(MANIFEST_FILE_NAME), b"").unwrap();
        std::fs::write(dir.path().join("00001.sst"), b"left over").unwrap();

        let storage =
            LsmStorage::open(dir.path(), no_compaction_options(), test_resources()).unwrap();

        assert!(!dir.path().join("00001.sst").exists());
        assert_eq!(storage.l0_sstable_count(), 0);
        let (_, records) = Manifest::recover(&dir.path().join(MANIFEST_FILE_NAME)).unwrap();
        assert_eq!(
            records,
            vec![ManifestRecord::Init(Shape::Levels { max_levels: 3 })]
        );
    }

    // 目录里有 SST、却没有 manifest：不是这个引擎按 manifest 管理的文件，不能当作残留删掉，
    // 打不开，文件不动。
    #[test]
    fn ssts_without_a_manifest_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("00001.sst"), b"someone else's").unwrap();

        assert_open_corruption(LsmStorage::open(
            dir.path(),
            no_compaction_options(),
            test_resources(),
        ));
        assert!(dir.path().join("00001.sst").exists());
        assert!(!dir.path().join(MANIFEST_FILE_NAME).exists());
    }

    // manifest 记下的 SST 不在目录里：打不开，是 Corruption。
    #[test]
    fn a_missing_listed_sst_is_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let storage =
            LsmStorage::open(dir.path(), no_compaction_options(), test_resources()).unwrap();
        flush_pairs(&storage, &[("a", "1")]);
        let sst_name = sst_file_name(storage.snapshot().l0_sstables[0].id());
        drop(storage);
        std::fs::remove_file(dir.path().join(&sst_name)).unwrap();

        let message = assert_open_corruption(LsmStorage::open(
            dir.path(),
            no_compaction_options(),
            test_resources(),
        ));
        assert!(message.contains(&sst_name), "{message}");
    }

    // 名字对、内容是另一个合法的 SST（拷错了文件）：打开时与 manifest 记的元数据对不上，
    // 是 Corruption，错误信息里有文件名和对不上的那几项。
    #[test]
    fn a_replaced_sst_is_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let storage =
            LsmStorage::open(dir.path(), no_compaction_options(), test_resources()).unwrap();
        flush_pairs(&storage, &[("a", "1")]);
        flush_pairs(&storage, &[("b", "2"), ("c", "2")]);
        // L0 新的在前：[1] 是先写的那个。
        let older = sst_file_name(storage.snapshot().l0_sstables[1].id());
        let newer = sst_file_name(storage.snapshot().l0_sstables[0].id());
        drop(storage);
        std::fs::copy(dir.path().join(&newer), dir.path().join(&older)).unwrap();

        let message = assert_open_corruption(LsmStorage::open(
            dir.path(),
            no_compaction_options(),
            test_resources(),
        ));
        assert!(message.contains(&older), "{message}");
        assert!(message.contains("ID"), "{message}");
        assert!(message.contains("最小 key"), "{message}");
    }

    // SST 自己坏了（末尾被改）：Corruption，错误信息里有文件名。
    #[test]
    fn a_corrupted_sst_error_names_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let storage =
            LsmStorage::open(dir.path(), no_compaction_options(), test_resources()).unwrap();
        flush_pairs(&storage, &[("a", "1")]);
        let sst_name = sst_file_name(storage.snapshot().l0_sstables[0].id());
        drop(storage);
        let path = dir.path().join(&sst_name);
        let mut bytes = std::fs::read(&path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        std::fs::write(&path, &bytes).unwrap();

        let message = assert_open_corruption(LsmStorage::open(
            dir.path(),
            no_compaction_options(),
            test_resources(),
        ));
        assert!(message.contains(&sst_name), "{message}");
    }

    // 加文件头之前的旧 manifest（去掉文件头就是旧的样子）：打不开，文件不动。
    #[test]
    fn a_manifest_without_header_is_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let storage =
            LsmStorage::open(dir.path(), no_compaction_options(), test_resources()).unwrap();
        flush_pairs(&storage, &[("a", "1")]);
        drop(storage);
        let path = dir.path().join(MANIFEST_FILE_NAME);
        let without_header = std::fs::read(&path).unwrap()[crate::manifest::HEADER_SIZE..].to_vec();
        std::fs::write(&path, &without_header).unwrap();

        assert_open_corruption(LsmStorage::open(
            dir.path(),
            no_compaction_options(),
            test_resources(),
        ));
        assert_eq!(std::fs::read(&path).unwrap(), without_header);
    }

    // ---------- WAL ----------

    /// 开着 WAL 的引擎；`memtable_size_limit` 以外的选项与 `open_with_limit` 相同。
    fn open_with_wal(memtable_size_limit: usize) -> TestStorage {
        open_with_options(LsmStorageOptions {
            enable_wal: true,
            ..open_with_limit(memtable_size_limit).options.clone()
        })
    }

    /// 目录里全部 WAL 文件的编号，从小到大。
    fn wal_ids(dir: &Path) -> Vec<usize> {
        let mut ids: Vec<usize> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .filter_map(|name| name.strip_suffix(".wal")?.parse().ok())
            .collect();
        ids.sort();
        ids
    }

    /// 编号为 `id` 的 WAL 里有几条记录，也就是几批。
    fn wal_batch_count(dir: &Path, id: usize) -> usize {
        let (_wal, batches) = crate::wal::Wal::recover(&wal_path(dir, id)).unwrap();
        batches.len()
    }

    /// 编号为 `id` 的 WAL 里的全部记录，不分批次，变成字符串。
    fn wal_entries(dir: &Path, id: usize) -> Vec<(String, String)> {
        let (_wal, batches) = crate::wal::Wal::recover(&wal_path(dir, id)).unwrap();
        batches
            .iter()
            .flatten()
            .map(|(key, value)| {
                let key = String::from_utf8(key.to_vec()).unwrap();
                let value = String::from_utf8(value.to_vec()).unwrap();
                (key, value)
            })
            .collect()
    }

    // 打开时可写的表就有自己的 WAL；写入与删除按顺序记在里面，文件名是表的编号。
    #[test]
    fn wal_records_writes_of_the_current_memtable() {
        let storage = open_with_wal(usize::MAX);

        storage.put(b"a", b"1").unwrap();
        storage.put(b"b", b"2").unwrap();
        storage.delete(b"a").unwrap();

        let memtable_id = storage.snapshot().memtable.id();
        assert_eq!(wal_ids(storage.dir()), vec![memtable_id]);
        assert_eq!(
            wal_entries(storage.dir(), memtable_id),
            expected(&[("a", "1"), ("b", "2"), ("a", "")])
        );
        assert_eq!(get_str(&storage, "a"), None);
        assert_eq!(get_str(&storage, "b"), Some("2".to_string()));
    }

    // 冻结时换上的新表有新的 WAL：之前的写入只在旧表的 WAL 里，之后的只在新表的 WAL 里。
    #[test]
    fn freeze_starts_a_new_wal() {
        let storage = open_with_wal(usize::MAX);
        storage.put(b"a", b"1").unwrap();
        let old_id = storage.snapshot().memtable.id();

        freeze(&storage);
        storage.put(b"b", b"2").unwrap();

        let state = storage.snapshot();
        let new_id = state.memtable.id();
        assert!(new_id > old_id);
        assert_eq!(state.imm_memtables[0].id(), old_id);
        assert_eq!(wal_ids(storage.dir()), vec![old_id, new_id]);
        assert_eq!(wal_entries(storage.dir(), old_id), expected(&[("a", "1")]));
        assert_eq!(wal_entries(storage.dir(), new_id), expected(&[("b", "2")]));
    }

    // 写满自动冻结时也一样：按编号把各个 WAL 接起来，正好是全部写入的顺序，一条不多、一条不少。
    #[test]
    fn wals_in_id_order_replay_all_writes() {
        let storage = open_with_wal(100);
        let mut written = Vec::new();
        for i in 0..60 {
            let key = format!("key-{:02}", i % 17);
            let value = if i % 5 == 0 {
                String::new()
            } else {
                format!("v{i}")
            };
            if value.is_empty() {
                storage.delete(key.as_bytes()).unwrap();
            } else {
                storage.put(key.as_bytes(), value.as_bytes()).unwrap();
            }
            written.push((key, value));
        }

        let ids = wal_ids(storage.dir());
        assert_eq!(ids.len(), storage.imm_memtable_count() + 1);
        assert!(ids.len() > 2, "应当冻结过好几次");
        let replayed: Vec<(String, String)> = ids
            .iter()
            .flat_map(|&id| wal_entries(storage.dir(), id))
            .collect();
        assert_eq!(replayed, written);
    }

    // 表的编号与 SST 共用一个计数器：flush 出的 SST 与哪张表的编号都不相同。
    #[test]
    fn memtable_ids_do_not_collide_with_sst_ids() {
        let storage = open_with_wal(usize::MAX);
        let mut memtable_ids = vec![storage.snapshot().memtable.id()];
        for i in 0..3 {
            storage.put(format!("k{i}").as_bytes(), b"v").unwrap();
            freeze(&storage);
            memtable_ids.push(storage.snapshot().memtable.id());
            storage.flush_all_imm_memtables().unwrap();
        }

        let (l0_ids, _) = state_ids(&storage);
        assert_eq!(l0_ids.len(), 3);
        for id in &l0_ids {
            assert!(!memtable_ids.contains(id), "SST {id} 与某张表重名");
        }
        let mut all_ids = memtable_ids.clone();
        all_ids.sort();
        all_ids.dedup();
        assert_eq!(all_ids.len(), memtable_ids.len());
    }

    // 没开 WAL：目录里不出现 WAL 文件，读写照常。
    #[test]
    fn without_wal_no_wal_file_is_created() {
        let storage = open_without_auto_freeze();
        storage.put(b"a", b"1").unwrap();
        freeze(&storage);
        storage.put(b"b", b"2").unwrap();

        assert_eq!(wal_ids(storage.dir()), Vec::<usize>::new());
        assert_eq!(get_str(&storage, "a"), Some("1".to_string()));
        assert_eq!(get_str(&storage, "b"), Some("2".to_string()));
    }

    // 超长的 key 或 value：返回 InvalidArgument，表里与 WAL 里都没有这次写入；长度正好到上限的可以写。
    #[test]
    fn too_long_key_or_value_is_rejected() {
        let storage = open_with_wal(usize::MAX);
        let long_key = vec![b'k'; MAX_KEY_LEN + 1];
        let long_value = vec![b'v'; MAX_VALUE_LEN + 1];

        let key_result = storage.put(&long_key, b"v");
        let value_result = storage.put(b"k", &long_value);
        let delete_result = storage.delete(&long_key);

        for result in [key_result, value_result, delete_result] {
            assert!(
                matches!(result, Err(Error::InvalidArgument(_))),
                "{result:?}"
            );
        }
        assert_eq!(storage.get(b"k").unwrap(), None);
        let memtable_id = storage.snapshot().memtable.id();
        assert!(wal_entries(storage.dir(), memtable_id).is_empty());
        assert_eq!(storage.stats().user_bytes_written, 0);

        let max_key = vec![b'k'; MAX_KEY_LEN];
        let max_value = vec![b'v'; MAX_VALUE_LEN];
        storage.put(&max_key, &max_value).unwrap();
        assert_eq!(storage.get(&max_key).unwrap().unwrap().len(), MAX_VALUE_LEN);
    }

    // 带同步的写入、显式的 sync 都能成功，写入照常记在 WAL 里；冻结的表也一起同步。
    #[test]
    fn sync_writes_and_explicit_sync_succeed() {
        let storage = open_with_wal(usize::MAX);
        let sync = WriteOptions { sync: true };

        storage.put_opt(b"a", b"1", sync).unwrap();
        freeze(&storage);
        storage.put(b"b", b"2").unwrap();
        storage.delete_opt(b"a", sync).unwrap();
        storage.sync().unwrap();

        let ids = wal_ids(storage.dir());
        assert_eq!(ids.len(), 2);
        assert_eq!(wal_entries(storage.dir(), ids[0]), expected(&[("a", "1")]));
        assert_eq!(
            wal_entries(storage.dir(), ids[1]),
            expected(&[("b", "2"), ("a", "")])
        );
        assert_eq!(get_str(&storage, "a"), None);
    }

    // 计数器记下追加到 WAL 的字节；没开 WAL 时是 0。
    #[test]
    fn wal_bytes_are_counted() {
        let storage = open_with_wal(usize::MAX);
        storage.put(b"ab", b"xyz").unwrap();
        storage.delete(b"ab").unwrap();

        let memtable_id = storage.snapshot().memtable.id();
        let file_len = std::fs::metadata(wal_path(storage.dir(), memtable_id))
            .unwrap()
            .len();
        assert_eq!(storage.stats().wal_bytes_written, file_len);

        let without_wal = open_without_auto_freeze();
        without_wal.put(b"ab", b"xyz").unwrap();
        assert_eq!(without_wal.stats().wal_bytes_written, 0);
    }

    // 几个线程同时写同一个 key，期间不断冻结：按编号重放全部 WAL，最后一条就是读到的值。
    #[test]
    fn wal_order_matches_reads_under_concurrent_writes_and_freezes() {
        crate::test_util::run_with_slow_deadline("并发写入与冻结", || {
            let storage = open_with_wal(200);
            let threads = 4;
            let puts_per_thread = 300;
            thread::scope(|scope| {
                for thread_id in 0..threads {
                    let storage = &storage;
                    scope.spawn(move || {
                        for i in 0..puts_per_thread {
                            let value = format!("t{thread_id}-{i:03}");
                            storage.put(b"k", value.as_bytes()).unwrap();
                        }
                    });
                }
            });

            let ids = wal_ids(storage.dir());
            assert!(ids.len() > 2, "应当冻结过好几次");
            let replayed: Vec<(String, String)> = ids
                .iter()
                .flat_map(|&id| wal_entries(storage.dir(), id))
                .collect();
            assert_eq!(replayed.len(), threads * puts_per_thread);
            let (_, last_value) = replayed.last().unwrap();
            assert_eq!(get_str(&storage, "k").as_ref(), Some(last_value));
        });
    }

    // 几个线程同时做带同步的写入，表很小、不断冻结：同步要等磁盘，期间冻结照常进行，不会卡死。
    #[test]
    fn sync_writes_do_not_block_concurrent_freezes() {
        crate::test_util::run_with_slow_deadline("带同步的写入与冻结同时进行", || {
            let storage = open_with_wal(200);
            let sync = WriteOptions { sync: true };
            let threads = 4;
            let puts_per_thread = 40;
            thread::scope(|scope| {
                for thread_id in 0..threads {
                    let storage = &storage;
                    scope.spawn(move || {
                        for i in 0..puts_per_thread {
                            let key = format!("t{thread_id}-{i:03}");
                            storage
                                .put_opt(key.as_bytes(), b"0123456789", sync)
                                .unwrap();
                        }
                    });
                }
            });

            assert!(storage.imm_memtable_count() > 2, "应当冻结过好几次");
            for thread_id in 0..threads {
                for i in 0..puts_per_thread {
                    let key = format!("t{thread_id}-{i:03}");
                    assert_eq!(get_str(&storage, &key), Some("0123456789".to_string()));
                }
            }
        });
    }

    // ---------- WAL 的作废与重放 ----------

    /// manifest 里最后一条记录。
    fn last_manifest_edit(storage: &TestStorage) -> VersionEdit {
        let path = storage.dir().join(MANIFEST_FILE_NAME);
        let (_, records) = Manifest::recover(&path).unwrap();
        match records.last().unwrap() {
            ManifestRecord::Edit(edit) => edit.clone(),
            other => panic!("最后一条应当是 Edit，实际是 {other:?}"),
        }
    }

    // flush 一张带 WAL 的表：记录带上它的编号（高水位），它的 WAL 被删掉，其余的 WAL 还在。
    #[test]
    fn flush_records_the_high_water_and_removes_the_wal() {
        let storage = open_with_wal(usize::MAX);
        storage.put(b"a", b"1").unwrap();
        let flushed_id = storage.snapshot().memtable.id();
        freeze(&storage);
        let current_id = storage.snapshot().memtable.id();

        storage.flush_all_imm_memtables().unwrap();

        let edit = last_manifest_edit(&storage);
        assert_eq!(edit.flushed_memtable_id, Some(flushed_id));
        assert_eq!(edit.added, state_metas(&storage).0);
        assert_eq!(wal_ids(storage.dir()), vec![current_id]);
        assert_eq!(get_str(&storage, "a"), Some("1".to_string()));
    }

    // 空表也要作废它的 WAL：记一条没有文件、只带高水位的记录，WAL 被删掉。
    #[test]
    fn flushing_an_empty_memtable_still_retires_its_wal() {
        let storage = open_with_wal(usize::MAX);
        let empty_id = storage.snapshot().memtable.id();
        freeze(&storage);

        storage.flush_all_imm_memtables().unwrap();

        let edit = last_manifest_edit(&storage);
        assert_eq!(edit.flushed_memtable_id, Some(empty_id));
        assert!(edit.added.is_empty());
        assert!(!wal_ids(storage.dir()).contains(&empty_id));
        assert!(storage.sst_file_names().is_empty());
    }

    // 没开 WAL 时 flush 的记录也带高水位；空表照旧不写记录。
    #[test]
    fn without_wal_flush_records_the_high_water_but_empty_flush_does_not() {
        let storage = open_without_auto_freeze();
        storage.put(b"a", b"1").unwrap();
        let flushed_id = storage.snapshot().memtable.id();
        freeze(&storage);
        storage.flush_all_imm_memtables().unwrap();
        let records_before = Manifest::recover(&storage.dir().join(MANIFEST_FILE_NAME))
            .unwrap()
            .1
            .len();

        freeze(&storage);
        storage.flush_all_imm_memtables().unwrap();

        let (_, records) = Manifest::recover(&storage.dir().join(MANIFEST_FILE_NAME)).unwrap();
        assert_eq!(records.len(), records_before);
        assert_eq!(
            last_manifest_edit(&storage).flushed_memtable_id,
            Some(flushed_id)
        );
    }

    // 不 flush 就重启（崩溃）：可写的表与冻结的表都从 WAL 重建，读到的与重启前一样；
    // 同一个 key 在几张表里，读到的仍是最新的。
    #[test]
    fn reopen_replays_the_wals_of_unflushed_memtables() {
        let storage = open_with_wal(usize::MAX);
        storage.put(b"a", b"1").unwrap();
        storage.put(b"b", b"1").unwrap();
        freeze(&storage);
        storage.put(b"a", b"2").unwrap();
        storage.delete(b"b").unwrap();
        freeze(&storage);
        storage.put(b"c", b"3").unwrap();
        let before = scan_all(&storage);
        let state = storage.snapshot();
        let mut old_ids: Vec<usize> = state.imm_memtables.iter().map(|t| t.id()).collect();
        old_ids.insert(0, state.memtable.id());

        let storage = storage.reopen();

        assert_eq!(scan_all(&storage), before);
        assert_eq!(get_str(&storage, "a"), Some("2".to_string()));
        assert_eq!(get_str(&storage, "b"), None);
        let state = storage.snapshot();
        // 原来的三张表都成了冻结的表，新的在前；换上一张编号更大的新表。
        let recovered: Vec<usize> = state.imm_memtables.iter().map(|t| t.id()).collect();
        assert_eq!(recovered, old_ids);
        assert!(state.memtable.id() > old_ids[0]);
        assert_eq!(state.memtable.approximate_size(), 0);
    }

    // 没 flush 过就重启：manifest 记下的下一个编号还是 1，新表的编号要越过还在的 WAL，
    // 不能重名（重名时建 WAL 会失败，打不开）。
    #[test]
    fn reopen_picks_an_id_above_the_live_wals() {
        let storage = open_with_wal(usize::MAX);
        for i in 0..3 {
            storage.put(format!("k{i}").as_bytes(), b"v").unwrap();
            freeze(&storage);
        }
        let newest_before = storage.snapshot().memtable.id();

        let storage = storage.reopen();

        let new_id = storage.snapshot().memtable.id();
        assert!(new_id > newest_before);
        assert_eq!(wal_ids(storage.dir()).last(), Some(&new_id));
        assert_eq!(get_str(&storage, "k2"), Some("v".to_string()));
    }

    // 重放出的表照常 flush：WAL 被删掉，数据进了 SST；再重启只剩可写的表的 WAL，数据都在。
    #[test]
    fn recovered_memtables_flush_and_their_wals_go_away() {
        let storage = open_with_wal(usize::MAX);
        storage.put(b"a", b"1").unwrap();
        freeze(&storage);
        storage.put(b"b", b"2").unwrap();
        let storage = storage.reopen();

        storage.flush_all_imm_memtables().unwrap();

        let current_id = storage.snapshot().memtable.id();
        assert_eq!(wal_ids(storage.dir()), vec![current_id]);
        assert_eq!(state_ids(&storage).0.len(), 2);
        assert_manifest_matches_state(&storage);

        let storage = storage.reopen();
        assert_eq!(get_str(&storage, "a"), Some("1".to_string()));
        assert_eq!(get_str(&storage, "b"), Some("2".to_string()));
        assert_eq!(storage.imm_memtable_count(), 1);
    }

    // 高水位已经记下、WAL 还没来得及删时崩溃：重启时它们不重放、被删掉，旧值不会盖住更新的 SST。
    // 编号低于高水位的与正好等于高水位的（最后一次 flush 的那张表）都要删。
    #[test]
    fn reopen_drops_wals_up_to_the_high_water() {
        let storage = open_with_wal(usize::MAX);
        storage.put(b"k", b"old").unwrap();
        let old_wal = wal_path(storage.dir(), storage.snapshot().memtable.id());
        let old_bytes = std::fs::read(&old_wal).unwrap();
        freeze(&storage);
        storage.flush_all_imm_memtables().unwrap();
        storage.put(b"k", b"new").unwrap();
        let last_id = storage.snapshot().memtable.id();
        let last_wal = wal_path(storage.dir(), last_id);
        let last_bytes = std::fs::read(&last_wal).unwrap();
        freeze(&storage);
        storage.flush_all_imm_memtables().unwrap();
        assert_eq!(
            last_manifest_edit(&storage).flushed_memtable_id,
            Some(last_id)
        );
        // 模拟崩溃：两张表的 WAL 都没有删成。
        std::fs::write(&old_wal, &old_bytes).unwrap();
        std::fs::write(&last_wal, &last_bytes).unwrap();

        let storage = storage.reopen();

        assert_eq!(get_str(&storage, "k"), Some("new".to_string()));
        assert!(!old_wal.exists());
        assert!(!last_wal.exists());
        // 只重放了崩溃时那张可写的空表。
        assert_eq!(storage.imm_memtable_count(), 1);
    }

    // 最新的 WAL 末尾只写了一半（崩溃在追加途中）：截掉那半条，前面完整的写入都在，之后照常写。
    #[test]
    fn reopen_cuts_a_torn_wal_tail() {
        let storage = open_with_wal(usize::MAX);
        storage.put(b"a", b"1").unwrap();
        storage.put(b"b", b"2").unwrap();
        let id = storage.snapshot().memtable.id();
        let half = crate::wal::encode_batch(&[(b"c", b"3")]);
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(wal_path(storage.dir(), id))
            .unwrap();
        std::io::Write::write_all(&mut file, &half[..half.len() - 3]).unwrap();
        drop(file);

        let storage = storage.reopen();

        assert_eq!(scan_all(&storage), expected(&[("a", "1"), ("b", "2")]));
        storage.put(b"d", b"4").unwrap();
        let storage = storage.reopen();
        assert_eq!(get_str(&storage, "d"), Some("4".to_string()));
        assert_eq!(get_str(&storage, "c"), None);
    }

    // WAL 中间损坏：打不开，是 Corruption，文件不动。
    #[test]
    fn reopen_refuses_a_corrupted_wal() {
        let storage = open_with_wal(usize::MAX);
        storage.put(b"a", b"1").unwrap();
        storage.put(b"b", b"2").unwrap();
        let id = storage.snapshot().memtable.id();
        let options = storage.options.clone();
        let TestStorage { storage, dir } = storage;
        drop(storage);
        let path = wal_path(dir.path(), id);
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[6] ^= 0xff;
        std::fs::write(&path, &bytes).unwrap();

        assert_open_corruption(LsmStorage::open(dir.path(), options, test_resources()));
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    }

    // 关掉 WAL 重新打开：上次留下的 WAL 照样重放，数据不丢；新表没有 WAL。
    #[test]
    fn reopen_without_wal_still_replays_existing_wals() {
        let storage = open_with_wal(usize::MAX);
        storage.put(b"a", b"1").unwrap();
        let options = LsmStorageOptions {
            enable_wal: false,
            ..storage.options.clone()
        };
        let TestStorage { storage, dir } = storage;
        drop(storage);

        let storage = LsmStorage::open(dir.path(), options, test_resources()).unwrap();

        assert_eq!(storage.get(b"a").unwrap(), Some(Bytes::from_static(b"1")));
        assert!(!storage.snapshot().memtable.has_wal());
        storage.flush_all_imm_memtables().unwrap();
        assert_eq!(wal_ids(dir.path()), Vec::<usize>::new());
    }

    // 目录里有 WAL 却没有 manifest：不是这个引擎留下的，打不开，文件不动。
    #[test]
    fn wals_without_a_manifest_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("00001.wal");
        std::fs::write(&path, crate::wal::encode_batch(&[(b"a", b"1")])).unwrap();

        assert_open_corruption(LsmStorage::open(
            dir.path(),
            no_compaction_options(),
            test_resources(),
        ));
        assert!(path.exists());
        assert!(!dir.path().join(MANIFEST_FILE_NAME).exists());
    }

    // ---------- 写批次 ----------

    /// 写批次的一条：写入。
    fn put_record<'a>(key: &'a str, value: &'a str) -> WriteBatchRecord<&'a [u8]> {
        WriteBatchRecord::Put(key.as_bytes(), value.as_bytes())
    }

    /// 写批次的一条：删除。
    fn delete_record(key: &str) -> WriteBatchRecord<&[u8]> {
        WriteBatchRecord::Delete(key.as_bytes())
    }

    // 一批里有写入也有删除：按顺序生效，同一个 key 后面的覆盖前面的，删除能盖住批次之前的值。
    #[test]
    fn write_batch_applies_puts_and_deletes_in_order() {
        let storage = open_with_wal(usize::MAX);
        storage.put(b"old", b"x").unwrap();

        let froze = storage
            .write_batch(&[
                put_record("a", "1"),
                put_record("b", "2"),
                put_record("a", "3"),
                delete_record("old"),
                delete_record("b"),
            ])
            .unwrap();

        assert!(!froze);
        assert_eq!(scan_all(&storage), expected(&[("a", "3")]));
        assert_eq!(get_str(&storage, "old"), None);
    }

    // key 与 value 可以是自己持有数据的类型（这里是 Vec<u8>）。
    #[test]
    fn write_batch_accepts_owned_buffers() {
        let storage = open_without_auto_freeze();
        let batch = vec![
            WriteBatchRecord::Put(b"a".to_vec(), b"1".to_vec()),
            WriteBatchRecord::Delete(b"b".to_vec()),
        ];

        storage.write_batch(&batch).unwrap();

        assert_eq!(get_str(&storage, "a"), Some("1".to_string()));
    }

    // 整批是 WAL 里的一条记录；put 与 delete 各是一条只有一对的批次。
    #[test]
    fn write_batch_is_one_wal_record() {
        let storage = open_with_wal(usize::MAX);

        storage
            .write_batch(&[
                put_record("a", "1"),
                put_record("b", "2"),
                delete_record("c"),
            ])
            .unwrap();
        storage.put(b"d", b"4").unwrap();
        storage.delete(b"a").unwrap();

        let id = storage.snapshot().memtable.id();
        assert_eq!(wal_batch_count(storage.dir(), id), 3);
        assert_eq!(
            wal_entries(storage.dir(), id),
            expected(&[("a", "1"), ("b", "2"), ("c", ""), ("d", "4"), ("a", "")])
        );
    }

    // 统计按整批计入：用户写入的字节是全部 key 与 value 的长度之和，WAL 的字节与文件的大小一致。
    #[test]
    fn write_batch_counts_bytes_of_the_whole_batch() {
        let storage = open_with_wal(usize::MAX);

        storage
            .write_batch(&[put_record("ab", "123"), delete_record("c")])
            .unwrap();

        let stats = storage.stats();
        assert_eq!(stats.user_bytes_written, 2 + 3 + 1);
        let id = storage.snapshot().memtable.id();
        let file_len = std::fs::metadata(wal_path(storage.dir(), id))
            .unwrap()
            .len();
        assert_eq!(stats.wal_bytes_written, file_len);
    }

    // 批次中间有一个超长的 key：返回 InvalidArgument，整批都没有写，前面的几对也不在表里与 WAL 里。
    #[test]
    fn write_batch_rejects_whole_batch_with_too_long_key() {
        let storage = open_with_wal(usize::MAX);
        let long_key = vec![b'k'; MAX_KEY_LEN + 1];
        let long_value = vec![b'v'; MAX_VALUE_LEN + 1];

        for bad in [
            WriteBatchRecord::Put(&long_key[..], &b"v"[..]),
            WriteBatchRecord::Put(&b"k"[..], &long_value[..]),
            WriteBatchRecord::Delete(&long_key[..]),
        ] {
            let result = storage.write_batch(&[put_record("a", "1"), bad, put_record("b", "2")]);

            assert!(
                matches!(result, Err(Error::InvalidArgument(_))),
                "{result:?}"
            );
        }
        assert_eq!(scan_all(&storage), expected(&[]));
        let id = storage.snapshot().memtable.id();
        assert_eq!(wal_batch_count(storage.dir(), id), 0);
    }

    // 空批次什么都不写，不冻结；同步的空批次也能正常返回。
    #[test]
    fn empty_write_batch_writes_nothing() {
        let storage = open_with_wal(usize::MAX);
        let empty: [WriteBatchRecord<&[u8]>; 0] = [];

        assert!(!storage.write_batch(&empty).unwrap());
        assert!(
            !storage
                .write_batch_opt(&empty, WriteOptions { sync: true })
                .unwrap()
        );

        let id = storage.snapshot().memtable.id();
        assert_eq!(
            std::fs::metadata(wal_path(storage.dir(), id))
                .unwrap()
                .len(),
            0
        );
        assert_eq!(storage.stats().user_bytes_written, 0);
    }

    // 批次里有空的 key：与 put 一样 panic。
    #[test]
    #[should_panic(expected = "key 不能为空")]
    fn write_batch_rejects_empty_key() {
        let storage = open_without_auto_freeze();

        storage
            .write_batch(&[put_record("a", "1"), delete_record("")])
            .unwrap();
    }

    // 批次里 Put 的 value 是空的：与 put 一样 panic，删除要用 Delete。
    #[test]
    #[should_panic(expected = "value 不能为空")]
    fn write_batch_rejects_empty_value_in_put() {
        let storage = open_without_auto_freeze();

        storage.write_batch(&[put_record("a", "")]).unwrap();
    }

    // 一批写过了 memtable 的上限：整批进同一张表、同一个 WAL，之后才冻结。
    #[test]
    fn write_batch_larger_than_memtable_stays_in_one_table() {
        let storage = open_with_wal(10);
        let keys: Vec<String> = (0..20).map(|i| format!("key-{i:02}")).collect();
        let batch: Vec<_> = keys.iter().map(|key| put_record(key, "v")).collect();

        let froze = storage.write_batch(&batch).unwrap();

        assert!(froze);
        let state = storage.snapshot();
        assert_eq!(state.imm_memtables.len(), 1);
        assert_eq!(state.memtable.approximate_size(), 0);
        let frozen_id = state.imm_memtables[0].id();
        assert_eq!(wal_batch_count(storage.dir(), frozen_id), 1);
        assert_eq!(wal_entries(storage.dir(), frozen_id).len(), 20);
    }

    // 重新打开之后整批都在：同一个 key 后面的覆盖前面的，与写入时看到的一样。
    #[test]
    fn write_batch_survives_reopen() {
        let storage = open_with_wal(usize::MAX);
        storage
            .write_batch(&[
                put_record("a", "1"),
                put_record("b", "2"),
                put_record("a", "3"),
            ])
            .unwrap();
        storage
            .write_batch(&[delete_record("b"), put_record("c", "4")])
            .unwrap();

        let storage = storage.reopen();

        assert_eq!(scan_all(&storage), expected(&[("a", "3"), ("c", "4")]));
    }

    // 最后一批只写进去一半（崩溃在追加途中）：重新打开后这一批一对都不在，之前的批次都在。
    #[test]
    fn torn_write_batch_is_all_or_nothing() {
        let storage = open_with_wal(usize::MAX);
        storage
            .write_batch(&[put_record("a", "1"), put_record("b", "2")])
            .unwrap();
        let id = storage.snapshot().memtable.id();
        let frame = crate::wal::encode_batch(&[(b"c", b"3"), (b"a", b""), (b"d", b"4")]);
        // 前两对已经完整写进文件，只差最后一对的几个字节与校验和。
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(wal_path(storage.dir(), id))
            .unwrap();
        std::io::Write::write_all(&mut file, &frame[..frame.len() - 6]).unwrap();
        drop(file);

        let storage = storage.reopen();

        assert_eq!(scan_all(&storage), expected(&[("a", "1"), ("b", "2")]));
    }

    // ---------- group commit ----------

    // 同步写入做一次 fsync；之后没有新写入时 sync 不再 fsync；有新写入再 fsync。
    #[test]
    fn sync_skips_wals_without_new_writes() {
        let storage = open_with_wal(usize::MAX);
        let sync = WriteOptions { sync: true };

        storage.put_opt(b"a", b"1", sync).unwrap();
        assert_eq!(storage.stats().wal_syncs, 1);
        storage.sync().unwrap();
        assert_eq!(storage.stats().wal_syncs, 1);
        storage.put(b"b", b"2").unwrap();
        storage.sync().unwrap();
        assert_eq!(storage.stats().wal_syncs, 2);
    }

    // 同步写入也同步比它旧的冻结的表：那里还有没同步过的写入时多做一次 fsync，
    // 已经同步过的不再做。
    #[test]
    fn sync_write_also_syncs_older_frozen_wals() {
        let storage = open_with_wal(usize::MAX);
        let sync = WriteOptions { sync: true };
        storage.put(b"a", b"1").unwrap();
        freeze(&storage);

        storage.put_opt(b"b", b"2", sync).unwrap();
        assert_eq!(storage.stats().wal_syncs, 2);

        freeze(&storage);
        storage.put_opt(b"c", b"3", sync).unwrap();
        assert_eq!(storage.stats().wal_syncs, 3);
    }

    // 没开 WAL 时同步写入什么都不做。
    #[test]
    fn sync_write_without_wal_does_not_fsync() {
        let storage = open_without_auto_freeze();

        storage
            .put_opt(b"a", b"1", WriteOptions { sync: true })
            .unwrap();

        assert_eq!(storage.stats().wal_syncs, 0);
    }

    // 同步写入只等自己那条记录：自己的记录已经被别人那次 fsync 带下去，就算那次 fsync 期间
    // 又有别人追加了新记录，也不再 fsync。拿"当前追加到哪里"去比，就会白做一次。
    #[test]
    fn sync_write_waits_only_for_its_own_record() {
        crate::test_util::run_with_slow_deadline("只等自己的记录", || {
            let storage = open_with_wal(usize::MAX);
            let memtable = Arc::clone(&storage.snapshot().memtable);
            memtable.make_wal_syncs_slow();
            let first_end = memtable.put_batch(&[(b"a", b"1")]).unwrap();
            let second_end = memtable.put_batch(&[(b"b", b"2")]).unwrap();

            thread::scope(|scope| {
                // 第一次写入的同步：fsync 开始之前两条都已追加，会被一起带下去。
                let first_sync =
                    scope.spawn(|| storage.sync_after_write(&memtable, first_end).unwrap());
                while memtable.wal_fsyncs_started() == 0 {
                    thread::yield_now();
                }
                // 那次 fsync 进行期间，又有一次写入追加了。
                memtable.put_batch(&[(b"c", b"3")]).unwrap();
                first_sync.join().unwrap();
            });
            // 第二次写入这才来同步：它的记录已经落盘了。
            storage.sync_after_write(&memtable, second_end).unwrap();

            assert_eq!(memtable.wal_fsyncs_started(), 1);
            assert_eq!(storage.stats().wal_syncs, 1);
        });
    }

    // 几个线程同时做同步写入，fsync 很慢：排队的写者被别人的 fsync 带下去，
    // fsync 的次数远少于写入的次数；每次写入返回之后都读得到。
    #[test]
    fn concurrent_sync_writes_share_fsyncs() {
        crate::test_util::run_with_slow_deadline("并发的同步写入", || {
            let storage = open_with_wal(usize::MAX);
            storage.snapshot().memtable.make_wal_syncs_slow();
            let threads = 8;
            let writes_per_thread = 10;
            thread::scope(|scope| {
                for thread_id in 0..threads {
                    let storage = &storage;
                    scope.spawn(move || {
                        for i in 0..writes_per_thread {
                            let key = format!("t{thread_id}-{i}");
                            storage
                                .put_opt(key.as_bytes(), b"v", WriteOptions { sync: true })
                                .unwrap();
                            assert_eq!(get_str(storage, &key), Some("v".to_string()));
                        }
                    });
                }
            });

            let writes = (threads * writes_per_thread) as u64;
            let fsyncs = storage.stats().wal_syncs;
            assert_eq!(
                fsyncs as usize,
                storage.snapshot().memtable.wal_fsyncs_started()
            );
            assert!(
                fsyncs * 2 < writes,
                "{writes} 次同步写入做了 {fsyncs} 次 fsync"
            );
        });
    }
}
