//! 被测对象。基准驱动只通过 `KvTarget` 操作它，换一个实现就能在相同负载下对照。

use std::collections::BTreeMap;
use std::hint::black_box;
use std::ops::Bound;
use std::path::Path;
use std::sync::{Arc, Mutex};

use lsm::compaction::CompactionOptions;
use lsm::db::Db;
use lsm::iterators::StorageIterator;
use lsm::lsm_storage::{LsmStorageOptions, WriteBatchRecord, WriteOptions};
use lsm::manifest::{MANIFEST_FILE_NAME, Manifest};
use lsm::mem_table::{MemTable, MemTableIterator};
use lsm::resources::{SharedOptions, SharedResources};
use lsm::stats::StatsSnapshot;
use lsm_store::router::Router;
use lsm_store::store::{Store, StoreOptions, region_dir};

use crate::workload::split_keys;

/// 多个线程会同时调用同一个被测对象，所以要求实现者是 `Sync`。
pub trait KvTarget: Sync {
    /// 写进报告里的名字。
    fn name(&self) -> &'static str;

    fn put(&self, key: &[u8], value: &[u8]);

    /// 一次写入一批记录。默认一条一条 `put`；引擎用写批次，整批是 WAL 里的一条记录。
    fn put_batch(&self, pairs: &[(&[u8], &[u8])]) {
        for &(key, value) in pairs {
            self.put(key, value);
        }
    }

    /// 返回 value 的副本；key 不存在时返回 `None`。
    fn get(&self, key: &[u8]) -> Option<Vec<u8>>;

    /// 从 `start`（包含）起按 key 的顺序读最多 `limit` 条记录，返回实际读到的条数。
    fn scan(&self, start: &[u8], limit: usize) -> usize;

    /// 写进报告里的补充说明，例如被测对象的配置与结束时的内部状态。
    fn details(&self) -> Option<String> {
        None
    }

    /// 引擎内部的计数器。不写磁盘的对象没有，返回 `None`。
    fn stats(&self) -> Option<StatsSnapshot> {
        None
    }

    /// 等后台工作做完再返回。没有后台工作的对象直接返回。
    fn wait_for_background(&self) {}

    /// 把磁盘上的全部 SST 合并成一层。没有 compaction 的对象什么也不做。
    fn compact(&self) {}

    /// 此刻磁盘上的 SST：L0、L1 各有几个文件，一共多少字节。不写磁盘的对象没有，返回 `None`。
    fn sst_layout(&self) -> Option<SstLayout> {
        None
    }
}

/// 某一时刻磁盘上的 SST 怎样分布。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SstLayout {
    pub l0_files: usize,
    /// L1 往下各层的文件数，第 0 项是 L1。
    pub level_files: Vec<usize>,
    /// 目录里全部 SST 文件的长度之和。
    pub total_bytes: u64,
}

/// 内存基线：一把互斥锁保护的 `BTreeMap`。
///
/// 没有 WAL、没有文件，重启即丢。它给出"只在内存里维护一张有序表"的
/// 吞吐与延迟，引擎的数字与它相比，差出来的部分就是持久化与分层的代价。
#[derive(Default)]
pub struct BTreeMapTarget {
    map: Mutex<BTreeMap<Vec<u8>, Vec<u8>>>,
}

impl BTreeMapTarget {
    pub fn new() -> Self {
        Self::default()
    }
}

impl KvTarget for BTreeMapTarget {
    fn name(&self) -> &'static str {
        "btreemap"
    }

    fn put(&self, key: &[u8], value: &[u8]) {
        let mut map = self.map.lock().unwrap();
        map.insert(key.to_vec(), value.to_vec());
    }

    fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        let map = self.map.lock().unwrap();
        map.get(key).cloned()
    }

    fn scan(&self, start: &[u8], limit: usize) -> usize {
        let map = self.map.lock().unwrap();
        let range = (Bound::Included(start), Bound::Unbounded);
        let mut count = 0;
        for (key, value) in map.range::<[u8], _>(range).take(limit) {
            // 让编译器无法把"读出来却没用"的访问优化掉。
            black_box(key.len() + value.len());
            count += 1;
        }
        count
    }
}

/// 引擎的 memtable 单独拿出来：一张并发跳表，没有 WAL、没有文件。
///
/// `MemTable` 的 `put` 与 `get` 只需要 `&self`，本身可以被多个线程同时调用，
/// 所以这里不加锁。与 `BTreeMapTarget` 相比，差别就是"一把锁加平衡树"和
/// "无锁跳表"。
pub struct MemTableTarget {
    mem_table: Arc<MemTable>,
}

impl MemTableTarget {
    pub fn new() -> Self {
        Self {
            mem_table: Arc::new(MemTable::new(0)),
        }
    }
}

impl KvTarget for MemTableTarget {
    fn name(&self) -> &'static str {
        "memtable"
    }

    fn put(&self, key: &[u8], value: &[u8]) {
        self.mem_table.put(key, value).expect("写入失败");
    }

    fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.mem_table.get(key).map(|value| value.to_vec())
    }

    fn scan(&self, start: &[u8], limit: usize) -> usize {
        let table = Arc::clone(&self.mem_table);
        let mut iter = MemTableIterator::new(table, Bound::Included(start), Bound::Unbounded);
        read_up_to(&mut iter, limit)
    }
}

/// 完整的引擎：memtable 写满即冻结，后台线程把冻结的表写成 L0 的 SST；`config.enable_wal`
/// 时写入先追加到 WAL，`config.sync_writes` 时每次写入还要同步。
///
/// `config.compaction` 为 `None` 时没有自动的 compaction：L0 的文件只增不减，只有执行
/// `compact` 负载时才全部合并到最底层。给了参数时，后台线程按简单分层策略反复合并。
/// 点查与扫描要逐个去看 L0 的文件，靠每个文件的首末 key 与 Bloom filter 排除，
/// L1 往下每层只看一个文件；读块先查块缓存。
/// 写入太快时冻结的表会在内存里排队，L0 的文件也会积压，还没有让写入等一等的机制；
/// 每段负载结束后基准驱动等后台的 flush 与合并都做完，再开始下一段。
/// 与 `MemTableTarget` 相比，差别是多了状态快照、冻结、落盘，以及跨表和文件的查找与归并。
pub struct EngineTarget {
    db: Db,
    config: EngineConfig,
    /// 引擎所在的临时目录，随被测对象一起清理。
    dir: tempfile::TempDir,
}

/// 引擎作为被测对象时的配置。其余选项（块大小 4 KB、SST 目标大小与 memtable 上限相同）固定。
#[derive(Debug, Clone)]
pub struct EngineConfig {
    /// memtable 的上限，字节。compaction 写出的每个 SST 也是这么大。
    pub memtable_size_limit: usize,
    /// 块缓存的容量，字节；0 表示不用块缓存。被测对象为 store 时这是一整份的大小，
    /// 全部 region 共用的缓存有多大见 [`StoreLayout::shared_options`]。
    pub block_cache_size: usize,
    /// L0 之下有几层。tiered 不用它。
    pub max_levels: usize,
    /// 后台自动合并的策略与参数。
    pub compaction: CompactionOptions,
    /// 写入是否先追加到 WAL。
    pub enable_wal: bool,
    /// 每次写入是否同步 WAL（`WriteOptions::sync`）。只在 `enable_wal` 时有意义。
    pub sync_writes: bool,
}

#[cfg(test)]
impl EngineConfig {
    /// 给定 memtable 上限与块缓存容量，L0 之下 4 层，不自动合并。测试用它。
    pub fn without_compaction(memtable_size_limit: usize, block_cache_size: usize) -> Self {
        Self {
            memtable_size_limit,
            block_cache_size,
            max_levels: 4,
            compaction: CompactionOptions::NoCompaction,
            enable_wal: false,
            sync_writes: false,
        }
    }
}

impl EngineConfig {
    /// 打开引擎用的选项：块大小固定 4 KB，SST 的目标大小与 memtable 上限相同。
    pub fn storage_options(&self) -> LsmStorageOptions {
        LsmStorageOptions {
            memtable_size_limit: self.memtable_size_limit,
            block_size: 4096,
            // compaction 写出的文件与 flush 写出的一样大，与 RocksDB 默认的做法相同。
            target_sst_size: self.memtable_size_limit,
            max_levels: self.max_levels,
            compaction: self.compaction.clone(),
            enable_wal: self.enable_wal,
        }
    }

    /// 单个引擎的共享资源：只给它一个库用，块缓存就是 `block_cache_size`。
    pub fn shared_options(&self) -> SharedOptions {
        SharedOptions {
            block_cache_size: self.block_cache_size,
            ..SharedOptions::default()
        }
    }
}

impl EngineTarget {
    pub fn new(config: EngineConfig) -> Self {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let resources = Arc::new(SharedResources::new(config.shared_options()));
        let db = Db::open(dir.path(), config.storage_options(), resources).expect("打开引擎失败");
        Self { db, config, dir }
    }

    /// MANIFEST 里有几条记录、文件多少字节。每次 flush 或合并换状态追加一条，
    /// 第一条记着形状。
    fn manifest_usage(&self) -> (usize, u64) {
        let path = self.dir.path().join(MANIFEST_FILE_NAME);
        let bytes = std::fs::metadata(&path)
            .expect("读 MANIFEST 的信息失败")
            .len();
        let (_, records) = Manifest::recover(&path).expect("读 MANIFEST 失败");
        (records.len(), bytes)
    }
}

impl KvTarget for EngineTarget {
    fn name(&self) -> &'static str {
        "engine"
    }

    fn put(&self, key: &[u8], value: &[u8]) {
        let options = WriteOptions {
            sync: self.config.sync_writes,
        };
        self.db.put_opt(key, value, options).expect("写入失败");
    }

    fn put_batch(&self, pairs: &[(&[u8], &[u8])]) {
        let options = WriteOptions {
            sync: self.config.sync_writes,
        };
        let batch: Vec<WriteBatchRecord<&[u8]>> = pairs
            .iter()
            .map(|&(key, value)| WriteBatchRecord::Put(key, value))
            .collect();
        self.db.write_batch_opt(&batch, options).expect("写入失败");
    }

    fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.db
            .get(key)
            .expect("点查失败")
            .map(|value| value.to_vec())
    }

    fn scan(&self, start: &[u8], limit: usize) -> usize {
        let mut iter = self
            .db
            .scan(Bound::Included(start), Bound::Unbounded)
            .expect("建立扫描的游标失败");
        read_up_to(&mut iter, limit)
    }

    fn details(&self) -> Option<String> {
        let memtable_megabytes = self.config.memtable_size_limit / (1024 * 1024);
        let cache_megabytes = self.config.block_cache_size / (1024 * 1024);
        let wal = wal_text(&self.config);
        let strategy = strategy_text(&self.config);
        // tiered 没有 L0、tier 的个数是变的，分开描述。
        let shape = if self.config.compaction.flush_to_l0() {
            format!("L0 有 {} 个 SST", self.db.l0_sstable_count())
        } else {
            "不用 L0".to_string()
        };
        let level_files = join_counts(&self.db.level_sstable_counts());
        let levels_name = levels_name(&self.config);
        let frozen = self.db.imm_memtable_count();
        let (cached_blocks, cached_bytes) = self.db.resources().block_cache_usage();
        let cached_megabytes = cached_bytes as f64 / (1024.0 * 1024.0);
        let (manifest_records, manifest_bytes) = self.manifest_usage();
        let manifest_kilobytes = manifest_bytes as f64 / 1024.0;
        Some(format!(
            "memtable 上限 {memtable_megabytes} MB，块缓存 {cache_megabytes} MB，{wal}，{strategy}；\
             结束时有 {frozen} 张冻结的 memtable 等待落盘，{shape}，\
             {levels_name}依次有 {level_files} 个，块缓存里有 {cached_blocks} 个块（{cached_megabytes:.1} MB），\
             MANIFEST 有 {manifest_records} 条记录（{manifest_kilobytes:.1} KB）"
        ))
    }

    fn stats(&self) -> Option<StatsSnapshot> {
        Some(self.db.stats())
    }

    /// 等冻结的 memtable 全部写成 SST，后台没有待做的合并，并且合并换下的旧文件都已删掉。
    ///
    /// 最后一项要单独等：合并先换状态、再删旧文件，状态里已经没有待做的任务时，
    /// 旧文件可能还在目录里。目录里的 SST 个数与状态里的相同，才说明删完了。
    fn wait_for_background(&self) {
        loop {
            let flushing = self.db.imm_memtable_count() > 0;
            let compacting = self.db.has_pending_compaction();
            let files_in_state =
                self.db.l0_sstable_count() + self.db.level_sstable_counts().iter().sum::<usize>();
            let (files_on_disk, _) = sst_files_in(self.dir.path());
            let deleting = files_on_disk != files_in_state;
            if !flushing && !compacting && !deleting {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    fn compact(&self) {
        self.db.force_full_compaction().expect("compaction 失败");
    }

    fn sst_layout(&self) -> Option<SstLayout> {
        let (_, total_bytes) = sst_files_in(self.dir.path());
        Some(SstLayout {
            l0_files: self.db.l0_sstable_count(),
            level_files: self.db.level_sstable_counts(),
            total_bytes,
        })
    }
}

/// 引擎的合并策略与参数，写进报告的说明里。
fn strategy_text(config: &EngineConfig) -> String {
    let max_levels = config.max_levels;
    match &config.compaction {
        CompactionOptions::NoCompaction => format!("L0 之下 {max_levels} 层，不自动合并"),
        CompactionOptions::SimpleLeveled(options) => format!(
            "L0 之下 {max_levels} 层，后台按简单分层合并（L0 触发值 {}，层间比例 {}%）",
            options.level0_file_num_compaction_trigger, options.size_ratio_percent
        ),
        CompactionOptions::Tiered(options) => format!(
            "后台按 tiered 合并（num_tiers {}，空间放大 {}%，比例 {}%，最少合并 {} 个，最多 {}）",
            options.num_tiers,
            options.max_size_amplification_percent,
            options.size_ratio,
            options.min_merge_width,
            match options.max_merge_width {
                Some(width) => format!("{width} 个"),
                None => "不限".to_string(),
            }
        ),
        CompactionOptions::Leveled(options) => format!(
            "L0 之下 {max_levels} 层，后台按 leveled 合并（L0 触发值 {}，层间比例 {}，基准大小 {} MB）",
            options.level0_file_num_compaction_trigger,
            options.level_size_multiplier,
            options.base_level_size_bytes as f64 / (1024.0 * 1024.0)
        ),
    }
}

/// WAL 的模式，写进报告的说明里。
fn wal_text(config: &EngineConfig) -> &'static str {
    match (config.enable_wal, config.sync_writes) {
        (false, _) => "不写 WAL",
        (true, false) => "写入追加到 WAL、不同步",
        (true, true) => "写入追加到 WAL 并同步",
    }
}

/// `level_sstable_counts` 各项指的是什么：分层时是 L1 往下各层，tiered 时是各个 tier。
fn levels_name(config: &EngineConfig) -> &'static str {
    if config.compaction.flush_to_l0() {
        "L1 往下各层"
    } else {
        "各 tier（新的在前）"
    }
}

/// 目录里（不含子目录）的 SST 文件有几个、一共多少字节。
fn sst_files_in(dir: &Path) -> (usize, u64) {
    let mut count = 0;
    let mut total_bytes = 0;
    for entry in std::fs::read_dir(dir).expect("读目录失败") {
        let entry = entry.expect("读目录失败");
        if !entry.file_name().to_string_lossy().ends_with(".sst") {
            continue;
        }
        match entry.metadata() {
            Ok(metadata) => {
                count += 1;
                total_bytes += metadata.len();
            }
            // 列出目录之后、读文件信息之前，后台合并把它删掉了：当作不在。
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => panic!("读文件信息失败：{error}"),
        }
    }
    (count, total_bytes)
}

/// 被测对象为 store 时，资源怎样分给各个 region。
///
/// 块缓存、flush/compaction 线程池与 memtable 总额度全部由各 region 共享，
/// 两种给法只差共享资源的总量（`PerRegion` 按 region 数放大，`Split` 保持与单引擎相同）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Budget {
    /// 总量随 region 数涨：每个 region 的单表上限与单引擎相同，共用的块缓存与
    /// 全局 memtable 额度均是一整份乘以 region 数。用来看 region 变多时资源涨到多少。
    PerRegion,
    /// 总量与单个引擎相同：每个 region 仍保持整份单表上限，共用的块缓存与
    /// 全局 memtable 额度均是一整份，热点 region 可按需占用冷 region 闲置的额度。
    Split,
    /// 对照项（memtable 静态平分）：块缓存与线程池同样共享，唯独 memtable 沿用 R02-4
    /// 之前按 region 数静态平分单表上限、不设全局额度的做法，用于在同版本下对比写放大。
    SplitStatic,
}

impl Budget {
    /// 命令行上的名字：`per-region`、`split` 或 `split-static`。
    pub fn name(self) -> &'static str {
        match self {
            Budget::PerRegion => "per-region",
            Budget::Split => "split",
            Budget::SplitStatic => "split-static",
        }
    }

    /// 按命令行上的名字找；不认识时返回 `None`。
    pub fn parse(name: &str) -> Option<Budget> {
        [Budget::PerRegion, Budget::Split, Budget::SplitStatic]
            .into_iter()
            .find(|budget| budget.name() == name)
    }
}

/// store 怎样切成 region、资源怎样分。每个 region 的引擎怎样配仍由 [`EngineConfig`] 描述。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoreLayout {
    /// 建库时切成几个 region。
    pub regions: u64,
    pub budget: Budget,
    /// 负载里存在的 key 有几个（`--num`）：按它把 key 均匀切成 `regions` 段，见 [`split_keys`]。
    pub num_keys: u64,
}

impl StoreLayout {
    /// 只有一个 region，每个 region 一整份。测试用它。
    #[cfg(test)]
    pub fn single(num_keys: u64) -> Self {
        Self {
            regions: 1,
            budget: Budget::PerRegion,
            num_keys,
        }
    }

    /// 每个 region 的引擎用的选项：`Split` 与 `PerRegion` 均保持与单个引擎相同，
    /// 由共享层统一控制全局 memtable 额度；`SplitStatic` 作为对照，把每个 region 的
    /// 单表上限静态除以 region 数（向下取整至少 1 字节），`target_sst_size` 仍保持整份。
    pub fn region_options(&self, engine: &EngineConfig) -> LsmStorageOptions {
        let mut options = engine.storage_options();
        if self.budget == Budget::SplitStatic {
            let regions = usize::try_from(self.regions).expect("region 数超出 usize 范围");
            options.memtable_size_limit = (options.memtable_size_limit / regions).max(1);
        }
        options
    }

    /// 全部 region 共用的资源：`Split` 时块缓存与 memtable 全局额度各是一整份；
    /// `SplitStatic` 时块缓存是一整份，memtable 不设全局额度（靠单表静态平分控制）；
    /// `PerRegion` 时均乘以 region 数（乘法溢出时取 `usize::MAX`）。块缓存为 0（不用）时均为 0。
    pub fn shared_options(&self, engine: &EngineConfig) -> SharedOptions {
        // 从单个引擎的那份出发：线程数等其他字段没特意改的照搬。
        let mut options = engine.shared_options();
        match self.budget {
            Budget::Split => {
                options.memtable_memory_limit = engine.memtable_size_limit;
            }
            Budget::SplitStatic => {
                options.memtable_memory_limit = 0;
            }
            Budget::PerRegion => {
                let regions = usize::try_from(self.regions).expect("region 数超出 usize 范围");
                options.block_cache_size = engine.block_cache_size.saturating_mul(regions);
                options.memtable_memory_limit = engine.memtable_size_limit.saturating_mul(regions);
            }
        }
        options
    }
}

/// 多 region 的 store：每个 region 一个完整的引擎，操作都经过路由层（`Router`），
/// 和客户端走的路径一样。
///
/// 块缓存、flush/compaction 线程池与 memtable 全局额度全部由各 region 共享。
/// 资源总量怎样给见 [`Budget`]。
///
/// 不支持 `compact` 负载：store 没有"全部 region 一起全量合并"的入口。
pub struct StoreTarget {
    /// 操作都走它。
    router: Router,
    /// 和 `router` 里的是同一个；读各 region 的占用时用。
    store: Arc<Store>,
    config: EngineConfig,
    layout: StoreLayout,
    /// store 所在的临时目录，随被测对象一起清理。
    dir: tempfile::TempDir,
}

impl StoreTarget {
    pub fn new(config: EngineConfig, layout: StoreLayout) -> Self {
        let options = StoreOptions {
            region_options: layout.region_options(&config),
            shared: layout.shared_options(&config),
            initial_split_keys: split_keys(layout.num_keys, layout.regions),
        };
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let store = Arc::new(Store::open(dir.path(), options).expect("打开 store 失败"));
        let router = Router::new(Arc::clone(&store));
        Self {
            router,
            store,
            config,
            layout,
            dir,
        }
    }

    fn write_options(&self) -> WriteOptions {
        WriteOptions {
            sync: self.config.sync_writes,
        }
    }
}

impl KvTarget for StoreTarget {
    fn name(&self) -> &'static str {
        "store"
    }

    fn put(&self, key: &[u8], value: &[u8]) {
        let options = self.write_options();
        // `Router::put` 不接受写选项；要同步写时改用只有一条的写批次。
        // 不给 `Router` 加 `put_opt`：分布式阶段写入走 Raft，持久化由 Raft 日志负责、
        // 引擎关掉自己的 WAL，按写入选择要不要同步的选项不会留在客户端的接口里。
        if options.sync {
            let batch = [WriteBatchRecord::Put(key, value)];
            self.router.write_batch(&batch, options).expect("写入失败");
        } else {
            self.router.put(key, value).expect("写入失败");
        }
    }

    /// 经过路由层的写批次：按 region 拆成几组，组与组之间不原子。
    fn put_batch(&self, pairs: &[(&[u8], &[u8])]) {
        let batch: Vec<WriteBatchRecord<&[u8]>> = pairs
            .iter()
            .map(|&(key, value)| WriteBatchRecord::Put(key, value))
            .collect();
        self.router
            .write_batch(&batch, self.write_options())
            .expect("写入失败");
    }

    fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.router
            .get(key)
            .expect("点查失败")
            .map(|value| value.to_vec())
    }

    /// 经过路由层的扫描，可以跨 region。调用方最多消费 `limit` 条；每批最多取
    /// `limit` 条，跨 region 时最后一批可能有未消费的记录。
    fn scan(&self, start: &[u8], limit: usize) -> usize {
        if limit == 0 {
            return 0;
        }
        let rows =
            self.router
                .scan_with_batch_size(Bound::Included(start), Bound::Unbounded, limit);
        let mut count = 0;
        for row in rows.take(limit) {
            let (key, value) = row.expect("扫描失败");
            black_box(key.len() + value.len());
            count += 1;
        }
        count
    }

    fn details(&self) -> Option<String> {
        let options = self.layout.region_options(&self.config);
        let shared = self.layout.shared_options(&self.config);
        let regions = self.layout.regions;
        let budget = match self.layout.budget {
            Budget::PerRegion => "总量随 region 数涨",
            Budget::Split => "总量与单个引擎相同",
            Budget::SplitStatic => "总量与单个引擎相同（memtable 静态平分对照）",
        };
        let memtable_megabytes = options.memtable_size_limit as f64 / (1024.0 * 1024.0);
        let memtable_budget_megabytes = shared.memtable_memory_limit as f64 / (1024.0 * 1024.0);
        let cache_megabytes = shared.block_cache_size as f64 / (1024.0 * 1024.0);
        let wal = wal_text(&self.config);
        let strategy = strategy_text(&self.config);

        let usages = self.store.region_usages();
        let mut memtable_bytes = 0;
        let mut frozen = 0;
        for usage in &usages {
            memtable_bytes += usage.memtable_bytes;
            frozen += usage.imm_memtables;
        }
        let (cached_blocks, cached_bytes) = self.store.block_cache_usage();
        let memtable_total_megabytes = memtable_bytes as f64 / (1024.0 * 1024.0);
        let cached_megabytes = cached_bytes as f64 / (1024.0 * 1024.0);
        let shape = if self.config.compaction.flush_to_l0() {
            // 分层时各 region 的 Li 是同一层，逐层相加有意义。
            let layout = self.sst_layout().expect("store 总有 SST 的分布");
            let level_files = join_counts(&layout.level_files);
            let levels_name = levels_name(&self.config);
            format!(
                "L0 有 {} 个 SST，{levels_name}依次有 {level_files} 个",
                layout.l0_files
            )
        } else {
            // tiered 的第 i 个 tier 在各 region 之间没有对应关系，只给总数。
            let mut tiers = 0;
            let mut max_tiers = 0;
            let mut tier_files = 0;
            for usage in &usages {
                tiers += usage.level_ssts.len();
                max_tiers = max_tiers.max(usage.level_ssts.len());
                tier_files += usage.level_ssts.iter().sum::<usize>();
            }
            format!(
                "不用 L0，一共 {tiers} 个 tier（每个 region 最多 {max_tiers} 个）、{tier_files} 个 SST"
            )
        };
        Some(format!(
            "{regions} 个 region，资源{budget}：每个 region 的单表上限 {memtable_megabytes:.2} MB，\
             全局 memtable 额度 {memtable_budget_megabytes:.2} MB，\
             全部 region 共用的块缓存 {cache_megabytes:.2} MB，{wal}，{strategy}；\
             结束时各 region 合计：memtable {memtable_total_megabytes:.1} MB，{frozen} 张冻结的 memtable 等待落盘，\
             {shape}；块缓存里有 {cached_blocks} 个块（{cached_megabytes:.1} MB）"
        ))
    }

    /// 各 region 的计数器之和。
    fn stats(&self) -> Option<StatsSnapshot> {
        Some(
            self.store
                .region_usages()
                .into_iter()
                .map(|usage| usage.stats)
                .sum(),
        )
    }

    /// 每个 region 都满足 `EngineTarget::wait_for_background` 的三个条件才返回。
    ///
    /// region 的目录是 `region_dir(self.dir.path(), id)`。
    fn wait_for_background(&self) {
        loop {
            let all_done = self.store.region_usages().into_iter().all(|usage| {
                if usage.imm_memtables > 0 || usage.has_pending_compaction {
                    return false;
                }
                let files_in_state = usage.l0_ssts + usage.level_ssts.iter().sum::<usize>();
                let dir = region_dir(self.dir.path(), usage.meta.id);
                let (files_on_disk, _) = sst_files_in(&dir);
                files_on_disk == files_in_state
            });
            if all_done {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    /// 各 region 合起来：L0 文件数相加，各层的文件数逐层相加，字节数相加。
    ///
    /// tiered 时逐"层"相加的是各 region 排在同一位的 tier，彼此没有对应关系，只有总和有意义；
    /// 报告里的说明因此只给 tier 的总数，见 `details`。
    fn sst_layout(&self) -> Option<SstLayout> {
        let mut layout = SstLayout {
            l0_files: 0,
            level_files: Vec::new(),
            total_bytes: 0,
        };
        for usage in self.store.region_usages() {
            layout.l0_files += usage.l0_ssts;
            if usage.level_ssts.len() > layout.level_files.len() {
                layout.level_files.resize(usage.level_ssts.len(), 0);
            }
            for (total, count) in layout.level_files.iter_mut().zip(usage.level_ssts) {
                *total += count;
            }
            let dir = region_dir(self.dir.path(), usage.meta.id);
            let (_, bytes) = sst_files_in(&dir);
            layout.total_bytes += bytes;
        }
        Some(layout)
    }
}

/// 把各层的文件数写成 `0 / 2 / 5` 的样子。
pub fn join_counts(counts: &[usize]) -> String {
    let texts: Vec<String> = counts.iter().map(|count| count.to_string()).collect();
    texts.join(" / ")
}

/// 从游标当前的位置起读最多 `limit` 条，返回读到的条数。
fn read_up_to(iter: &mut impl StorageIterator, limit: usize) -> usize {
    let mut count = 0;
    while count < limit && iter.is_valid() {
        black_box(iter.key().len() + iter.value().len());
        count += 1;
        iter.next().expect("游标前进时出错");
    }
    count
}

/// 可以在命令行上选择的被测对象。
pub const TARGET_NAMES: [&str; 4] = ["btreemap", "memtable", "engine", "store"];

/// 按名字创建被测对象；名字不认识时返回 `None`。
/// `engine_config` 只对 `engine` 与 `store` 有意义，`layout` 只对 `store` 有意义。
pub fn create_target(
    name: &str,
    engine_config: &EngineConfig,
    layout: &StoreLayout,
) -> Option<Box<dyn KvTarget>> {
    match name {
        "btreemap" => Some(Box::new(BTreeMapTarget::new())),
        "memtable" => Some(Box::new(MemTableTarget::new())),
        "engine" => Some(Box::new(EngineTarget::new(engine_config.clone()))),
        "store" => Some(Box::new(StoreTarget::new(engine_config.clone(), *layout))),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lsm::compaction::simple_leveled::SimpleLeveledOptions;
    use lsm::compaction::tiered::TieredOptions;

    // 内存基线读到的是最后一次写入的值；它没有引擎计数器。
    #[test]
    fn btreemap_target_reads_back_latest_value() {
        let target = BTreeMapTarget::new();

        assert_eq!(target.get(b"k"), None);

        target.put(b"k", b"v1");
        target.put(b"k", b"v2");

        assert_eq!(target.get(b"k"), Some(b"v2".to_vec()));
        assert_eq!(target.stats(), None);
    }

    // memtable 作为被测对象：读到最后一次写入的值，没有引擎计数器。
    #[test]
    fn memtable_target_reads_back_latest_value() {
        let target = MemTableTarget::new();

        assert_eq!(target.get(b"k"), None);

        target.put(b"k", b"v1");
        target.put(b"k", b"v2");

        assert_eq!(target.get(b"k"), Some(b"v2".to_vec()));
        assert_eq!(target.stats(), None);
    }

    // 列出的每个名字都能创建出同名的被测对象，不认识的名字创建失败。
    #[test]
    fn every_listed_target_can_be_created() {
        for name in TARGET_NAMES {
            let config = EngineConfig::without_compaction(1024, 1 << 20);
            let target = create_target(name, &config, &StoreLayout::single(10)).unwrap();
            assert_eq!(target.name(), name);
        }
        let config = EngineConfig::without_compaction(1024, 1 << 20);
        assert!(create_target("nosuch", &config, &StoreLayout::single(10)).is_none());
    }

    // 各种被测对象的扫描结果一致：从起点（包含）开始，最多读指定的条数，到尾部为止。
    #[test]
    fn every_target_scans_from_start_up_to_limit() {
        for name in TARGET_NAMES {
            // 上限很小，让引擎在写入途中冻结几次，扫描要跨多张表。
            let config = EngineConfig::without_compaction(8, 1 << 20);
            let target = create_target(name, &config, &StoreLayout::single(10)).unwrap();
            for key in ["e", "a", "c", "b", "d"] {
                target.put(key.as_bytes(), b"value");
            }

            assert_eq!(target.scan(b"a", 3), 3, "{name}");
            assert_eq!(target.scan(b"d", 3), 2, "{name}");
            assert_eq!(target.scan(b"bb", 10), 3, "{name}");
            assert_eq!(target.scan(b"z", 10), 0, "{name}");
        }
    }

    // 引擎作为被测对象：读到最后一次写入的值；说明里带着 memtable 的上限。
    #[test]
    fn engine_target_reads_back_latest_value() {
        let target = EngineTarget::new(EngineConfig::without_compaction(4 * 1024 * 1024, 1 << 20));

        assert_eq!(target.get(b"k"), None);

        target.put(b"k", b"v1");
        target.put(b"k", b"v2");

        assert_eq!(target.get(b"k"), Some(b"v2".to_vec()));
        assert!(target.details().unwrap().contains("4 MB"));
    }

    // 引擎作为被测对象有计数器；等后台工作做完之后，冻结的表全部落了盘。
    #[test]
    fn engine_target_reports_stats_and_drains_frozen_memtables() {
        // 上限很小，写入途中会冻结很多次。
        let target = EngineTarget::new(EngineConfig::without_compaction(256, 0));
        for i in 0..200 {
            target.put(format!("key-{i:03}").as_bytes(), b"value");
        }

        target.wait_for_background();

        assert_eq!(target.db.imm_memtable_count(), 0);
        assert!(target.db.l0_sstable_count() > 1);
        let stats = target.stats().unwrap();
        assert_eq!(stats.user_bytes_written, 200 * (7 + 5));
        assert!(stats.flush_bytes_written > 0);
    }

    // 开了 WAL：写入追加到 WAL，计数器记下 WAL 的字节，报告里写明；sync 模式照常写入。
    #[test]
    fn engine_target_with_wal_counts_wal_bytes() {
        for sync_writes in [false, true] {
            let config = EngineConfig {
                enable_wal: true,
                sync_writes,
                ..EngineConfig::without_compaction(1 << 20, 0)
            };
            let target = EngineTarget::new(config);
            for i in 0..20 {
                target.put(format!("key-{i:03}").as_bytes(), b"value");
            }

            let stats = target.stats().unwrap();
            // 每条：4 字节长度、2 + 7 字节 key、2 + 5 字节 value、4 字节校验和。
            assert_eq!(stats.wal_bytes_written, 20 * (4 + 2 + 7 + 2 + 5 + 4));
            assert_eq!(target.get(b"key-019"), Some(b"value".to_vec()));
            assert!(target.details().unwrap().contains("WAL"));
        }
    }

    // 开了自动合并：等后台工作做完之后，冻结的表全部落了盘，也没有待做的合并；
    // 有文件被合并进了 L1 往下的层。
    #[test]
    fn engine_target_waits_for_background_compaction() {
        let config = EngineConfig {
            memtable_size_limit: 256,
            block_cache_size: 0,
            max_levels: 3,
            compaction: CompactionOptions::SimpleLeveled(SimpleLeveledOptions {
                level0_file_num_compaction_trigger: 2,
                size_ratio_percent: 200,
            }),
            enable_wal: false,
            sync_writes: false,
        };
        let target = EngineTarget::new(config);
        for i in 0..200 {
            target.put(format!("key-{i:03}").as_bytes(), b"value");
        }

        target.wait_for_background();

        assert_eq!(target.db.imm_memtable_count(), 0);
        assert!(!target.db.has_pending_compaction());
        assert!(target.db.level_sstable_counts().iter().sum::<usize>() > 0);
        assert!(target.stats().unwrap().compaction_bytes_written > 0);
        assert!(target.details().unwrap().contains("简单分层"));
    }

    // tiered：等后台工作做完之后同样没有待做的合并；L0 一直是空的，报告里写的是 tier。
    #[test]
    fn engine_target_waits_for_background_tiered_compaction() {
        let config = EngineConfig {
            memtable_size_limit: 256,
            block_cache_size: 0,
            max_levels: 3,
            compaction: CompactionOptions::Tiered(TieredOptions {
                num_tiers: 4,
                max_size_amplification_percent: 200,
                size_ratio: 1,
                min_merge_width: 2,
                max_merge_width: None,
            }),
            enable_wal: false,
            sync_writes: false,
        };
        let target = EngineTarget::new(config);
        for i in 0..200 {
            target.put(format!("key-{i:03}").as_bytes(), b"value");
        }

        target.wait_for_background();

        assert_eq!(target.db.imm_memtable_count(), 0);
        assert!(!target.db.has_pending_compaction());
        assert_eq!(target.db.l0_sstable_count(), 0);
        assert!(target.db.level_sstable_counts().len() < 4);
        assert!(target.stats().unwrap().compaction_bytes_written > 0);
        let details = target.details().unwrap();
        assert!(details.contains("tiered") && details.contains("各 tier"));
    }

    // store 用 tiered：等后台做完之后没有待做的合并，L0 一直是空的；说明里不提 L0 的个数，
    // 只给各 region 的 tier 总数。
    #[test]
    fn store_target_reports_tier_totals() {
        let config = EngineConfig {
            memtable_size_limit: 256,
            block_cache_size: 0,
            max_levels: 3,
            compaction: CompactionOptions::Tiered(TieredOptions {
                num_tiers: 4,
                max_size_amplification_percent: 200,
                size_ratio: 1,
                min_merge_width: 2,
                max_merge_width: None,
            }),
            enable_wal: false,
            sync_writes: false,
        };
        let target = StoreTarget::new(config, layout(2, Budget::PerRegion, 200));
        for index in 0..200 {
            target.put(&key(index), b"value");
        }

        target.wait_for_background();

        let usages = target.store.region_usages();
        assert!(usages.iter().all(|usage| !usage.has_pending_compaction));
        assert!(usages.iter().all(|usage| usage.l0_ssts == 0));
        let tiers: usize = usages.iter().map(|usage| usage.level_ssts.len()).sum();
        let max_tiers = usages
            .iter()
            .map(|usage| usage.level_ssts.len())
            .max()
            .unwrap();
        let details = target.details().unwrap();
        assert!(details.contains("不用 L0"), "{details}");
        assert!(
            details.contains(&format!(
                "一共 {tiers} 个 tier（每个 region 最多 {max_tiers} 个）"
            )),
            "{details}"
        );
        assert!(!details.contains("L0 有"), "{details}");
    }

    /// 测试用的 store 布局：`num_keys` 个 key 切成 `regions` 段。
    fn layout(regions: u64, budget: Budget, num_keys: u64) -> StoreLayout {
        StoreLayout {
            regions,
            budget,
            num_keys,
        }
    }

    /// 负载里第 `index` 个存在的 key。
    fn key(index: u64) -> Vec<u8> {
        crate::workload::existing_key(index).to_vec()
    }

    // Split 与 PerRegion 保持单表上限不变；SplitStatic 把单表上限除以 region 数（至少 1 字节），SST 目标大小不变。
    #[test]
    fn region_options_follow_budget() {
        let config = EngineConfig::without_compaction(64 << 20, 64 << 20);

        let per_region = layout(4, Budget::PerRegion, 100).region_options(&config);
        let split = layout(4, Budget::Split, 100).region_options(&config);
        let split_static = layout(4, Budget::SplitStatic, 100).region_options(&config);

        let whole = config.storage_options();
        assert_eq!(per_region.memtable_size_limit, whole.memtable_size_limit);
        assert_eq!(split.memtable_size_limit, whole.memtable_size_limit);
        assert_eq!(split_static.memtable_size_limit, 16 << 20);
        assert_eq!(split_static.target_sst_size, whole.target_sst_size);
        assert_eq!(split.target_sst_size, whole.target_sst_size);
        assert_eq!(split.block_size, whole.block_size);

        let tiny = EngineConfig::without_compaction(3, 0);
        assert_eq!(
            layout(4, Budget::SplitStatic, 100)
                .region_options(&tiny)
                .memtable_size_limit,
            1
        );
    }

    // 共用的块缓存与全局 memtable 额度：Split 各是一整份，SplitStatic 全局额度为 0，PerRegion 均乘以 region 数。
    #[test]
    fn shared_options_follow_budget() {
        let config = EngineConfig::without_compaction(64 << 20, 16 << 20);
        let per_region = layout(4, Budget::PerRegion, 100).shared_options(&config);
        let split = layout(4, Budget::Split, 100).shared_options(&config);
        let split_static = layout(4, Budget::SplitStatic, 100).shared_options(&config);
        assert_eq!(per_region.block_cache_size, 64 << 20);
        assert_eq!(split.block_cache_size, 16 << 20);
        assert_eq!(split_static.block_cache_size, 16 << 20);
        assert_eq!(per_region.memtable_memory_limit, 256 << 20);
        assert_eq!(split.memtable_memory_limit, 64 << 20);
        assert_eq!(split_static.memtable_memory_limit, 0);

        let no_cache = EngineConfig::without_compaction(64 << 20, 0);
        for budget in [Budget::PerRegion, Budget::Split, Budget::SplitStatic] {
            let shared = layout(4, budget, 100).shared_options(&no_cache);
            assert_eq!(shared.block_cache_size, 0);
        }

        let huge = EngineConfig::without_compaction(usize::MAX / 2, usize::MAX / 2);
        let shared = layout(4, Budget::PerRegion, 100).shared_options(&huge);
        assert_eq!(shared.block_cache_size, usize::MAX);
        assert_eq!(shared.memtable_memory_limit, usize::MAX);
    }

    // 预算的名字与命令行上的写法互相对应，不认识的名字返回 None。
    #[test]
    fn budget_names_round_trip() {
        for budget in [Budget::PerRegion, Budget::Split, Budget::SplitStatic] {
            assert_eq!(Budget::parse(budget.name()), Some(budget));
        }
        assert_eq!(Budget::parse("nosuch"), None);
    }

    // 多个 region 时，读写与扫描都能跨 region：扫描从一个 region 接到下一个。
    #[test]
    fn store_target_reads_and_scans_across_regions() {
        let config = EngineConfig::without_compaction(1 << 20, 1 << 20);
        let target = StoreTarget::new(config, layout(4, Budget::Split, 20));
        for index in 0..20 {
            target.put(&key(index), b"value");
        }

        assert_eq!(target.get(&key(0)), Some(b"value".to_vec()));
        assert_eq!(target.get(&key(19)), Some(b"value".to_vec()));
        assert_eq!(target.scan(&key(3), 10), 10);
        assert_eq!(target.scan(&key(15), 10), 5);
        assert_eq!(target.store.region_ids().len(), 4);
    }

    // 写批次经过路由层拆到各 region；同步写也照样写入。
    #[test]
    fn store_target_writes_batches_across_regions() {
        for sync_writes in [false, true] {
            let config = EngineConfig {
                enable_wal: true,
                sync_writes,
                ..EngineConfig::without_compaction(1 << 20, 0)
            };
            let target = StoreTarget::new(config, layout(4, Budget::PerRegion, 20));
            let keys: Vec<Vec<u8>> = (0..20).map(key).collect();
            let pairs: Vec<(&[u8], &[u8])> = keys
                .iter()
                .map(|key| (key.as_slice(), &b"value"[..]))
                .collect();

            target.put_batch(&pairs);

            assert_eq!(target.scan(&key(0), 100), 20);
            let stats = target.stats().unwrap();
            assert_eq!(stats.user_bytes_written, 20 * (16 + 5));
        }
    }

    // 计数器是各 region 之和；等后台做完之后每个 region 都没有冻结的表，文件在 L0；
    // 分布与说明里的数字是各 region 合计的。
    #[test]
    fn store_target_sums_regions_and_drains_frozen_memtables() {
        // 上限很小，写入途中每个 region 都会冻结很多次。
        let target = StoreTarget::new(
            EngineConfig::without_compaction(256, 0),
            layout(4, Budget::PerRegion, 200),
        );
        for index in 0..200 {
            target.put(&key(index), b"value");
        }

        target.wait_for_background();

        let usages = target.store.region_usages();
        assert!(usages.iter().all(|usage| usage.imm_memtables == 0));
        assert!(usages.iter().all(|usage| usage.l0_ssts > 0));
        let l0_total: usize = usages.iter().map(|usage| usage.l0_ssts).sum();
        let layout = target.sst_layout().unwrap();
        assert_eq!(layout.l0_files, l0_total);
        assert_eq!(layout.level_files, [0, 0, 0, 0]);
        assert!(layout.total_bytes > 0);
        let stats = target.stats().unwrap();
        assert_eq!(stats.user_bytes_written, 200 * (16 + 5));
        assert!(stats.flush_bytes_written > 0);
        assert!(target.details().unwrap().contains("4 个 region"));
    }

    // 开了自动合并：等后台做完之后每个 region 都没有待做的合并，有文件并进了 L1 往下的层。
    #[test]
    fn store_target_waits_for_background_compaction() {
        let config = EngineConfig {
            memtable_size_limit: 256,
            block_cache_size: 0,
            max_levels: 3,
            compaction: CompactionOptions::SimpleLeveled(SimpleLeveledOptions {
                level0_file_num_compaction_trigger: 2,
                size_ratio_percent: 200,
            }),
            enable_wal: false,
            sync_writes: false,
        };
        let target = StoreTarget::new(config, layout(2, Budget::PerRegion, 200));
        for index in 0..200 {
            target.put(&key(index), b"value");
        }

        target.wait_for_background();

        let usages = target.store.region_usages();
        assert!(usages.iter().all(|usage| !usage.has_pending_compaction));
        assert!(
            target
                .sst_layout()
                .unwrap()
                .level_files
                .iter()
                .sum::<usize>()
                > 0
        );
        assert!(target.stats().unwrap().compaction_bytes_written > 0);
    }
}
