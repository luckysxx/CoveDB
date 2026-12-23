//! 管理者：一台机器上的一批 region，加上记着它们的元数据库。
//!
//! 名字沿用 TiKV 与 CockroachDB：一个 store 是一台机器（或一块盘）上的存储实例。
//!
//! # 打开
//!
//! 元数据库是权威，打开就是读出记录，再让磁盘上的目录与记录对齐：
//!
//! ```text
//! 打开 meta/，读出全部记录
//!   ├─ 没有任何记录 → 新库：按切分点建初始 region
//!   │    1. 检查切分点（不合法时什么都不做，返回 InvalidArgument）
//!   │    2. 删掉 regions/ 里上次建库失败留下的数字目录
//!   │    3. 建每个 region 的目录、打开 Db，同步 regions/
//!   │    4. 一个 MetaEdit 写下全部记录与下一个 ID —— 到这一步新库才算建成
//!   └─ 有记录 → 已有的库（切分点忽略）
//!        1. 检查状态正常的 region 是否恰好覆盖整个 key 空间
//!        2. 墓碑：删目录，再删记录
//!        3. 打开每个正常 region 的 Db；目录不在就是损坏
//!        4. 删掉 regions/ 里没有记录的数字目录；不认识的名字不碰
//! ```
//!
//! 整个建库是一个原子的 `MetaEdit`，所以"元数据库里没有记录"就说明是新库：建到一半崩溃，
//! 下次打开时从头再建一遍。
//!
//! # 读写
//!
//! 每个请求带着 [`RegionContext`]：冲着哪个 region、路由层以为它是哪个版本。
//!
//! ```text
//! Store::put(&ctx, key, value)
//!   按 ctx.region_id 在当前的表里找 region      找不到 → RegionNotFound
//!   Region::put(ctx.version, key, value)
//!     拿 region 的读锁
//!       版本号与当前记录不同                      → EpochNotMatch（带上当前记录）
//!       key 不在当前记录的范围里                  → KeyNotInRegion
//!       写进这个 region 的 Db
//!     放锁
//! ```
//!
//! 先查版本号再查范围：版本号不对时范围也是旧的，让路由层先刷新缓存。
//! `get`、`delete` 走同样的路径。
//!
//! 写批次只属于一个 region：版本号查一次，再逐条查 key，全部通过才交给这个 region 的
//! `Db::write_batch_opt`，整批是 WAL 里的一条记录。有一个 key 越界时整批都不写。
//! 跨 region 的批次由路由层拆开，各批之间不保证原子。
//!
//! # 扫描
//!
//! 每次扫描只针对一个 region，返回最多 `limit` 条，不返回游标：
//!
//! ```text
//! Store::scan(&ctx, start, end, limit)
//!   Region::scan(ctx.version, start, end, limit)
//!     拿读锁（一整批都在锁里）
//!       版本号不对                                → EpochNotMatch
//!       start 不在 [start_key, end_key) 里        → KeyNotInRegion（等于上界也算不在）
//!       end 裁到 region 的上界                    → 分裂后留在 Db 里的范围外的 key 读不到
//!       范围为空或 limit 为 0                     → 空的一批
//!       建引擎游标，读最多 limit 条，每条复制出来
//!     放锁
//! ```
//!
//! 跨 region 的扫描由客户端（路由层）一批批地要：不满 `limit` 条说明这个 region 扫完了，
//! 从它的上界接着找下一个 region；满了就从最后一个 key 的 `successor` 接着要。
//! 接口是"一个请求、一个回复"的形状，中间以后插进网络也不用改：游标持有引擎的内存表与
//! SST，交不到另一台机器上。

use std::collections::HashSet;
use std::fs::{self, File};
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use bytes::Bytes;
use lsm::db::Db;
use lsm::error::{Error as EngineError, Result as EngineResult};
use lsm::iterators::StorageIterator;
use lsm::lsm_storage::{LsmStorageOptions, WriteBatchRecord, WriteOptions};
use lsm::resources::{MemtableUsage, SharedOptions, SharedResources};
use lsm::stats::StatsSnapshot;

use crate::error::{Error, Result};
use crate::meta::{FIRST_REGION_ID, MetaEdit, MetaSnapshot, MetaStore};
use crate::region::{RegionContext, RegionId, RegionMeta, RegionState};
use crate::table::RegionTable;

/// 元数据库在根目录下的子目录名。
pub const META_DIR: &str = "meta";

/// 放各个 region 目录的子目录名。每个 region 一个 `regions/{id}/`。
pub const REGIONS_DIR: &str = "regions";

/// 打开 [`Store`] 的选项。
#[derive(Debug, Clone)]
pub struct StoreOptions {
    /// 每个 region 的 `Db` 用的选项。
    pub region_options: LsmStorageOptions,
    /// 全部 region 共用的资源有多少（现在是块缓存的总容量），不随 region 数变化。
    /// 元数据库不用它，有自己的一份。
    pub shared: SharedOptions,
    /// 建库时的切分点：n 个点切出 n + 1 个 region。必须非空、严格递增。
    /// 只在新建时使用，打开已有的库时忽略。
    pub initial_split_keys: Vec<Vec<u8>>,
}

/// 一个打开着的 region：它的记录与它的 `Db`。
pub struct Region {
    /// 当前的记录。读写请求拿读锁，在锁里检查版本号与范围、完成读写，读写之间可以并发；
    /// R03 的分裂拿写锁改记录，所以分裂插不进"检查"与"读写"之间。
    ///
    /// 记录必须放在锁里：调用方手里的 `Arc<Region>` 可能是分裂前拿到的，检查要看的是
    /// 现在的记录，不是拿到时的那份。
    meta: RwLock<RegionMeta>,
    db: Db,
}

impl Region {
    /// 把记录与打开的 `Db` 放在一起。
    pub(crate) fn new(meta: RegionMeta, db: Db) -> Self {
        Self {
            meta: RwLock::new(meta),
            db,
        }
    }

    /// 这个 region 当前记录的一份副本。拿到之后记录可能就变了，只能用来看，
    /// 不能拿来做"检查之后再读写"，那要用 [`Region::get`]、[`Region::put`] 这些方法。
    pub fn meta(&self) -> RegionMeta {
        // 锁中毒的处理同 `Store::table`。
        self.meta.read().unwrap().clone()
    }

    /// 这个 region 的引擎，不经过检查。只给测试用：绕过检查看数据落在了哪里。
    #[cfg(test)]
    pub(crate) fn db(&self) -> &Db {
        &self.db
    }

    /// 带检查地读一个 key：`version` 是请求带着的版本号。
    ///
    /// # Errors
    ///
    /// - 版本号不对：[`Error::EpochNotMatch`]。
    /// - key 不在范围里：[`Error::KeyNotInRegion`]。
    /// - 引擎出错：[`Error::Storage`]。
    pub fn get(&self, version: u64, key: &[u8]) -> Result<Option<Bytes>> {
        // 读锁的守卫要活到读完：检查与读之间不会插进分裂。
        let meta = self.meta.read().unwrap();
        check_request(&meta, version, key)?;
        let value = self.db.get(key)?;
        Ok(value)
    }

    /// 带检查地写入一条记录。错误同 [`Region::get`]。
    pub fn put(&self, version: u64, key: &[u8], value: &[u8]) -> Result<()> {
        let meta = self.meta.read().unwrap();
        check_request(&meta, version, key)?;
        self.db.put(key, value)?;
        Ok(())
    }

    /// 带检查地写入一批记录：整批要么都写下，要么都不写。`options.sync` 为真时，返回之前
    /// 把这个 region 的 WAL 同步到磁盘。
    ///
    /// 批次为空时只检查版本号，什么都不写（`sync` 为真时照样同步）。
    ///
    /// # Errors
    ///
    /// - 版本号不对：[`Error::EpochNotMatch`]。
    /// - 有 key 不在范围里：[`Error::KeyNotInRegion`]，带第一个越界的 key；整批都不写。
    /// - 引擎出错（例如某个 key 太长）：[`Error::Storage`]；整批都不写。
    pub fn write_batch<T: AsRef<[u8]>>(
        &self,
        version: u64,
        batch: &[WriteBatchRecord<T>],
        options: WriteOptions,
    ) -> Result<()> {
        // 全部 key 查完才写：边查边写的话，查到越界的那条时前面的已经写进去了。
        let meta = self.meta.read().unwrap();
        check_version(&meta, version)?;
        for record in batch {
            let key = match record {
                WriteBatchRecord::Put(key, _) => key,
                WriteBatchRecord::Delete(key) => key,
            };
            check_key(&meta, key.as_ref())?;
        }
        self.db.write_batch_opt(batch, options)?;
        Ok(())
    }

    /// 带检查地扫描 `[start, end)` 与这个 region 范围的交集，按 key 从小到大返回最多 `limit` 条。
    /// `end` 为 `None` 表示没有上界。已删除的 key 不出现。
    ///
    /// 返回的条数少于 `limit` 说明交集已经扫完。范围为空（`end` 不大于 `start`）或 `limit`
    /// 为 0 时返回空的 `Vec`，但版本号与 `start` 照样检查。
    ///
    /// # Errors
    ///
    /// - 版本号不对：[`Error::EpochNotMatch`]。
    /// - `start` 不在 region 的范围里，包括正好等于上界：[`Error::KeyNotInRegion`]。
    /// - 引擎出错：[`Error::Storage`]。
    // TODO: 支持反向扫描时，起点是上界本身，要像 TiKV 的 `check_key_in_region_inclusive`
    // 那样允许 `start` 等于上界（`components/raftstore/src/store/region_snapshot.rs` 的 `should_seekable`）。
    // TODO: 每条都从引擎游标复制一份、每批重新建一次引擎游标；先用基准量出开销再决定是否优化。
    pub fn scan(
        &self,
        version: u64,
        start: &[u8],
        end: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        // 一整批都在读锁里：检查、裁剪用的上界与读到的数据是同一时刻的范围。
        let meta = self.meta.read().unwrap();
        check_version(&meta, version)?;
        check_key(&meta, start)?;
        let end = match clip_end(end, meta.end_key.as_deref()) {
            Some(end) => {
                if end <= start {
                    return Ok(Vec::new());
                }
                Bound::Excluded(end)
            }
            None => Bound::Unbounded,
        };
        // limit 为 0 时不建游标：建游标要读每个相关 SST 的第一个块。
        if limit == 0 {
            return Ok(Vec::new());
        }
        let start = Bound::Included(start);
        let mut iter = self.db.scan(start, end)?;
        let mut results: Vec<(Bytes, Bytes)> = Vec::new();
        while iter.is_valid() && results.len() < limit {
            let key = Bytes::copy_from_slice(iter.key());
            let value = Bytes::copy_from_slice(iter.value());
            results.push((key, value));
            iter.next()?;
        }
        Ok(results)
    }

    /// 带检查地删除一个 key。错误同 [`Region::get`]。
    pub fn delete(&self, version: u64, key: &[u8]) -> Result<()> {
        let meta = self.meta.read().unwrap();
        check_request(&meta, version, key)?;
        self.db.delete(key)?;
        Ok(())
    }

    /// 这个 region 此刻的资源占用与计数器，给基准与排查问题时看。不检查版本号。
    ///
    /// 各项分别从引擎读出，不是同一时刻的快照：后台在 flush 或合并时，几项之间可能对不上。
    // TODO: 需要一致的引擎状态时（例如定时上报），在 engine 加一个一次读出的方法
    // （如 `Db::usage`），状态里的几项从同一次快照算出。
    pub fn usage(&self) -> RegionUsage {
        RegionUsage {
            meta: self.meta(),
            memtable_bytes: self.db.memtable_bytes(),
            imm_memtables: self.db.imm_memtable_count(),
            l0_ssts: self.db.l0_sstable_count(),
            level_ssts: self.db.level_sstable_counts(),
            has_pending_compaction: self.db.has_pending_compaction(),
            stats: self.db.stats(),
        }
    }
}

/// 一个 region 某一时刻的资源占用与计数器，由 [`Region::usage`] 读出。
///
/// R02 要把各 region 独占的资源改成共享，这些数字用来对比改动前后。已经共享的资源
/// （块缓存）不在这里，整个 store 的占用见 [`Store::block_cache_usage`]。
#[derive(Debug, Clone)]
pub struct RegionUsage {
    /// 读出时 region 的记录。
    pub meta: RegionMeta,
    /// 可写的与冻结的 memtable 一共多少字节，见 `Db::memtable_bytes`。
    pub memtable_bytes: usize,
    /// 还没有写成 SST 的冻结的 memtable 有几张。
    pub imm_memtables: usize,
    /// L0 有几个 SST。
    pub l0_ssts: usize,
    /// L1 往下各层（tiered 时是各个 tier）的 SST 个数，第 0 项是 L1。
    pub level_ssts: Vec<usize>,
    /// 后台还有没有要做的合并，见 `Db::has_pending_compaction`。
    pub has_pending_compaction: bool,
    /// 引擎计数器的当前值。
    pub stats: StatsSnapshot,
}

/// 检查一个单 key 的请求能不能在 `meta` 这个 region 上做：先比版本号，再看 key 在不在
/// 范围里。错误见 [`check_version`] 与 [`check_key`]。
///
/// 调用方要拿着 region 的锁调用它，并在放锁之前完成读写。
fn check_request(meta: &RegionMeta, version: u64, key: &[u8]) -> Result<()> {
    check_version(meta, version)?;
    check_key(meta, key)
}

/// 请求带着的版本号是否与 region 当前的版本号相同。
///
/// # Errors
///
/// 不同时返回 [`Error::EpochNotMatch`]，带上 `meta` 的副本。
fn check_version(meta: &RegionMeta, version: u64) -> Result<()> {
    if meta.version != version {
        return Err(Error::EpochNotMatch {
            requested: version,
            current: meta.clone(),
        });
    }
    Ok(())
}

/// `key` 是否在 region 的范围里。
///
/// # Errors
///
/// 不在时返回 [`Error::KeyNotInRegion`]，带上 `key` 与 `meta` 的副本。
fn check_key(meta: &RegionMeta, key: &[u8]) -> Result<()> {
    if !meta.contains(key) {
        return Err(Error::KeyNotInRegion {
            key: key.to_vec(),
            region: meta.clone(),
        });
    }
    Ok(())
}

/// 请求的上界与 region 的上界取较小的一个，`None` 表示没有上界（比任何 key 都大）。
///
/// 返回值借自两个参数之一，所以三者用同一个生命周期 `'a`：返回的引用不能比两个参数活得更久。
fn clip_end<'a>(request_end: Option<&'a [u8]>, region_end: Option<&'a [u8]>) -> Option<&'a [u8]> {
    match (request_end, region_end) {
        (None, None) => None,
        (Some(end), None) | (None, Some(end)) => Some(end),
        (Some(request_end), Some(region_end)) => Some(request_end.min(region_end)),
    }
}

/// 一台机器上的一批 region。
pub struct Store {
    meta_store: MetaStore,
    /// 全部 region 共用的资源，每个 region 的 `Db` 打开时拿一份指针。
    resources: Arc<SharedResources>,
    /// 当前的 region 表。锁只保护"当前是哪一张"：读的时候复制出 `Arc` 就放锁，
    /// 之后在这张不会再变的表上查；R03 分裂时建一张新表，拿写锁换上去。
    ///
    /// 和 `LsmStorage` 的 `state` 是同一种做法。
    // TODO: 读锁成为瓶颈时可以换成 arc-swap 的 `ArcSwap`，只改这个字段与 `table()`；先用基准确认。
    table: RwLock<Arc<RegionTable>>,
}

impl Store {
    /// 在 `path` 打开 store；元数据库里没有记录时按 `options.initial_split_keys` 新建。
    ///
    /// # Errors
    ///
    /// 都是 [`Error::Storage`]，里面是：
    ///
    /// - 新建时切分点不合法：[`EngineError::InvalidArgument`]，磁盘上不建任何 region。
    /// - 记录没有恰好覆盖整个 key 空间、记录在而目录不在：[`EngineError::Corruption`]。
    pub fn open(path: &Path, options: StoreOptions) -> Result<Self> {
        // `?` 只会往外转一层：io::Error 要先变成引擎的错误，再由 `?` 变成 `Error::Storage`。
        fs::create_dir_all(path.join(REGIONS_DIR)).map_err(EngineError::from)?;
        let meta_store = MetaStore::open(&path.join(META_DIR))?;
        let snapshot = meta_store.load()?;
        let resources = Arc::new(SharedResources::new(options.shared.clone()));
        let regions = if snapshot.regions.is_empty() {
            bootstrap(path, &meta_store, &options, &resources)?
        } else {
            recover(path, &meta_store, snapshot, &options, &resources)?
        };
        let table = RegionTable::new(regions);
        Ok(Self {
            meta_store,
            resources,
            table: RwLock::new(Arc::new(table)),
        })
    }

    /// 当前的 region 表：拿读锁、复制 `Arc`、放锁。之后在它上面查找不再持锁。
    pub fn table(&self) -> Arc<RegionTable> {
        // 锁中毒说明某个线程拿着写锁时 panic 了，表可能处在一半的状态，跟着停下。
        let guard = self.table.read().unwrap();
        Arc::clone(&guard)
    }

    /// 按 ID 找一个状态正常的 region，见 [`RegionTable::get`]。
    pub fn region(&self, id: RegionId) -> Option<Arc<Region>> {
        self.table().get(id)
    }

    /// 找 `key` 所在的 region，见 [`RegionTable::locate`]。
    ///
    /// # Panics
    ///
    /// 同 [`RegionTable::locate`]。
    pub fn locate(&self, key: &[u8]) -> Arc<Region> {
        self.table().locate(key)
    }

    /// 包含 `key` 的 region 当前的记录，给客户端（路由层）填缓存用。
    ///
    /// 返回的是记录的副本而不是 `Arc<Region>`：客户端以后隔着网络，只能拿到数据。
    /// 对应 TiKV 体系里 PD 的 `GetRegion`；现在 `Store` 自己就是权威，由它回答。
    ///
    /// # Panics
    ///
    /// 同 [`RegionTable::locate`]。
    pub fn region_by_key(&self, key: &[u8]) -> RegionMeta {
        self.locate(key).meta()
    }

    /// 全部状态正常的 region 的 ID，从小到大。
    pub fn region_ids(&self) -> Vec<RegionId> {
        self.table().region_ids()
    }

    /// 全部状态正常的 region 各自的资源占用，按 region ID 从小到大。见 [`Region::usage`]。
    ///
    /// 元数据库不算在内：它的写入不是用户的数据。
    pub fn region_usages(&self) -> Vec<RegionUsage> {
        let mut usages = Vec::new();
        let table = self.table.read().unwrap();
        for region in table.regions() {
            usages.push(region.usage());
        }
        usages.sort_unstable_by_key(|usage| usage.meta.id);
        usages
    }

    /// 全部 region 共用的块缓存里现在有几个块、一共多少字节，见
    /// [`SharedResources::block_cache_usage`]。元数据库不用它，不算在内。
    pub fn block_cache_usage(&self) -> (u64, u64) {
        self.resources.block_cache_usage()
    }

    /// 全部 region 合计的 memtable 内存占用（总字节与可写字节），见
    /// [`SharedResources::memtable_usage`]。元数据库不用它，不算在内。
    pub fn memtable_usage(&self) -> MemtableUsage {
        self.resources.memtable_usage()
    }

    /// 带检查地读一个 key：按 `ctx.region_id` 找到 region，再交给 [`Region::get`]。
    ///
    /// # Errors
    ///
    /// - region 不在当前的表里：[`Error::RegionNotFound`]。
    /// - 其余同 [`Region::get`]。
    pub fn get(&self, ctx: &RegionContext, key: &[u8]) -> Result<Option<Bytes>> {
        let region = self.region_for(ctx)?;
        let version = ctx.version;
        region.get(version, key)
    }

    /// 带检查地写入一条记录。错误同 [`Store::get`]。
    pub fn put(&self, ctx: &RegionContext, key: &[u8], value: &[u8]) -> Result<()> {
        let region = self.region_for(ctx)?;
        let version = ctx.version;
        region.put(version, key, value)
    }

    /// 带检查地删除一个 key。错误同 [`Store::get`]。
    pub fn delete(&self, ctx: &RegionContext, key: &[u8]) -> Result<()> {
        let region = self.region_for(ctx)?;
        let version = ctx.version;
        region.delete(version, key)
    }

    /// 带检查地写入一批记录：按 `ctx.region_id` 找到 region，再交给 [`Region::write_batch`]。
    /// 一批里的 key 必须都在这个 region 里。
    ///
    /// # Errors
    ///
    /// - region 不在当前的表里：[`Error::RegionNotFound`]。
    /// - 其余同 [`Region::write_batch`]。
    pub fn write_batch<T: AsRef<[u8]>>(
        &self,
        ctx: &RegionContext,
        batch: &[WriteBatchRecord<T>],
        options: WriteOptions,
    ) -> Result<()> {
        let region = self.region_for(ctx)?;
        let version = ctx.version;
        region.write_batch(version, batch, options)
    }

    /// 带检查地扫描一个 region：按 `ctx.region_id` 找到 region，再交给 [`Region::scan`]。
    ///
    /// # Errors
    ///
    /// - region 不在当前的表里：[`Error::RegionNotFound`]。
    /// - 其余同 [`Region::scan`]。
    pub fn scan(
        &self,
        ctx: &RegionContext,
        start: &[u8],
        end: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        let region = self.region_for(ctx)?;
        let version = ctx.version;
        region.scan(version, start, end, limit)
    }

    /// 关闭全部 region，再关闭元数据库。
    ///
    /// 某个 region 关闭失败时其余的照样关闭，返回遇到的第一个错误。
    pub fn close(&self) -> Result<()> {
        let mut first_error = None;
        let table = self.table();
        for region in table.regions() {
            if let Err(error) = region.db.close() {
                first_error.get_or_insert(error);
            }
        }
        if let Err(error) = self.meta_store.close() {
            first_error.get_or_insert(error);
        }
        match first_error {
            Some(error) => Err(error.into()),
            None => Ok(()),
        }
    }

    /// 按 `ctx.region_id` 在当前的表里找 region；不在表里时返回 [`Error::RegionNotFound`]。
    fn region_for(&self, ctx: &RegionContext) -> Result<Arc<Region>> {
        let region_id = ctx.region_id;
        let optional_region = self.region(region_id);
        optional_region.ok_or(Error::RegionNotFound(region_id))
    }
}

/// 某个 region 的目录：`{根目录}/regions/{id}`。
pub fn region_dir(root: &Path, id: RegionId) -> PathBuf {
    root.join(REGIONS_DIR).join(id.0.to_string())
}

/// 新建：按切分点建初始 region，最后一次写下全部记录。
fn bootstrap(
    root: &Path,
    meta_store: &MetaStore,
    options: &StoreOptions,
    resources: &Arc<SharedResources>,
) -> EngineResult<Vec<Region>> {
    // 先检查切分点，不合法时磁盘上什么都没动。
    let metas = initial_regions(&options.initial_split_keys)?;

    // 上次建到一半崩溃时留下的目录：那时记录还没写下，它们不算数。
    let regions_dir = root.join(REGIONS_DIR);
    remove_orphan_dirs(&regions_dir, &HashSet::new())?;

    let mut regions = Vec::new();
    for meta in &metas {
        let db = Db::open(
            &region_dir(root, meta.id),
            options.region_options.clone(),
            Arc::clone(resources),
        )?;
        regions.push(Region::new(meta.clone(), db));
    }
    // 目录先落盘，再写记录：记录在、目录不在的情况就不会出现。
    sync_dir(&regions_dir)?;

    let last_id = metas.last().expect("至少有一个 region").id;
    let edit = MetaEdit {
        put_regions: metas,
        delete_regions: vec![],
        next_region_id: Some(RegionId(last_id.0 + 1)),
    };
    meta_store.apply(&edit)?;
    Ok(regions)
}

/// 打开已有的库：以记录为准，处理墓碑、打开 region、清理残留目录。
fn recover(
    root: &Path,
    meta_store: &MetaStore,
    snapshot: MetaSnapshot,
    options: &StoreOptions,
    resources: &Arc<SharedResources>,
) -> EngineResult<Vec<Region>> {
    // 在打开任何一个 Db 之前就发现记录有问题。
    check_coverage(&snapshot.regions)?;

    // 墓碑：先删目录（可能上次已经删了），再删记录。崩在中间时，下次打开接着做。
    let mut tombstones = Vec::new();
    for meta in &snapshot.regions {
        if meta.state == RegionState::Tombstone {
            remove_dir_if_exists(&region_dir(root, meta.id))?;
            tombstones.push(meta.id);
        }
    }
    if !tombstones.is_empty() {
        let edit = MetaEdit {
            delete_regions: tombstones,
            ..MetaEdit::default()
        };
        meta_store.apply(&edit)?;
    }

    let mut regions = Vec::new();
    let mut keep = HashSet::new();
    for meta in snapshot.regions {
        if meta.state != RegionState::Normal {
            continue;
        }
        let db = open_region(
            &region_dir(root, meta.id),
            options.region_options.clone(),
            Arc::clone(resources),
        )?;
        keep.insert(meta.id);
        regions.push(Region::new(meta, db));
    }

    remove_orphan_dirs(&root.join(REGIONS_DIR), &keep)?;
    Ok(regions)
}

/// 按切分点生成新库的 region 记录：n 个点切出 n + 1 个，ID 从 [`FIRST_REGION_ID`] 起连续，
/// 版本号都是 1，状态正常；第一个的下界为空，最后一个没有上界。
///
/// # Errors
///
/// 切分点里有空 key（空 key 是第一个 region 的下界，不能拿来切），或者没有严格递增
/// （没排好序、有重复）时返回 [`EngineError::InvalidArgument`]。
pub fn initial_regions(split_keys: &[Vec<u8>]) -> EngineResult<Vec<RegionMeta>> {
    // 每个切分点都要严格大于前一个。"前一个"从空 key 开始，所以空 key 与重复也一并拒绝。
    let mut last_key: &[u8] = &[];
    for (i, key) in split_keys.iter().enumerate() {
        if key.as_slice() <= last_key {
            return Err(EngineError::InvalidArgument(format!(
                "第 {i} 个切分点 {key:?} 不大于前一个 {last_key:?}：切分点不能为空，且必须严格递增"
            )));
        }
        last_key = key;
    }

    // n 个切分点切出 n + 1 个 region：第 i 个是 [split_keys[i - 1], split_keys[i])，
    // 第一个的下界为空，最后一个没有上界。
    let region_count = split_keys.len() + 1;
    let mut regions = Vec::with_capacity(region_count);
    for i in 0..region_count {
        let start_key = if i == 0 {
            Vec::new()
        } else {
            split_keys[i - 1].clone()
        };
        let end_key = if i == split_keys.len() {
            None
        } else {
            Some(split_keys[i].clone())
        };
        regions.push(RegionMeta {
            id: RegionId(FIRST_REGION_ID.0 + i as u64),
            start_key,
            end_key,
            version: 1,
            state: RegionState::Normal,
        });
    }
    Ok(regions)
}

/// 检查状态正常的 region 是否恰好覆盖整个 key 空间：按下界排好后，第一个的下界为空，
/// 每个的上界等于下一个的下界，最后一个没有上界，此外都有上界。墓碑不参与检查。
///
/// `regions` 的顺序不限（元数据库读出来是按 ID 排的，与范围的顺序无关）。
///
/// # Errors
///
/// 没有状态正常的 region、有空洞、有重叠、首尾不对时返回 [`EngineError::Corruption`]。
pub fn check_coverage(regions: &[RegionMeta]) -> EngineResult<()> {
    let mut metas = Vec::new();
    for meta in regions {
        if meta.state == RegionState::Normal {
            metas.push(meta);
        }
    }
    if metas.is_empty() {
        return Err(EngineError::Corruption("没有正常的region".to_string()));
    }
    metas.sort_by(|a, b| a.start_key.cmp(&b.start_key));
    let mut expected_start: Vec<u8> = Vec::new();
    for i in 0..metas.len() {
        if metas[i].start_key != expected_start {
            return Err(EngineError::Corruption(format!(
                "region {} 的下界是 {:?}，应为 {:?}：中间有空洞或重叠",
                metas[i].id.0, metas[i].start_key, expected_start
            )));
        }
        if i != metas.len() - 1 {
            let Some(end_key) = &metas[i].end_key else {
                return Err(EngineError::Corruption(format!(
                    "region {} 没有上界，但按下界排在它后面还有 region",
                    metas[i].id.0
                )));
            };
            if end_key <= &expected_start {
                return Err(EngineError::Corruption(format!(
                    "region {} 的范围是空的：上界 {:?} 不大于下界 {:?}",
                    metas[i].id.0, end_key, expected_start
                )));
            }
            expected_start = end_key.clone();
        } else if let Some(end_key) = &metas[i].end_key {
            return Err(EngineError::Corruption(format!(
                "region {} 是最后一个，却有上界 {:?}",
                metas[i].id.0, end_key
            )));
        }
    }
    Ok(())
}

/// 删掉 `regions_dir` 下名字是 region ID、ID 又不在 `keep` 里的目录。
///
/// 只删自己会建的东西：名字必须与 [`region_dir`] 写出的一模一样（十进制、没有前导零），
/// 而且是目录。其他文件与目录（例如 macOS 的 `.DS_Store`）原样留着。
fn remove_orphan_dirs(regions_dir: &Path, keep: &HashSet<RegionId>) -> EngineResult<()> {
    for entry in fs::read_dir(regions_dir)? {
        let entry = entry?;
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };
        let Ok(id) = name.parse::<u64>() else {
            continue;
        };
        if id.to_string() != name {
            continue;
        }
        if !entry.file_type()?.is_dir() {
            continue;
        }
        if keep.contains(&RegionId(id)) {
            continue;
        }
        fs::remove_dir_all(entry.path())?;
    }
    Ok(())
}

/// 打开一个已有 region 的 `Db`。
///
/// 目录必须已经存在：`Db::open` 遇到不存在的目录会新建一个空的数据库，在这里那意味着
/// 这个 region 的数据悄悄没了。
///
/// # Errors
///
/// 目录不存在时返回 [`EngineError::Corruption`]；其余同 `Db::open`。
fn open_region(
    dir: &Path,
    options: LsmStorageOptions,
    resources: Arc<SharedResources>,
) -> EngineResult<Db> {
    match fs::metadata(dir) {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(EngineError::Corruption(format!(
                "region目录 {} 不存在",
                dir.display()
            )));
        }
        Err(error) => return Err(error.into()),
    }
    Db::open(dir, options, resources)
}

/// 删掉一个目录及其中的全部内容；目录本来就不在时什么都不做。
fn remove_dir_if_exists(dir: &Path) -> EngineResult<()> {
    match fs::remove_dir_all(dir) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// 同步一个目录：目录里新建、删除的条目在断电后也还在（或者也不在）。
fn sync_dir(dir: &Path) -> EngineResult<()> {
    File::open(dir)?.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use lsm::compaction::CompactionOptions;

    /// 测试用的 region 选项：表很小，不自动合并。
    fn test_options(split_keys: &[&[u8]]) -> StoreOptions {
        StoreOptions {
            region_options: LsmStorageOptions {
                memtable_size_limit: 4096,
                block_size: 256,
                target_sst_size: 4096,
                max_levels: 1,
                compaction: CompactionOptions::NoCompaction,
                enable_wal: true,
            },
            shared: SharedOptions::default(),
            initial_split_keys: split_keys.iter().map(|key| key.to_vec()).collect(),
        }
    }

    /// 测试用的记录：范围 `[start, end)`，版本 1。
    fn region(id: u64, start: &[u8], end: Option<&[u8]>, state: RegionState) -> RegionMeta {
        RegionMeta {
            id: RegionId(id),
            start_key: start.to_vec(),
            end_key: end.map(|end| end.to_vec()),
            version: 1,
            state,
        }
    }

    fn normal(id: u64, start: &[u8], end: Option<&[u8]>) -> RegionMeta {
        region(id, start, end, RegionState::Normal)
    }

    // ---- initial_regions ----

    // 没有切分点时只有一个 region，覆盖整个 key 空间。
    #[test]
    fn no_split_keys_gives_one_region() {
        let metas = initial_regions(&[]).unwrap();
        assert_eq!(metas, vec![normal(1, b"", None)]);
    }

    // 两个切分点切出三个 region，ID 从 1 起连续，首尾正确。
    #[test]
    fn split_keys_give_adjacent_regions() {
        let metas = initial_regions(&[b"g".to_vec(), b"p".to_vec()]).unwrap();
        let expected = vec![
            normal(1, b"", Some(b"g")),
            normal(2, b"g", Some(b"p")),
            normal(3, b"p", None),
        ];
        assert_eq!(metas, expected);
    }

    // 空 key、没排好序、有重复的切分点都返回 InvalidArgument。
    #[test]
    fn invalid_split_keys_are_rejected() {
        let cases: Vec<Vec<Vec<u8>>> = vec![
            vec![b"".to_vec()],
            vec![b"g".to_vec(), b"".to_vec()],
            vec![b"p".to_vec(), b"g".to_vec()],
            vec![b"g".to_vec(), b"g".to_vec()],
        ];
        for keys in cases {
            let result = initial_regions(&keys);
            assert!(
                matches!(result, Err(EngineError::InvalidArgument(_))),
                "{keys:?}: {result:?}"
            );
        }
    }

    // ---- check_coverage ----

    // 恰好覆盖时通过，与传入的顺序无关。
    #[test]
    fn coverage_accepts_any_order() {
        let regions = vec![
            normal(1, b"p", None),
            normal(2, b"", Some(b"g")),
            normal(3, b"g", Some(b"p")),
        ];
        check_coverage(&regions).unwrap();
        check_coverage(&[normal(7, b"", None)]).unwrap();
    }

    // 墓碑不参与检查：与正常 region 重叠也没关系。
    #[test]
    fn coverage_ignores_tombstones() {
        let regions = vec![
            normal(1, b"", None),
            region(2, b"g", Some(b"p"), RegionState::Tombstone),
        ];
        check_coverage(&regions).unwrap();
    }

    // 空洞、重叠、首尾不对、没有正常 region，都返回 Corruption。
    #[test]
    fn coverage_rejects_broken_layouts() {
        let cases: Vec<(&str, Vec<RegionMeta>)> = vec![
            ("没有 region", vec![]),
            (
                "只有墓碑",
                vec![region(1, b"", None, RegionState::Tombstone)],
            ),
            (
                "空洞",
                vec![normal(1, b"", Some(b"g")), normal(2, b"h", None)],
            ),
            (
                "重叠",
                vec![normal(1, b"", Some(b"h")), normal(2, b"g", None)],
            ),
            ("下界不为空", vec![normal(1, b"a", None)]),
            ("最后一个有上界", vec![normal(1, b"", Some(b"z"))]),
            (
                "中间没有上界",
                vec![normal(1, b"", None), normal(2, b"g", None)],
            ),
        ];
        for (name, regions) in cases {
            let result = check_coverage(&regions);
            assert!(
                matches!(result, Err(EngineError::Corruption(_))),
                "{name}: {result:?}"
            );
        }
    }

    // ---- remove_orphan_dirs ----

    // 只删名字是 ID、又不在 keep 里的目录；其余文件与目录原样留着。
    #[test]
    fn orphan_dirs_removed_unknown_kept() {
        let dir = tempfile::tempdir().unwrap();
        let regions_dir = dir.path();
        for name in ["1", "2", "3", "02", "abc"] {
            fs::create_dir(regions_dir.join(name)).unwrap();
        }
        fs::write(regions_dir.join("2").join("000001.sst"), b"x").unwrap();
        fs::write(regions_dir.join(".DS_Store"), b"x").unwrap();
        fs::write(regions_dir.join("4"), b"a file, not a region").unwrap();

        let keep: HashSet<RegionId> = [RegionId(1)].into_iter().collect();
        remove_orphan_dirs(regions_dir, &keep).unwrap();

        assert!(regions_dir.join("1").is_dir());
        assert!(!regions_dir.join("2").exists());
        assert!(!regions_dir.join("3").exists());
        assert!(regions_dir.join("02").is_dir());
        assert!(regions_dir.join("abc").is_dir());
        assert!(regions_dir.join(".DS_Store").is_file());
        assert!(regions_dir.join("4").is_file());
    }

    // ---- Store::open ----

    // 新建时按切分点建出 region：目录都在，记录与下一个 ID 写进了元数据库。
    #[test]
    fn bootstrap_creates_regions() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path(), test_options(&[b"g", b"p"])).unwrap();
        assert_eq!(
            store.region_ids(),
            vec![RegionId(1), RegionId(2), RegionId(3)]
        );
        assert_eq!(
            store.region(RegionId(2)).unwrap().meta(),
            normal(2, b"g", Some(b"p"))
        );
        for id in 1..=3 {
            assert!(region_dir(dir.path(), RegionId(id)).is_dir());
        }
        store.close().unwrap();

        let meta_store = MetaStore::open(&dir.path().join(META_DIR)).unwrap();
        let snapshot = meta_store.load().unwrap();
        assert_eq!(snapshot.regions.len(), 3);
        assert_eq!(snapshot.next_region_id, RegionId(4));
    }

    // 重新打开时 region 与其中的数据都在；换了切分点也被忽略。
    #[test]
    fn reopen_keeps_regions_and_data() {
        let dir = tempfile::tempdir().unwrap();
        {
            let store = Store::open(dir.path(), test_options(&[b"m"])).unwrap();
            let right = store.region(RegionId(2)).unwrap();
            right.db().put(b"zebra", b"stripes").unwrap();
            store.close().unwrap();
        }

        let store = Store::open(dir.path(), test_options(&[b"c", b"x"])).unwrap();
        assert_eq!(store.region_ids(), vec![RegionId(1), RegionId(2)]);
        let right = store.region(RegionId(2)).unwrap();
        assert_eq!(right.meta(), normal(2, b"m", None));
        let value = right.db().get(b"zebra").unwrap();
        assert_eq!(value.as_deref(), Some(&b"stripes"[..]));
    }

    // 新建时切分点不合法：返回 InvalidArgument，不建 region；之后用合法的切分点还能建。
    #[test]
    fn bootstrap_with_invalid_keys_creates_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let result = Store::open(dir.path(), test_options(&[b"p", b"g"]));
        assert!(matches!(
            result,
            Err(Error::Storage(EngineError::InvalidArgument(_)))
        ));
        assert!(!region_dir(dir.path(), RegionId(1)).exists());

        let store = Store::open(dir.path(), test_options(&[b"g"])).unwrap();
        assert_eq!(store.region_ids(), vec![RegionId(1), RegionId(2)]);
    }

    // 上次建库没写下记录就崩了：留下的目录被删掉，重新建出空的 region。
    #[test]
    fn bootstrap_removes_leftover_dirs() {
        let dir = tempfile::tempdir().unwrap();
        let leftover = region_dir(dir.path(), RegionId(1));
        fs::create_dir_all(&leftover).unwrap();
        fs::write(leftover.join("junk"), b"from a crashed bootstrap").unwrap();

        let store = Store::open(dir.path(), test_options(&[])).unwrap();
        assert_eq!(store.region_ids(), vec![RegionId(1)]);
        assert!(!leftover.join("junk").exists());
    }

    // 记录在而目录不在：返回 Corruption，也不会悄悄建出一个空目录。
    #[test]
    fn missing_region_dir_is_corruption() {
        let dir = tempfile::tempdir().unwrap();
        {
            let store = Store::open(dir.path(), test_options(&[b"m"])).unwrap();
            store.close().unwrap();
        }
        let missing = region_dir(dir.path(), RegionId(2));
        fs::remove_dir_all(&missing).unwrap();

        let result = Store::open(dir.path(), test_options(&[]));
        assert!(matches!(
            result,
            Err(Error::Storage(EngineError::Corruption(_)))
        ));
        assert!(!missing.exists());
    }

    // 墓碑的目录与记录在打开时都被删掉，正常的 region 不受影响。
    #[test]
    fn tombstone_is_cleaned_up() {
        let dir = tempfile::tempdir().unwrap();
        {
            let store = Store::open(dir.path(), test_options(&[])).unwrap();
            store.close().unwrap();
        }
        let dead_dir = region_dir(dir.path(), RegionId(9));
        fs::create_dir_all(&dead_dir).unwrap();
        {
            let meta_store = MetaStore::open(&dir.path().join(META_DIR)).unwrap();
            let edit = MetaEdit {
                put_regions: vec![region(9, b"g", Some(b"p"), RegionState::Tombstone)],
                ..MetaEdit::default()
            };
            meta_store.apply(&edit).unwrap();
            meta_store.close().unwrap();
        }

        let store = Store::open(dir.path(), test_options(&[])).unwrap();
        assert_eq!(store.region_ids(), vec![RegionId(1)]);
        assert!(!dead_dir.exists());
        store.close().unwrap();

        let meta_store = MetaStore::open(&dir.path().join(META_DIR)).unwrap();
        let ids: Vec<RegionId> = meta_store
            .load()
            .unwrap()
            .regions
            .iter()
            .map(|meta| meta.id)
            .collect();
        assert_eq!(ids, vec![RegionId(1)]);
    }

    // 已有的库里，没有记录的数字目录被删掉，不认识的文件留着。
    #[test]
    fn reopen_removes_orphans_keeps_unknown() {
        let dir = tempfile::tempdir().unwrap();
        {
            let store = Store::open(dir.path(), test_options(&[])).unwrap();
            store.close().unwrap();
        }
        let orphan = region_dir(dir.path(), RegionId(5));
        fs::create_dir_all(&orphan).unwrap();
        let ds_store = dir.path().join(REGIONS_DIR).join(".DS_Store");
        fs::write(&ds_store, b"x").unwrap();

        let store = Store::open(dir.path(), test_options(&[])).unwrap();
        assert_eq!(store.region_ids(), vec![RegionId(1)]);
        assert!(!orphan.exists());
        assert!(ds_store.is_file());
    }

    // 打开后按 key 与按范围都找得到 region，重新打开后也一样。
    #[test]
    fn store_locates_regions_by_key() {
        let dir = tempfile::tempdir().unwrap();
        {
            let store = Store::open(dir.path(), test_options(&[b"g", b"p"])).unwrap();
            assert_eq!(store.locate(b"hello").meta().id, RegionId(2));
            store.close().unwrap();
        }
        let store = Store::open(dir.path(), test_options(&[])).unwrap();
        assert_eq!(store.locate(b"apple").meta().id, RegionId(1));
        assert_eq!(store.locate(b"zebra").meta().id, RegionId(3));
        let found = store.table().overlapping(b"f", Some(b"q"));
        let ids: Vec<RegionId> = found.iter().map(|region| region.meta().id).collect();
        assert_eq!(ids, vec![RegionId(1), RegionId(2), RegionId(3)]);
    }

    // 元数据库里的范围有重叠：打开时返回 Corruption。
    #[test]
    fn broken_coverage_is_corruption() {
        let dir = tempfile::tempdir().unwrap();
        {
            let store = Store::open(dir.path(), test_options(&[])).unwrap();
            store.close().unwrap();
        }
        // 目录也建好，让打开 region 本身不会出错，只有覆盖检查能发现问题。
        fs::create_dir_all(region_dir(dir.path(), RegionId(2))).unwrap();
        {
            let meta_store = MetaStore::open(&dir.path().join(META_DIR)).unwrap();
            let edit = MetaEdit {
                put_regions: vec![normal(2, b"g", None)],
                ..MetaEdit::default()
            };
            meta_store.apply(&edit).unwrap();
            meta_store.close().unwrap();
        }

        let result = Store::open(dir.path(), test_options(&[]));
        assert!(matches!(
            result,
            Err(Error::Storage(EngineError::Corruption(_)))
        ));
    }

    // ---- 带检查的读写 ----

    /// 请求带着的 region ID 与版本号。
    fn ctx(id: u64, version: u64) -> RegionContext {
        RegionContext {
            region_id: RegionId(id),
            version,
        }
    }

    /// 绕过检查，直接看某个 region 的 Db 里有没有这个 key。
    fn raw_get(store: &Store, id: u64, key: &[u8]) -> Option<Bytes> {
        store.region(RegionId(id)).unwrap().db().get(key).unwrap()
    }

    // 版本号与范围都对时，写入、读出、删除都正常，数据落在对应 region 自己的 Db 里。
    #[test]
    fn checked_put_get_delete() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path(), test_options(&[b"g", b"p"])).unwrap();

        store.put(&ctx(1, 1), b"apple", b"red").unwrap();
        store.put(&ctx(2, 1), b"hello", b"world").unwrap();
        store.put(&ctx(3, 1), b"zebra", b"stripes").unwrap();

        let value = store.get(&ctx(2, 1), b"hello").unwrap();
        assert_eq!(value.as_deref(), Some(&b"world"[..]));
        assert_eq!(raw_get(&store, 2, b"hello").as_deref(), Some(&b"world"[..]));
        assert_eq!(raw_get(&store, 1, b"hello"), None);
        assert_eq!(
            raw_get(&store, 3, b"zebra").as_deref(),
            Some(&b"stripes"[..])
        );

        store.delete(&ctx(2, 1), b"hello").unwrap();
        assert_eq!(store.get(&ctx(2, 1), b"hello").unwrap(), None);
        assert_eq!(store.get(&ctx(2, 1), b"never").unwrap(), None);
    }

    // 范围的两端：下界上的 key 可以写，上界上的 key 属于下一个 region。
    #[test]
    fn region_bounds_are_start_inclusive_end_exclusive() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path(), test_options(&[b"g", b"p"])).unwrap();

        store.put(&ctx(2, 1), b"g", b"start").unwrap();
        store.put(&ctx(3, 1), b"p", b"next start").unwrap();
        let result = store.put(&ctx(2, 1), b"p", b"end");
        assert!(
            matches!(result, Err(Error::KeyNotInRegion { .. })),
            "{result:?}"
        );
    }

    // 版本号不对：读、写、删除都返回 EpochNotMatch，带着请求的版本号与 region 当前的记录，什么都没写。
    #[test]
    fn stale_version_is_epoch_not_match() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path(), test_options(&[b"g", b"p"])).unwrap();
        store.put(&ctx(2, 1), b"hello", b"old").unwrap();

        for version in [0, 2, u64::MAX] {
            let results = [
                store.put(&ctx(2, version), b"hello", b"new").map(|_| None),
                store.delete(&ctx(2, version), b"hello").map(|_| None),
                store.get(&ctx(2, version), b"hello"),
            ];
            for result in results {
                match result {
                    Err(Error::EpochNotMatch { requested, current }) => {
                        assert_eq!(requested, version);
                        assert_eq!(current, normal(2, b"g", Some(b"p")));
                    }
                    other => panic!("版本 {version}：应为 EpochNotMatch，实际是 {other:?}"),
                }
            }
        }
        assert_eq!(raw_get(&store, 2, b"hello").as_deref(), Some(&b"old"[..]));
    }

    // key 不在范围里：读、写、删除都返回 KeyNotInRegion，带着 key 与 region 当前的记录，什么都没写。
    #[test]
    fn key_outside_region_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path(), test_options(&[b"g", b"p"])).unwrap();
        store.put(&ctx(1, 1), b"apple", b"red").unwrap();

        for key in [&b"apple"[..], b"f", b"p", b"zebra"] {
            let results = [
                store.put(&ctx(2, 1), key, b"wrong").map(|_| None),
                store.delete(&ctx(2, 1), key).map(|_| None),
                store.get(&ctx(2, 1), key),
            ];
            for result in results {
                match result {
                    Err(Error::KeyNotInRegion { key: found, region }) => {
                        assert_eq!(found, key);
                        assert_eq!(region, normal(2, b"g", Some(b"p")));
                    }
                    other => panic!("{key:?}：应为 KeyNotInRegion，实际是 {other:?}"),
                }
            }
            assert_eq!(raw_get(&store, 2, key), None, "{key:?}");
        }
        // 写错 region 的删除也没有落进别的 region。
        assert_eq!(raw_get(&store, 1, b"apple").as_deref(), Some(&b"red"[..]));
    }

    // 版本号和范围都不对时先报版本号：路由层的缓存旧了，范围也跟着是旧的。
    #[test]
    fn version_is_checked_before_range() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path(), test_options(&[b"g", b"p"])).unwrap();
        let result = store.put(&ctx(2, 7), b"zebra", b"x");
        assert!(
            matches!(result, Err(Error::EpochNotMatch { requested: 7, .. })),
            "{result:?}"
        );
    }

    // 不在表里的 region ID：读、写、删除都返回 RegionNotFound，带着那个 ID。
    #[test]
    fn unknown_region_is_not_found() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path(), test_options(&[b"g"])).unwrap();
        let results = [
            store.put(&ctx(99, 1), b"hello", b"x").map(|_| None),
            store.delete(&ctx(99, 1), b"hello").map(|_| None),
            store.get(&ctx(99, 1), b"hello"),
        ];
        for result in results {
            assert!(
                matches!(result, Err(Error::RegionNotFound(RegionId(99)))),
                "{result:?}"
            );
        }
    }

    // 引擎拒绝的写入（key 太长）变成 Storage，里面是引擎的 InvalidArgument。
    #[test]
    fn engine_errors_become_storage() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path(), test_options(&[])).unwrap();
        let long_key = vec![b'k'; 70_000];
        let result = store.put(&ctx(1, 1), &long_key, b"x");
        assert!(
            matches!(result, Err(Error::Storage(EngineError::InvalidArgument(_)))),
            "{result:?}"
        );
    }

    // 带检查写入的数据在关闭、重新打开后还在，版本号仍是 1。
    #[test]
    fn checked_writes_survive_reopen() {
        let dir = tempfile::tempdir().unwrap();
        {
            let store = Store::open(dir.path(), test_options(&[b"m"])).unwrap();
            store.put(&ctx(1, 1), b"apple", b"red").unwrap();
            store.put(&ctx(2, 1), b"zebra", b"stripes").unwrap();
            store.close().unwrap();
        }
        let store = Store::open(dir.path(), test_options(&[])).unwrap();
        let apple = store.get(&ctx(1, 1), b"apple").unwrap();
        let zebra = store.get(&ctx(2, 1), b"zebra").unwrap();
        assert_eq!(apple.as_deref(), Some(&b"red"[..]));
        assert_eq!(zebra.as_deref(), Some(&b"stripes"[..]));
    }

    // ---- 资源占用 ----

    // 每个 region 一份占用，按 ID 排好；写进哪个 region，哪个 region 的计数器与 memtable 就涨。
    #[test]
    fn region_usages_follow_writes() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path(), test_options(&[b"m"])).unwrap();
        store.put(&ctx(1, 1), b"a", b"1").unwrap();
        store.put(&ctx(1, 1), b"b", b"22").unwrap();

        let usages = store.region_usages();

        let ids: Vec<u64> = usages.iter().map(|usage| usage.meta.id.0).collect();
        assert_eq!(ids, [1, 2]);
        assert_eq!(usages[0].memtable_bytes, 2 + 3);
        assert_eq!(usages[0].stats.user_bytes_written, 2 + 3);
        assert_eq!(usages[1].memtable_bytes, 0);
        assert_eq!(usages[1].stats, StatsSnapshot::default());
        assert_eq!(usages[0].imm_memtables, 0);
        assert_eq!(usages[0].l0_ssts, 0);
        assert_eq!(usages[0].level_ssts, [0]);
        assert!(!usages[0].has_pending_compaction);
    }

    // 全部 region 共用一个块缓存：两个 region 各读一个块，store 的缓存里就有两个块；
    // 元数据库不用它，打开时读元数据不占缓存。
    #[test]
    fn regions_share_one_block_cache() {
        let dir = tempfile::tempdir().unwrap();
        let options = StoreOptions {
            shared: SharedOptions {
                block_cache_size: 1 << 20,
                ..SharedOptions::default()
            },
            ..test_options(&[b"m"])
        };
        {
            let store = Store::open(dir.path(), options.clone()).unwrap();
            store.put(&ctx(1, 1), b"a", b"1").unwrap();
            store.put(&ctx(2, 1), b"x", b"2").unwrap();
            // 关闭时把 memtable 写成 SST，重新打开后读的是文件里的块。
            store.close().unwrap();
        }

        let store = Store::open(dir.path(), options).unwrap();
        assert_eq!(
            store.block_cache_usage(),
            (0, 0),
            "元数据库占了 region 的缓存"
        );
        for _ in 0..2 {
            assert_eq!(
                store.get(&ctx(1, 1), b"a").unwrap(),
                Some(Bytes::from_static(b"1"))
            );
            assert_eq!(
                store.get(&ctx(2, 1), b"x").unwrap(),
                Some(Bytes::from_static(b"2"))
            );
        }

        let (blocks, bytes) = store.block_cache_usage();
        assert_eq!(blocks, 2);
        assert!(bytes > 0);
        let blocks_read: u64 = store
            .region_usages()
            .iter()
            .map(|usage| usage.stats.blocks_read)
            .sum();
        assert_eq!(blocks_read, 2, "第二遍应当命中缓存");
    }

    // 全部 region 共用一份 memtable 全局额度：写入集中在热点 region 时只冻结热点并落盘，
    // 冷 region 保持不动，且元数据库的写入不计入该额度。
    #[test]
    fn regions_share_global_memtable_budget_isolated_from_meta_store() {
        let dir = tempfile::tempdir().unwrap();
        let mut options = test_options(&[b"m"]);
        options.region_options.memtable_size_limit = usize::MAX;
        options.shared = SharedOptions {
            memtable_memory_limit: 1000,
            ..SharedOptions::default()
        };
        let store = Store::open(dir.path(), options).unwrap();
        // 元数据库打开并写入初始 region 记录，但使用的是独立共享资源，不应占数据 region 额度。
        assert_eq!(store.memtable_usage(), MemtableUsage::default());

        // 冷 region 2 写入少量数据，热点 region 1 写入推过全局高水位 500。
        store.put(&ctx(2, 1), b"z", &[b'2'; 99]).unwrap();
        store.put(&ctx(1, 1), b"a", &[b'1'; 499]).unwrap();

        let expected_after_flush = MemtableUsage {
            total_bytes: 100,
            active_bytes: 100,
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while std::time::Instant::now() < deadline {
            let usages = store.region_usages();
            if usages[0].l0_ssts == 1
                && usages[0].imm_memtables == 0
                && store.memtable_usage() == expected_after_flush
            {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        let usages = store.region_usages();
        assert_eq!(usages[0].l0_ssts, 1, "热点 region 应被全局额度冻结并刷盘");
        assert_eq!(usages[1].l0_ssts, 0, "冷 region 不应被误冻");
        assert_eq!(store.memtable_usage(), expected_after_flush);

        store.close().unwrap();
        assert_eq!(store.memtable_usage(), MemtableUsage::default());
    }

    // ---- 写批次 ----

    /// 测试里的一批记录：key 与 value 都用字节串字面量。
    type Batch = Vec<WriteBatchRecord<&'static [u8]>>;

    // 一批写入与删除都在一个 region 里：整批生效，同一个 key 后面的覆盖前面的。
    #[test]
    fn write_batch_in_one_region() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path(), test_options(&[b"g", b"p"])).unwrap();
        store.put(&ctx(2, 1), b"old", b"to be deleted").unwrap();

        let batch: Batch = vec![
            WriteBatchRecord::Put(b"g", b"first"),
            WriteBatchRecord::Put(b"hello", b"v1"),
            WriteBatchRecord::Delete(b"old"),
            WriteBatchRecord::Put(b"hello", b"v2"),
            WriteBatchRecord::Put(b"ozzz", b"last"),
        ];
        store
            .write_batch(&ctx(2, 1), &batch, WriteOptions::default())
            .unwrap();

        assert_eq!(raw_get(&store, 2, b"g").as_deref(), Some(&b"first"[..]));
        assert_eq!(raw_get(&store, 2, b"hello").as_deref(), Some(&b"v2"[..]));
        assert_eq!(raw_get(&store, 2, b"ozzz").as_deref(), Some(&b"last"[..]));
        assert_eq!(raw_get(&store, 2, b"old"), None);
    }

    // 批次里有 key 越界：返回 KeyNotInRegion，带第一个越界的 key；无论越界的在前、在中间
    // 还是在最后，整批都不写，相邻 region 也没被写进去。
    #[test]
    fn write_batch_with_key_outside_region_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path(), test_options(&[b"g", b"p"])).unwrap();
        store.put(&ctx(2, 1), b"keep", b"original").unwrap();

        let batches: Vec<(Batch, &[u8])> = vec![
            (
                vec![
                    WriteBatchRecord::Put(b"apple", b"x"),
                    WriteBatchRecord::Put(b"hello", b"x"),
                ],
                b"apple",
            ),
            (
                vec![
                    WriteBatchRecord::Put(b"hello", b"x"),
                    WriteBatchRecord::Delete(b"p"),
                    WriteBatchRecord::Put(b"zebra", b"x"),
                    WriteBatchRecord::Delete(b"keep"),
                ],
                b"p",
            ),
            (
                vec![
                    WriteBatchRecord::Put(b"hello", b"x"),
                    WriteBatchRecord::Delete(b"keep"),
                    WriteBatchRecord::Put(b"zebra", b"x"),
                ],
                b"zebra",
            ),
        ];
        for (batch, first_outside) in batches {
            let result = store.write_batch(&ctx(2, 1), &batch, WriteOptions::default());
            match result {
                Err(Error::KeyNotInRegion { key, region }) => {
                    assert_eq!(key, first_outside);
                    assert_eq!(region, normal(2, b"g", Some(b"p")));
                }
                other => panic!("{first_outside:?}：应为 KeyNotInRegion，实际是 {other:?}"),
            }
        }
        assert_eq!(raw_get(&store, 2, b"hello"), None);
        assert_eq!(
            raw_get(&store, 2, b"keep").as_deref(),
            Some(&b"original"[..])
        );
        assert_eq!(raw_get(&store, 1, b"apple"), None);
        assert_eq!(raw_get(&store, 3, b"zebra"), None);
    }

    // 版本号不对：返回 EpochNotMatch，即使批次里还有越界的 key 也先报版本号；整批都不写。
    #[test]
    fn write_batch_with_stale_version_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path(), test_options(&[b"g", b"p"])).unwrap();
        let batch: Batch = vec![
            WriteBatchRecord::Put(b"hello", b"x"),
            WriteBatchRecord::Put(b"zebra", b"x"),
        ];
        let result = store.write_batch(&ctx(2, 3), &batch, WriteOptions::default());
        match result {
            Err(Error::EpochNotMatch { requested, current }) => {
                assert_eq!(requested, 3);
                assert_eq!(current, normal(2, b"g", Some(b"p")));
            }
            other => panic!("应为 EpochNotMatch，实际是 {other:?}"),
        }
        assert_eq!(raw_get(&store, 2, b"hello"), None);
    }

    // 空批次：版本号对时成功，不对时 EpochNotMatch，region 不在时 RegionNotFound。
    #[test]
    fn empty_batch_checks_version_only() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path(), test_options(&[b"g"])).unwrap();
        let empty: Batch = Vec::new();
        let sync = WriteOptions { sync: true };

        store.write_batch(&ctx(2, 1), &empty, sync).unwrap();
        let stale = store.write_batch(&ctx(2, 9), &empty, sync);
        assert!(
            matches!(stale, Err(Error::EpochNotMatch { requested: 9, .. })),
            "{stale:?}"
        );
        let missing = store.write_batch(&ctx(99, 1), &empty, sync);
        assert!(
            matches!(missing, Err(Error::RegionNotFound(RegionId(99)))),
            "{missing:?}"
        );
    }

    // 不在表里的 region：返回 RegionNotFound。
    #[test]
    fn write_batch_to_unknown_region() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path(), test_options(&[])).unwrap();
        let batch: Batch = vec![WriteBatchRecord::Put(b"hello", b"x")];
        let result = store.write_batch(&ctx(42, 1), &batch, WriteOptions::default());
        assert!(
            matches!(result, Err(Error::RegionNotFound(RegionId(42)))),
            "{result:?}"
        );
    }

    // 引擎拒绝的批次（有一个 key 太长）：返回 Storage，同一批里合法的记录也没写。
    #[test]
    fn write_batch_engine_error_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path(), test_options(&[])).unwrap();
        let long_key = vec![b'k'; 70_000];
        let batch = vec![
            WriteBatchRecord::Put(b"hello".to_vec(), b"x".to_vec()),
            WriteBatchRecord::Put(long_key, b"x".to_vec()),
        ];
        let result = store.write_batch(&ctx(1, 1), &batch, WriteOptions::default());
        assert!(
            matches!(result, Err(Error::Storage(EngineError::InvalidArgument(_)))),
            "{result:?}"
        );
        assert_eq!(raw_get(&store, 1, b"hello"), None);
    }

    // 同步选项传到了 region 的引擎：同步的批次让 WAL 同步一次，默认的不同步。
    #[test]
    fn write_batch_passes_sync_option() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path(), test_options(&[])).unwrap();
        let region = store.region(RegionId(1)).unwrap();
        let batch: Batch = vec![WriteBatchRecord::Put(b"hello", b"x")];

        let before = region.db().stats().wal_syncs;
        store
            .write_batch(&ctx(1, 1), &batch, WriteOptions::default())
            .unwrap();
        let after_default = region.db().stats().wal_syncs;
        store
            .write_batch(&ctx(1, 1), &batch, WriteOptions { sync: true })
            .unwrap();
        let after_sync = region.db().stats().wal_syncs;

        assert_eq!(after_default, before);
        assert!(after_sync > after_default);
    }

    // 同步写入的批次在关闭、重新打开后还在。
    #[test]
    fn synced_batch_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        {
            let store = Store::open(dir.path(), test_options(&[b"m"])).unwrap();
            let batch: Batch = vec![
                WriteBatchRecord::Put(b"night", b"dark"),
                WriteBatchRecord::Put(b"zebra", b"stripes"),
            ];
            store
                .write_batch(&ctx(2, 1), &batch, WriteOptions { sync: true })
                .unwrap();
            store.close().unwrap();
        }
        let store = Store::open(dir.path(), test_options(&[])).unwrap();
        let night = store.get(&ctx(2, 1), b"night").unwrap();
        let zebra = store.get(&ctx(2, 1), b"zebra").unwrap();
        assert_eq!(night.as_deref(), Some(&b"dark"[..]));
        assert_eq!(zebra.as_deref(), Some(&b"stripes"[..]));
    }

    // ---- 扫描 ----

    /// `clip_end` 的一个用例：`(请求的上界, region 的上界, 应得的上界)`。
    type ClipCase<'a> = (Option<&'a [u8]>, Option<&'a [u8]>, Option<&'a [u8]>);

    /// 一次扫描请求：`(start, end, limit)`。
    type ScanRequest<'a> = (&'a [u8], Option<&'a [u8]>, usize);

    /// 把一批扫描结果换成 `(key, value)` 字符串，便于比较。
    fn pairs(records: &[(Bytes, Bytes)]) -> Vec<(String, String)> {
        records
            .iter()
            .map(|(key, value)| {
                let key = String::from_utf8_lossy(key).into_owned();
                let value = String::from_utf8_lossy(value).into_owned();
                (key, value)
            })
            .collect()
    }

    /// 建一个切分点是 `g`、`p` 的 store，region 2（`["g", "p")`）里写好 `h`、`i`、`k`、`m`，
    /// 另外删掉一个 `j`；region 2 的 Db 里再直接塞两个范围外的 key（`apple`、`zebra`），
    /// 模拟 R03 分裂后留在父 region 里、已经不归它管的数据。
    fn scan_fixture(dir: &Path) -> Store {
        let store = Store::open(dir, test_options(&[b"g", b"p"])).unwrap();
        for key in [&b"h"[..], b"i", b"j", b"k", b"m"] {
            store.put(&ctx(2, 1), key, key).unwrap();
        }
        store.delete(&ctx(2, 1), b"j").unwrap();
        let region = store.region(RegionId(2)).unwrap();
        region.db().put(b"apple", b"outside").unwrap();
        region.db().put(b"zebra", b"outside").unwrap();
        store
    }

    // 请求的上界与 region 的上界取较小的一个，None 比任何上界都大。
    #[test]
    fn clip_end_takes_smaller_end() {
        let cases: &[ClipCase] = &[
            (None, None, None),
            (Some(b"k"), None, Some(b"k")),
            (None, Some(b"p"), Some(b"p")),
            (Some(b"k"), Some(b"p"), Some(b"k")),
            (Some(b"z"), Some(b"p"), Some(b"p")),
            (Some(b"p"), Some(b"p"), Some(b"p")),
        ];
        for &(request_end, region_end, expected) in cases {
            assert_eq!(
                clip_end(request_end, region_end),
                expected,
                "{request_end:?} {region_end:?}"
            );
        }
    }

    // 扫整个 region：按 key 排好，删掉的不出现，Db 里范围外的 key 也不出现。
    #[test]
    fn scan_returns_only_this_region() {
        let dir = tempfile::tempdir().unwrap();
        let store = scan_fixture(dir.path());
        let expected: Vec<(String, String)> = ["h", "i", "k", "m"]
            .iter()
            .map(|key| (key.to_string(), key.to_string()))
            .collect();

        let records = store.scan(&ctx(2, 1), b"g", None, 100).unwrap();
        assert_eq!(pairs(&records), expected);
        let records = store.scan(&ctx(2, 1), b"g", Some(b"zzz"), 100).unwrap();
        assert_eq!(pairs(&records), expected);
    }

    // 请求的范围在 region 中间：从 start（包含）到 end（不包含）。
    #[test]
    fn scan_respects_request_range() {
        let dir = tempfile::tempdir().unwrap();
        let store = scan_fixture(dir.path());
        let records = store.scan(&ctx(2, 1), b"i", Some(b"m"), 100).unwrap();
        let keys: Vec<String> = pairs(&records).into_iter().map(|(key, _)| key).collect();
        assert_eq!(keys, vec!["i", "k"]);
    }

    // limit 限制条数；从上一批最后一个 key 的 successor 接着要，拿到其余的，不重复也不漏。
    #[test]
    fn scan_pages_with_limit() {
        let dir = tempfile::tempdir().unwrap();
        let store = scan_fixture(dir.path());

        let first = store.scan(&ctx(2, 1), b"g", None, 2).unwrap();
        assert_eq!(
            pairs(&first),
            vec![("h".into(), "h".into()), ("i".into(), "i".into())]
        );
        let next_start = crate::range::successor(&first[1].0);
        let second = store.scan(&ctx(2, 1), &next_start, None, 2).unwrap();
        assert_eq!(
            pairs(&second),
            vec![("k".into(), "k".into()), ("m".into(), "m".into())]
        );
        let next_start = crate::range::successor(&second[1].0);
        let third = store.scan(&ctx(2, 1), &next_start, None, 2).unwrap();
        assert!(third.is_empty());
    }

    // limit 为 0、范围为空（end 不大于 start）时返回空的一批。
    #[test]
    fn scan_empty_cases() {
        let dir = tempfile::tempdir().unwrap();
        let store = scan_fixture(dir.path());
        assert!(store.scan(&ctx(2, 1), b"g", None, 0).unwrap().is_empty());
        assert!(
            store
                .scan(&ctx(2, 1), b"m", Some(b"c"), 10)
                .unwrap()
                .is_empty()
        );
        assert!(
            store
                .scan(&ctx(2, 1), b"m", Some(b"m"), 10)
                .unwrap()
                .is_empty()
        );
    }

    // 版本号不对：返回 EpochNotMatch，limit 为 0 或范围为空时也照样检查。
    #[test]
    fn scan_with_stale_version_is_epoch_not_match() {
        let dir = tempfile::tempdir().unwrap();
        let store = scan_fixture(dir.path());
        let requests: [ScanRequest; 3] =
            [(b"g", None, 10), (b"g", None, 0), (b"m", Some(b"c"), 10)];
        for (start, end, limit) in requests {
            let result = store.scan(&ctx(2, 5), start, end, limit);
            match result {
                Err(Error::EpochNotMatch { requested, current }) => {
                    assert_eq!(requested, 5);
                    assert_eq!(current, normal(2, b"g", Some(b"p")));
                }
                other => panic!("{start:?} {end:?} {limit}：应为 EpochNotMatch，实际是 {other:?}"),
            }
        }
    }

    // start 不在 region 里（在下界之前、正好等于上界、在上界之后）：返回 KeyNotInRegion，
    // limit 为 0 或范围为空时也照样检查；版本号与 start 都不对时先报版本号。
    #[test]
    fn scan_start_outside_region_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let store = scan_fixture(dir.path());
        let requests: [ScanRequest; 5] = [
            (b"apple", None, 10),
            (b"p", None, 10),
            (b"zebra", None, 10),
            (b"p", None, 0),
            (b"zebra", Some(b"a"), 10),
        ];
        for (start, end, limit) in requests {
            let result = store.scan(&ctx(2, 1), start, end, limit);
            match result {
                Err(Error::KeyNotInRegion { key, region }) => {
                    assert_eq!(key, start);
                    assert_eq!(region, normal(2, b"g", Some(b"p")));
                }
                other => panic!("{start:?}：应为 KeyNotInRegion，实际是 {other:?}"),
            }
        }
        let result = store.scan(&ctx(2, 9), b"zebra", None, 10);
        assert!(
            matches!(result, Err(Error::EpochNotMatch { .. })),
            "{result:?}"
        );
    }

    // 下界为空的第一个 region 从空 key 扫起；没有上界的最后一个 region 扫到最后。
    #[test]
    fn scan_first_and_last_region() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path(), test_options(&[b"g", b"p"])).unwrap();
        store.put(&ctx(1, 1), &[0x00], b"smallest").unwrap();
        store.put(&ctx(1, 1), b"apple", b"red").unwrap();
        store.put(&ctx(3, 1), b"p", b"first of 3").unwrap();
        store.put(&ctx(3, 1), &[0xff, 0xff], b"largest").unwrap();

        let first = store.scan(&ctx(1, 1), b"", None, 10).unwrap();
        let first_keys: Vec<&[u8]> = first.iter().map(|(key, _)| key.as_ref()).collect();
        assert_eq!(first_keys, vec![&[0x00][..], b"apple"]);

        let last = store.scan(&ctx(3, 1), b"p", None, 10).unwrap();
        let last_keys: Vec<&[u8]> = last.iter().map(|(key, _)| key.as_ref()).collect();
        assert_eq!(last_keys, vec![&b"p"[..], &[0xff, 0xff]]);
    }

    // 不在表里的 region：返回 RegionNotFound。
    #[test]
    fn scan_unknown_region_is_not_found() {
        let dir = tempfile::tempdir().unwrap();
        let store = scan_fixture(dir.path());
        let result = store.scan(&ctx(42, 1), b"g", None, 10);
        assert!(
            matches!(result, Err(Error::RegionNotFound(RegionId(42)))),
            "{result:?}"
        );
    }
}
