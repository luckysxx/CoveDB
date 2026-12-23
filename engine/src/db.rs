//! Db 在恢复和冻结后向共享 flush 池提交本 region 的登记；开启自动合并的库在恢复、
//! flush 写出新 SST 与合并继续时向共享 compaction 池提交登记。关闭时只等待本 region。

use std::ops::Bound;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use bytes::Bytes;

use crate::compaction::CompactionOptions;
use crate::error::Result;
#[cfg(test)]
use crate::lsm_storage::FlushStage;
use crate::lsm_storage::{
    CompactionAction, CompactionFailure, FlushAction, FlushFailure, LsmStorage, LsmStorageOptions,
    ScanIterator, WriteBatchRecord, WriteOptions,
};
use crate::resources::SharedResources;
use crate::scheduler::{RegionTaskRegistration, Scheduler, TaskOutcome};
use crate::stats::StatsSnapshot;
use crate::write_buffer::{ReclaimTarget, RegionBudgetGuard};

/// 后台 flush 首次失败后的重试间隔。
const FLUSH_RETRY_INTERVAL: Duration = Duration::from_millis(50);

/// 后台 compaction 首次失败后的重试间隔。
const COMPACTION_RETRY_INTERVAL: Duration = Duration::from_millis(50);

pub struct Db {
    /// 引擎本身。
    storage: Arc<LsmStorage>,
    flush: RegionFlush,
    /// 自动合并的共享池句柄；策略是 `NoCompaction` 时为 `None`，不触发共享合并池创建。
    compaction: Option<Arc<RegionCompaction>>,
    /// 在全局 memtable 额度管理器里的登记句柄；关闭或释放时先注销，避免再被挑中冻结。
    budget: RegionBudget,
}

impl Db {
    /// 在 `path` 这个目录里打开数据库，并向共享后台池登记本库的任务。
    ///
    /// `resources` 是与别的库共用的资源（块缓存、flush 池与 compaction 池），见 [`SharedResources`]。
    /// 单独使用一个库时，建一份只给它用的：
    ///
    /// ```no_run
    /// # use std::sync::Arc;
    /// # use lsm::db::Db;
    /// # use lsm::lsm_storage::LsmStorageOptions;
    /// # use lsm::resources::{SharedOptions, SharedResources};
    /// # fn example(path: &std::path::Path, options: LsmStorageOptions) -> lsm::error::Result<()> {
    /// let resources = Arc::new(SharedResources::new(SharedOptions {
    ///     block_cache_size: 64 << 20,
    ///     ..SharedOptions::default()
    /// }));
    /// let db = Db::open(path, options, resources)?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn open(
        path: &Path,
        options: LsmStorageOptions,
        resources: Arc<SharedResources>,
    ) -> Result<Self> {
        Self::open_with_intervals(
            path,
            options,
            resources,
            FLUSH_RETRY_INTERVAL,
            COMPACTION_RETRY_INTERVAL,
        )
    }

    /// 测试可以分别指定 flush 与 compaction 的首次重试延迟。
    fn open_with_intervals(
        path: &Path,
        options: LsmStorageOptions,
        resources: Arc<SharedResources>,
        flush_retry_interval: Duration,
        compaction_retry_interval: Duration,
    ) -> Result<Self> {
        // 选项要整个交给引擎，先看清要不要登记自动合并。
        let start_compaction = !matches!(options.compaction, CompactionOptions::NoCompaction);
        let storage = Arc::new(LsmStorage::open(path, options, resources)?);

        let compaction = if start_compaction {
            Some(Arc::new(RegionCompaction::new(
                &storage,
                compaction_retry_interval,
                |error| eprintln!("后台 compaction 失败：{error}"),
            )?))
        } else {
            None
        };
        let on_flushed = {
            let compaction = compaction.clone();
            move || {
                if let Some(compaction) = &compaction {
                    compaction.notify();
                }
            }
        };
        let flush = RegionFlush::new(&storage, flush_retry_interval, on_flushed, |error| {
            eprintln!("后台 flush 失败：{error}")
        })?;
        let budget = RegionBudget::register(&storage, &flush);

        let db = Self {
            storage,
            flush,
            compaction,
            budget,
        };
        notify_recovered_flush(&db.storage, || db.notify_flush());
        if let Some(compaction) = &db.compaction {
            notify_recovered_compaction(&db.storage, || {
                compaction.notify();
            });
        }
        Ok(db)
    }

    /// 写入一条记录，用默认的选项（不同步）。key 与 value 都不能为空。
    ///
    /// key 或 value 超过长度上限时返回 [`crate::error::Error::InvalidArgument`]，
    /// 追加 WAL 失败时返回 [`crate::error::Error::Io`]。
    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.put_opt(key, value, WriteOptions::default())
    }

    /// 删除一个 key，用默认的选项。
    pub fn delete(&self, key: &[u8]) -> Result<()> {
        self.delete_opt(key, WriteOptions::default())
    }

    /// 写入一条记录，选项由调用方给：`sync` 为真时返回之前 WAL 已落盘。
    pub fn put_opt(&self, key: &[u8], value: &[u8], options: WriteOptions) -> Result<()> {
        let froze = self.storage.put_opt(key, value, options)?;
        self.after_write(froze);
        Ok(())
    }

    /// 删除一个 key，选项由调用方给。
    pub fn delete_opt(&self, key: &[u8], options: WriteOptions) -> Result<()> {
        let froze = self.storage.delete_opt(key, options)?;
        self.after_write(froze);
        Ok(())
    }

    /// 写入一批记录，用默认的选项。整批是 WAL 里的一条记录，崩溃之后要么全在、要么全不在；
    /// 同一个 key 出现几次时，后面的覆盖前面的。错误与 `put` 相同，有一条不合法时整批都不写。
    pub fn write_batch<T: AsRef<[u8]>>(&self, batch: &[WriteBatchRecord<T>]) -> Result<()> {
        self.write_batch_opt(batch, WriteOptions::default())
    }

    /// 写入一批记录，选项由调用方给。
    pub fn write_batch_opt<T: AsRef<[u8]>>(
        &self,
        batch: &[WriteBatchRecord<T>],
        options: WriteOptions,
    ) -> Result<()> {
        let froze = self.storage.write_batch_opt(batch, options)?;
        self.after_write(froze);
        Ok(())
    }

    /// 把 WAL 同步到磁盘：返回之后，之前完成的写入断电也不会丢。没开 WAL 时什么都不做。
    pub fn sync(&self) -> Result<()> {
        self.storage.sync()
    }

    /// 查找一个 key；不存在或已被删除时返回 `None`。
    pub fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.storage.get(key)
    }

    /// 按 key 从小到大扫描范围内的记录，已删除的 key 不出现。
    pub fn scan(&self, lower: Bound<&[u8]>, upper: Bound<&[u8]>) -> Result<ScanIterator> {
        self.storage.scan(lower, upper)
    }

    /// 当前有几张冻结的 memtable 还没有写成 SST。
    pub fn imm_memtable_count(&self) -> usize {
        self.storage.imm_memtable_count()
    }

    /// 可写的与冻结的 memtable 一共占了多少字节，见 [`LsmStorage::memtable_bytes`]。
    pub fn memtable_bytes(&self) -> usize {
        self.storage.memtable_bytes()
    }

    /// 当前 L0 有几个 SST。
    pub fn l0_sstable_count(&self) -> usize {
        self.storage.l0_sstable_count()
    }

    /// 是否选用了 tiered 策略：不用 L0，`level_sstable_counts` 给出的是各个 tier 的文件数。
    pub fn uses_tiers(&self) -> bool {
        self.storage.uses_tiers()
    }

    /// 当前 L1 往下各层分别有几个 SST，第 0 项是 L1。选用 tiered 策略时是各个 tier 的，
    /// 第 0 项最新。
    pub fn level_sstable_counts(&self) -> Vec<usize> {
        self.storage.level_sstable_counts()
    }

    /// 按后台合并的参数，现在的形状还有没有要做的合并任务。后台正在做的那个任务换进状态
    /// 之前也算。没有开启自动合并时总是 `false`。
    ///
    /// 用来等后台合并做完，例如基准在两段负载之间。
    pub fn has_pending_compaction(&self) -> bool {
        self.storage.has_pending_compaction()
    }

    /// 把全部文件合并成一个 sorted run，见 [`LsmStorage::force_full_compaction`]。
    ///
    /// 在调用它的线程里做完才返回；后台的 flush 照常进行。后台的 compaction 正在合并时，
    /// 等它这个任务做完再开始。
    pub fn force_full_compaction(&self) -> Result<()> {
        self.storage.force_full_compaction()
    }

    /// 打开时传进来的共享资源，见 [`LsmStorage::resources`]。
    pub fn resources(&self) -> &Arc<SharedResources> {
        self.storage.resources()
    }

    /// 统计计数器当前的值：写入与 flush 的字节、点查次数、进入的 SST、从文件读出的块。
    pub fn stats(&self) -> StatsSnapshot {
        self.storage.stats()
    }

    /// 关闭数据库：停下后台线程，把还在内存里的数据全部写成 SST。
    ///
    /// 没开 WAL 时，memtable 里的数据只在内存里，正常退出前必须调用这个方法，否则最后写入的
    /// 那部分数据就丢了。开了 WAL 时不调用也不丢（下次打开时重放 WAL），调用之后下次打开
    /// 不用重放，WAL 也随 flush 删掉。
    ///
    /// 不管成功还是失败，返回时后台线程都已经结束。compaction 线程正在合并时，
    /// 等它把手上这个任务做完。写文件失败时返回错误，没写成的数据仍然留在内存里、
    /// 照常读得到；可以再调用一次重试。调用成功之后不应再写入。
    pub fn close(&self) -> Result<()> {
        // 先退出全局 memtable 额度挑选：关闭期间不再由其他 region 的写入触发本库冻结。
        self.budget.stop();
        // 再停 compaction：下面的 flush 会产生新的 L0 文件，不再为它们开始新的合并；
        // 正在收尾的后台 flush 即使再调用 compaction.notify() 也会被停止标记挡住。
        if let Some(compaction) = &self.compaction {
            compaction.stop_and_wait();
        }
        // 再停 flush：从这里往后，做 flush 的只有当前这个线程。
        self.flush.stop_and_wait();
        // 可写的那张表里也有数据，冻结之后才能 flush。
        self.storage.freeze_memtable()?;
        self.storage.flush_all_imm_memtables()
    }

    /// 写入完成并放开引擎内部锁后调用：本库冻结则通知刷盘，并检查全局 memtable 额度。
    fn after_write(&self, froze: bool) {
        if froze {
            self.notify_flush();
        }
        self.storage.resources().reclaim_memtable_if_needed();
    }

    /// 有冻结表待写时，把本 region 的登记提交给共享 flush 池。
    ///
    /// 返回 false 不用处理：已有通知在排队时，那条通知的回调会把届时所有冻结表都写完；
    /// region 已停止时，`close` 会自己 flush，`Drop` 本来就不保证 flush。
    fn notify_flush(&self) {
        self.flush.notify();
    }
}

impl Drop for Db {
    /// `Db` 被释放时停下本库的后台任务，不让它们继续操作这个 region。
    ///
    /// 这里不做 flush：flush 会失败，而 `drop` 没有办法把错误交给调用方。
    /// 要保住数据，得在释放之前调用 `close`。
    fn drop(&mut self) {
        self.budget.stop();
        if let Some(compaction) = &self.compaction {
            compaction.stop_and_wait();
        }
        self.flush.stop_and_wait();
    }
}

/// 一个 region 在全局 memtable 额度里的登记句柄。
struct RegionBudget {
    target: Arc<DbReclaimTarget>,
    guard: RegionBudgetGuard,
}

impl RegionBudget {
    fn register(storage: &Arc<LsmStorage>, flush: &RegionFlush) -> Self {
        let target = Arc::new(DbReclaimTarget {
            storage: Arc::downgrade(storage),
            flush_pool: Arc::clone(&flush.pool),
            flush_registration: Arc::downgrade(&flush.registration),
            stopped: AtomicBool::new(false),
        });
        let weak: Weak<dyn ReclaimTarget> = Arc::downgrade(&target) as Weak<dyn ReclaimTarget>;
        let guard = storage.resources().write_buffer().register(weak);
        Self { target, guard }
    }

    fn stop(&self) {
        self.target.stopped.store(true, Ordering::Release);
        self.guard.unregister();
    }
}

/// 供全局 memtable 额度协调器操作的弱引用目标，不延长 `Db` 与 `LsmStorage` 的寿命。
struct DbReclaimTarget {
    storage: Weak<LsmStorage>,
    flush_pool: Arc<Scheduler>,
    flush_registration: Weak<RegionTaskRegistration>,
    stopped: AtomicBool,
}

impl ReclaimTarget for DbReclaimTarget {
    fn active_memtable_bytes(&self) -> usize {
        if self.stopped.load(Ordering::Acquire) {
            return 0;
        }
        self.storage
            .upgrade()
            .map_or(0, |storage| storage.active_memtable_info().0)
    }

    fn active_memtable_first_write_at(&self) -> Option<Instant> {
        if self.stopped.load(Ordering::Acquire) {
            return None;
        }
        self.storage
            .upgrade()
            .and_then(|storage| storage.active_memtable_info().1)
    }

    fn freeze_and_notify(&self) -> Result<bool> {
        if self.stopped.load(Ordering::Acquire) {
            return Ok(false);
        }
        let Some(storage) = self.storage.upgrade() else {
            return Ok(false);
        };
        let Some(registration) = self.flush_registration.upgrade() else {
            return Ok(false);
        };
        let froze = storage.freeze_if_nonempty()?;
        if froze {
            self.flush_pool.submit(&registration);
        }
        Ok(froze)
    }
}

/// 一个 region 的 flush 句柄。打开时登记一次，冻结通知与关闭使用同一份登记。
struct RegionFlush {
    pool: Arc<Scheduler>,
    registration: Arc<RegionTaskRegistration>,
}

impl RegionFlush {
    /// 从引擎的共享资源取池，登记本引擎的 flush 回调。每提交一张新 SST 时调用 `on_flushed`，
    /// 回调失败时将错误交给 `on_error`。
    fn new(
        storage: &Arc<LsmStorage>,
        retry_interval: Duration,
        on_flushed: impl Fn() + Send + Sync + 'static,
        on_error: impl Fn(crate::error::Error) + Send + Sync + 'static,
    ) -> Result<Self> {
        let resources = storage.resources();
        let pool = resources.flush_pool()?;
        let flush = flush_callback(storage, on_flushed);
        let registration = RegionTaskRegistration::with_retry(retry_interval, move || {
            loop {
                match flush() {
                    Ok(()) => return TaskOutcome::Done,
                    Err(failure) => {
                        let action = failure.action();
                        on_error(failure.error);
                        match action {
                            FlushAction::Retry => return TaskOutcome::Retry,
                            FlushAction::Stop => return TaskOutcome::Stop,
                            FlushAction::Continue => continue,
                        }
                    }
                }
            }
        });
        Ok(RegionFlush {
            pool,
            registration: Arc::new(registration),
        })
    }

    fn notify(&self) -> bool {
        self.pool.submit(&self.registration)
    }

    fn stop_and_wait(&self) {
        self.registration.stop_and_wait();
    }
}

/// 为一个 region 建立可重复执行的回调。排队期间只保存弱引用，执行期间持有强引用。
/// 每有一张冻结表写出新 SST 并提交状态（包括后续删旧 WAL 失败的情况），就调用一次 `on_flushed`。
/// 引擎已释放时返回成功；仍在时把实际 flush 的结果交给调用方。
fn flush_callback(
    storage: &Arc<LsmStorage>,
    on_flushed: impl Fn() + Send + Sync + 'static,
) -> impl Fn() -> std::result::Result<(), FlushFailure> + Send + Sync + 'static {
    let weak = Arc::downgrade(storage);
    move || match weak.upgrade() {
        Some(storage) => {
            while storage.imm_memtable_count() > 0 {
                match storage.flush_next() {
                    Ok(true) => on_flushed(),
                    Ok(false) => {}
                    Err(failure) => {
                        if failure.committed_sst() {
                            on_flushed();
                        }
                        return Err(failure);
                    }
                }
            }
            Ok(())
        }
        None => Ok(()),
    }
}

/// 所有可能失败的打开步骤完成后调用。有恢复出的冻结表时，只需通知一次。
fn notify_recovered_flush(storage: &LsmStorage, notify: impl FnOnce()) {
    if storage.imm_memtable_count() > 0 {
        notify();
    }
}

/// 一个 region 的 compaction 句柄。开启自动合并的库打开时登记一次，
/// flush 唤醒、恢复唤醒、时间片重排与关闭使用同一份登记。
struct RegionCompaction {
    pool: Arc<Scheduler>,
    registration: Arc<RegionTaskRegistration>,
}

impl RegionCompaction {
    /// 从引擎的共享资源取 compaction 池，登记本引擎的单步合并回调。
    /// 每次回调最多做一个合并任务，完成后若仍有待合并任务则排回队尾（轮转）；
    /// 回调失败时将错误交给 `on_error`，按失败位置决定重试、停止或视作本次完成。
    fn new(
        storage: &Arc<LsmStorage>,
        retry_interval: Duration,
        on_error: impl Fn(crate::error::Error) + Send + Sync + 'static,
    ) -> Result<Self> {
        let pool = storage.resources().compaction_pool()?;
        let compact = compaction_callback(storage);
        let weak = Arc::downgrade(storage);
        let registration =
            RegionTaskRegistration::with_retry(retry_interval, move || match compact() {
                Ok(true) => outcome_after_compaction(&weak),
                Ok(false) => TaskOutcome::Done,
                Err(failure) => {
                    let action = failure.action();
                    on_error(failure.error);
                    match action {
                        CompactionAction::Retry => TaskOutcome::Retry,
                        CompactionAction::Stop => TaskOutcome::Stop,
                        CompactionAction::Continue => outcome_after_compaction(&weak),
                    }
                }
            });
        Ok(Self {
            pool,
            registration: Arc::new(registration),
        })
    }

    fn notify(&self) -> bool {
        self.pool.submit(&self.registration)
    }

    fn stop_and_wait(&self) {
        self.registration.stop_and_wait();
    }
}

/// 一次合并提交成功后决定是否排回队尾：还有待做的合并任务时排回队尾，否则结束本轮。
fn outcome_after_compaction(storage: &Weak<LsmStorage>) -> TaskOutcome {
    if storage
        .upgrade()
        .is_some_and(|storage| storage.has_pending_compaction())
    {
        TaskOutcome::Reschedule
    } else {
        TaskOutcome::Done
    }
}

/// 为一个 region 建立可重复执行的合并回调。排队期间只保存弱引用，执行期间持有强引用。
/// 每次最多执行一个合并任务，避免长合并链占住共享 worker；引擎已释放时返回 `Ok(false)`。
fn compaction_callback(
    storage: &Arc<LsmStorage>,
) -> impl Fn() -> std::result::Result<bool, CompactionFailure> + Send + Sync + 'static {
    let weak = Arc::downgrade(storage);
    move || match weak.upgrade() {
        Some(storage) => storage.compact_next(),
        None => Ok(false),
    }
}

/// 所有可能失败的打开步骤完成后调用。恢复出的形状需要合并时，只需通知一次。
fn notify_recovered_compaction(storage: &LsmStorage, notify: impl FnOnce()) {
    if storage.has_pending_compaction() {
        notify();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::thread;

    use super::*;
    use crate::compaction::leveled::LeveledOptions;
    use crate::compaction::simple_leveled::SimpleLeveledOptions;
    use crate::compaction::tiered::TieredOptions;
    use crate::iterators::vec_iterator::{collect_all, expected};
    use crate::table::{FileObject, SsTable, SsTableIterator};
    use crate::test_util::{
        DEADLINE, run_with_deadline, run_with_slow_deadline, test_resources, wait_until,
    };

    /// 长到测试期间不会到点：用它时，后台任务只可能是被事件通知或立即重排唤醒的，不靠重试超时。
    const NEVER: Duration = Duration::from_secs(3600);
    /// 短到很快就会到点：用它测失败后的自动退避重试。
    const SOON: Duration = Duration::from_millis(10);

    fn options_with_limit(memtable_size_limit: usize) -> LsmStorageOptions {
        LsmStorageOptions {
            memtable_size_limit,
            block_size: 64,
            target_sst_size: 1024,
            max_levels: 3,
            compaction: CompactionOptions::NoCompaction,
            enable_wal: false,
        }
    }

    /// 测试用的合并参数：简单分层，L0 攒到 2 个文件就并进 L1，下层至少是上层的 2 倍。
    fn compaction_options() -> CompactionOptions {
        CompactionOptions::SimpleLeveled(SimpleLeveledOptions {
            level0_file_num_compaction_trigger: 2,
            size_ratio_percent: 200,
        })
    }

    /// 测试用的 tiered 参数：4 个 tier 开始检查，其余是 RocksDB 的默认值。
    fn tiered_options() -> CompactionOptions {
        CompactionOptions::Tiered(TieredOptions {
            num_tiers: 4,
            max_size_amplification_percent: 200,
            size_ratio: 1,
            min_merge_width: 2,
            max_merge_width: None,
        })
    }

    /// 测试用的 leveled 参数：触发值 2、比例 2、基准大小 1 KB，数据不多也会用到好几层，
    /// 部分合并与 trivial move 都会发生。
    fn leveled_options() -> CompactionOptions {
        CompactionOptions::Leveled(LeveledOptions {
            level0_file_num_compaction_trigger: 2,
            level_size_multiplier: 2,
            base_level_size_bytes: 1024,
        })
    }

    /// 目录里现有的 SST 文件名，按名字排序。
    fn sst_file_names(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|name| name.ends_with(".sst"))
            .collect();
        names.sort();
        names
    }

    /// 直接从目录里的 SST 文件读出全部记录，不经过引擎；文件按编号从小到大读。
    fn records_in_sst_files(dir: &Path) -> Vec<(String, String)> {
        let mut records = Vec::new();
        for (index, name) in sst_file_names(dir).iter().enumerate() {
            let file = FileObject::open(&dir.join(name)).unwrap();
            let sst = Arc::new(SsTable::open_without_expected(index, None, file).unwrap());
            let mut iter = SsTableIterator::new_and_seek_to_first(sst).unwrap();
            records.extend(collect_all(&mut iter));
        }
        records
    }

    // 同一个 worker 先后替两个 region 落盘，各目录里只有本 region 的记录。
    #[test]
    fn flush_callback_writes_the_right_region_on_a_shared_worker() {
        use crate::scheduler::{RegionTaskRegistration, Scheduler};

        run_with_deadline("共享 worker 执行真实 flush", || {
            let scheduler = Scheduler::new("test-flush", 1).unwrap();
            let (finished, results) = mpsc::channel();
            let resources = test_resources();
            let mut regions = Vec::new();
            for key in ["a", "b"] {
                let dir = tempfile::tempdir().unwrap();
                let engine = Arc::new(
                    LsmStorage::open(
                        dir.path(),
                        options_with_limit(usize::MAX),
                        Arc::clone(&resources),
                    )
                    .unwrap(),
                );
                engine.put(key.as_bytes(), b"1").unwrap();
                engine.freeze_memtable().unwrap();
                engine.put(key.as_bytes(), b"2").unwrap();
                engine.freeze_memtable().unwrap();
                let flush = flush_callback(&engine, || {});
                let finished = finished.clone();
                let task = Arc::new(RegionTaskRegistration::new(move || {
                    finished.send(flush()).unwrap()
                }));
                assert!(scheduler.submit(&task));
                regions.push((dir, engine, key));
            }
            for _ in &regions {
                results.recv_timeout(DEADLINE).unwrap().unwrap();
            }
            for (dir, engine, key) in regions {
                assert_eq!(engine.imm_memtable_count(), 0);
                assert_eq!(
                    records_in_sst_files(dir.path()),
                    expected(&[(key, "1"), (key, "2")])
                );
            }
        });
    }

    // 两个 region 复用同一个池，停止 A 后 B 仍可提交并落盘，A 的冻结表保留。
    #[test]
    fn region_flush_stop_is_local_to_one_region() {
        run_with_deadline("独立停止 region flush", || {
            let resources = test_resources();
            let open = |dir: &Path| {
                Arc::new(
                    LsmStorage::open(dir, options_with_limit(1), Arc::clone(&resources)).unwrap(),
                )
            };
            let a_dir = tempfile::tempdir().unwrap();
            let b_dir = tempfile::tempdir().unwrap();
            let a = open(a_dir.path());
            let b = open(b_dir.path());
            let first = RegionFlush::new(&a, NEVER, || {}, |err| panic!("{err}")).unwrap();
            let second = RegionFlush::new(&b, NEVER, || {}, |err| panic!("{err}")).unwrap();
            assert!(Arc::ptr_eq(&first.pool, &resources.flush_pool().unwrap()));
            assert!(Arc::ptr_eq(&first.pool, &second.pool));
            assert!(!Arc::ptr_eq(&first.registration, &second.registration));
            first.stop_and_wait();
            a.put(b"a", b"1").unwrap();
            b.put(b"b", b"2").unwrap();
            assert!(!first.notify());
            assert!(second.notify());
            assert!(wait_until(|| b.imm_memtable_count() == 0));
            second.stop_and_wait();
            assert_eq!(a.imm_memtable_count(), 1);
            assert_eq!(records_in_sst_files(b_dir.path()), expected(&[("b", "2")]));
        });
    }

    // 任务保存弱引用；SST 写失败时，调用方能收到原始错误。
    #[test]
    fn region_flush_forwards_errors_without_owning_storage() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(
            LsmStorage::open(dir.path(), options_with_limit(1), test_resources()).unwrap(),
        );
        let observer = Arc::downgrade(&engine);
        let (sender, receiver) = mpsc::channel();
        let handle = RegionFlush::new(
            &engine,
            NEVER,
            || {},
            move |error| sender.send(error).unwrap(),
        )
        .unwrap();
        engine.put(b"k", b"v").unwrap();
        std::fs::remove_dir_all(dir.path()).unwrap();
        assert!(handle.notify());
        let error = receiver.recv_timeout(DEADLINE).unwrap();
        assert!(matches!(error, crate::error::Error::Io(_)));
        handle.stop_and_wait();
        drop(engine);
        assert!(observer.upgrade().is_none());
    }

    // 正常打开的两个库共用池；A 关闭后 B 的写入仍通过冻结通知落盘。
    #[test]
    fn r02_shared_db_notification() {
        let resources = test_resources();
        let first = tempfile::tempdir().unwrap();
        let second = tempfile::tempdir().unwrap();
        let a = Db::open(first.path(), options_with_limit(1), Arc::clone(&resources)).unwrap();
        let b = Db::open(second.path(), options_with_limit(1), resources).unwrap();
        assert!(Arc::ptr_eq(&a.flush.pool, &b.flush.pool));
        a.close().unwrap();
        b.put(b"k", b"v").unwrap();
        assert!(wait_until(|| b.l0_sstable_count() == 1));
        assert_eq!(records_in_sst_files(second.path()), expected(&[("k", "v")]));
    }

    // 创建 SST 失败时，修复目录后无需新写入就能重试成功。
    #[test]
    fn r02_background_retry_after_sst_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let storage =
            Arc::new(LsmStorage::open(&path, options_with_limit(1), test_resources()).unwrap());
        let (tx, rx) = mpsc::channel();
        let flush = RegionFlush::new(&storage, SOON, || {}, move |e| tx.send(e).unwrap()).unwrap();
        let away = dir.path().join("away");
        std::fs::rename(&path, &away).unwrap();
        storage.put(b"k", b"v").unwrap();
        flush.notify();
        rx.recv_timeout(DEADLINE).unwrap();
        std::fs::rename(away, &path).unwrap();
        assert!(wait_until(|| storage.l0_sstable_count() == 1));
        flush.stop_and_wait();
    }

    // 未执行的回调不会保活引擎；引擎释放后执行旧回调可以直接返回。
    #[test]
    fn flush_callback_can_outlive_the_engine() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(
            LsmStorage::open(dir.path(), options_with_limit(1), test_resources()).unwrap(),
        );
        let observer = Arc::downgrade(&engine);
        let flush = flush_callback(&engine, || {});
        drop(engine);
        assert!(observer.upgrade().is_none());
        flush().unwrap();
    }

    // SST 无法创建时，回调把 I/O 错误交给调用方，冻结表仍可重做。
    #[test]
    fn flush_callback_returns_the_engine_error() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(
            LsmStorage::open(dir.path(), options_with_limit(1), test_resources()).unwrap(),
        );
        engine.put(b"a", b"1").unwrap();
        let flush = flush_callback(&engine, || {});
        std::fs::remove_dir_all(dir.path()).unwrap();
        assert!(matches!(
            flush(),
            Err(FlushFailure {
                stage: FlushStage::Prepare,
                error: crate::error::Error::Io(_)
            })
        ));
        assert_eq!(engine.imm_memtable_count(), 1);
        std::fs::create_dir(dir.path()).unwrap();
        flush().unwrap();
        assert_eq!(records_in_sst_files(dir.path()), expected(&[("a", "1")]));
    }

    // flush 只在提交新 SST 时叫醒 compaction：空表不叫醒，删旧 WAL 失败时照样叫醒。
    #[test]
    fn flush_callback_notifies_compaction_only_when_sst_is_committed() {
        let dir = tempfile::tempdir().unwrap();
        let options = LsmStorageOptions {
            enable_wal: true,
            ..options_with_limit(usize::MAX)
        };
        let engine = Arc::new(LsmStorage::open(dir.path(), options, test_resources()).unwrap());
        let notified = Arc::new(AtomicUsize::new(0));
        let flush = flush_callback(&engine, {
            let notified = Arc::clone(&notified);
            move || {
                notified.fetch_add(1, Ordering::Relaxed);
            }
        });

        // 空表：不写出 SST，不通知。
        engine.freeze_memtable().unwrap();
        flush().unwrap();
        assert_eq!(notified.load(Ordering::Relaxed), 0);

        // 非空表：写出 SST，通知一次。
        engine.put(b"a", b"1").unwrap();
        engine.freeze_memtable().unwrap();
        flush().unwrap();
        assert_eq!(notified.load(Ordering::Relaxed), 1);

        // 提前删掉旧 WAL，触发 Cleanup 失败：新 SST 已提交，依然通知一次。
        engine.put(b"b", b"2").unwrap();
        engine.freeze_memtable().unwrap();
        let wal_id = engine.snapshot().imm_memtables.last().unwrap().id();
        std::fs::remove_file(dir.path().join(format!("{wal_id:05}.wal"))).unwrap();
        let failure = flush().unwrap_err();
        assert_eq!(failure.stage, FlushStage::Cleanup { wrote_sst: true });
        assert_eq!(notified.load(Ordering::Relaxed), 2);
    }

    // 恢复出多张表也只通知一次，空库不通知；首次通知让重开的 Db 无需新写入即可落盘。
    #[test]
    fn recovered_flush_is_notified_once_and_runs_without_polling() {
        let dir = tempfile::tempdir().unwrap();
        let options = LsmStorageOptions {
            enable_wal: true,
            ..options_with_limit(usize::MAX)
        };
        {
            let engine = LsmStorage::open(dir.path(), options.clone(), test_resources()).unwrap();
            notify_recovered_flush(&engine, || panic!("空库不应通知"));
            engine.put(b"a", b"1").unwrap();
            engine.freeze_memtable().unwrap();
            engine.put(b"b", b"2").unwrap();
            engine.sync().unwrap();
        }
        {
            let engine = LsmStorage::open(dir.path(), options.clone(), test_resources()).unwrap();
            assert!(engine.imm_memtable_count() >= 2);
            let mut submitted = 0;
            notify_recovered_flush(&engine, || submitted += 1);
            assert_eq!(submitted, 1);
        }
        let db =
            Db::open_with_intervals(dir.path(), options, test_resources(), NEVER, NEVER).unwrap();
        assert!(wait_until(|| db.imm_memtable_count() == 0));
        assert_eq!(
            records_in_sst_files(dir.path()),
            expected(&[("a", "1"), ("b", "2")])
        );
    }

    // ---------- 共享 compaction 池 ----------

    /// 在引擎里同步写入一条记录、冻结并 flush 成一个 L0 文件，不经过后台池。
    fn flush_one_l0_file(storage: &LsmStorage, key: &str, value: &str) {
        storage.put(key.as_bytes(), value.as_bytes()).unwrap();
        storage.freeze_memtable().unwrap();
        storage.flush_all_imm_memtables().unwrap();
    }

    // 未执行的合并回调不会保活引擎；引擎释放后执行返回 Ok(false)。
    #[test]
    fn compaction_callback_can_outlive_the_engine() {
        let dir = tempfile::tempdir().unwrap();
        let mut options = options_with_limit(usize::MAX);
        options.compaction = compaction_options();
        let engine = Arc::new(LsmStorage::open(dir.path(), options, test_resources()).unwrap());
        let observer = Arc::downgrade(&engine);
        let compact = compaction_callback(&engine);
        drop(engine);
        assert!(observer.upgrade().is_none());
        assert!(!compact().unwrap());
    }

    // 合并回调每次只做一个任务（时间片）：L0→L1→L2→L3 三步分三次执行，不一口气占住 worker。
    #[test]
    fn compaction_callback_runs_only_one_task_per_call() {
        let dir = tempfile::tempdir().unwrap();
        let mut options = options_with_limit(usize::MAX);
        options.compaction = compaction_options();
        let engine = Arc::new(LsmStorage::open(dir.path(), options, test_resources()).unwrap());
        flush_one_l0_file(&engine, "a", "1");
        flush_one_l0_file(&engine, "b", "2");

        let compact = compaction_callback(&engine);
        assert!(compact().unwrap());
        assert_eq!(engine.l0_sstable_count(), 0);
        assert_eq!(engine.level_sstable_counts(), vec![1, 0, 0]);
        assert!(engine.has_pending_compaction());

        assert!(compact().unwrap());
        assert_eq!(engine.level_sstable_counts(), vec![0, 1, 0]);

        assert!(compact().unwrap());
        assert_eq!(engine.level_sstable_counts(), vec![0, 0, 1]);
        assert!(!engine.has_pending_compaction());

        assert!(!compact().unwrap());
    }

    // 两个 region 复用同一个 compaction 池；停止 A 后 B 照常通过重排合并到底层，A 保持不变。
    #[test]
    fn region_compaction_stop_is_local_to_one_region() {
        run_with_deadline("独立停止 region compaction", || {
            let resources = test_resources();
            let open = |dir: &Path| {
                let mut options = options_with_limit(usize::MAX);
                options.compaction = compaction_options();
                Arc::new(LsmStorage::open(dir, options, Arc::clone(&resources)).unwrap())
            };
            let a_dir = tempfile::tempdir().unwrap();
            let b_dir = tempfile::tempdir().unwrap();
            let a = open(a_dir.path());
            let b = open(b_dir.path());
            let first = RegionCompaction::new(&a, NEVER, |err| panic!("{err}")).unwrap();
            let second = RegionCompaction::new(&b, NEVER, |err| panic!("{err}")).unwrap();
            assert!(Arc::ptr_eq(
                &first.pool,
                &resources.compaction_pool().unwrap()
            ));
            assert!(Arc::ptr_eq(&first.pool, &second.pool));
            assert!(!Arc::ptr_eq(&first.registration, &second.registration));

            first.stop_and_wait();
            flush_one_l0_file(&a, "a1", "1");
            flush_one_l0_file(&a, "a2", "2");
            flush_one_l0_file(&b, "b1", "1");
            flush_one_l0_file(&b, "b2", "2");

            assert!(!first.notify());
            assert!(second.notify());
            assert!(wait_until(|| !b.has_pending_compaction()));
            second.stop_and_wait();
            assert_eq!(a.l0_sstable_count(), 2);
            assert_eq!(b.l0_sstable_count(), 0);
            assert_eq!(b.level_sstable_counts(), vec![0, 0, 1]);
        });
    }

    // 两个开启自动合并的库共用一个 compaction 池（且与 flush 池独立）；A 关闭后 B 写入仍自动合并；
    // 关闭自动合并的库不触发 compaction 池创建。
    #[test]
    fn r02_shared_compaction_pool_across_dbs() {
        let no_compaction_resources = test_resources();
        let no_compaction_dir = tempfile::tempdir().unwrap();
        let plain = Db::open(
            no_compaction_dir.path(),
            options_with_limit(usize::MAX),
            Arc::clone(&no_compaction_resources),
        )
        .unwrap();
        assert!(plain.compaction.is_none());
        assert!(!no_compaction_resources.has_compaction_pool());
        plain.close().unwrap();

        let resources = test_resources();
        let first_dir = tempfile::tempdir().unwrap();
        let second_dir = tempfile::tempdir().unwrap();
        let mut options = options_with_limit(1);
        options.compaction = compaction_options();
        let a = Db::open_with_intervals(
            first_dir.path(),
            options.clone(),
            Arc::clone(&resources),
            NEVER,
            NEVER,
        )
        .unwrap();
        let b =
            Db::open_with_intervals(second_dir.path(), options, resources, NEVER, NEVER).unwrap();
        let a_compaction = a.compaction.as_ref().unwrap();
        let b_compaction = b.compaction.as_ref().unwrap();
        assert!(Arc::ptr_eq(&a_compaction.pool, &b_compaction.pool));
        assert!(!Arc::ptr_eq(&a.flush.pool, &a_compaction.pool));

        a.close().unwrap();
        b.put(b"k1", b"v1").unwrap();
        b.put(b"k2", b"v2").unwrap();
        assert!(wait_until(|| {
            b.imm_memtable_count() == 0 && b.l0_sstable_count() == 0 && !b.has_pending_compaction()
        }));
        assert_eq!(b.level_sstable_counts(), vec![0, 0, 1]);
    }

    // 恢复出需要合并的库只通知一次，不需要的不通知；重开 Db 后即使不写入也不靠轮询也能合并到底层。
    #[test]
    fn recovered_compaction_is_notified_once_and_runs_without_polling() {
        let dir = tempfile::tempdir().unwrap();
        {
            let engine =
                LsmStorage::open(dir.path(), options_with_limit(usize::MAX), test_resources())
                    .unwrap();
            notify_recovered_compaction(&engine, || panic!("不需要合并时不应通知"));
            flush_one_l0_file(&engine, "a", "1");
            flush_one_l0_file(&engine, "b", "2");
        }
        let mut options = options_with_limit(usize::MAX);
        options.compaction = compaction_options();
        {
            let engine = LsmStorage::open(dir.path(), options.clone(), test_resources()).unwrap();
            assert!(engine.has_pending_compaction());
            let mut submitted = 0;
            notify_recovered_compaction(&engine, || submitted += 1);
            assert_eq!(submitted, 1);
        }
        let db =
            Db::open_with_intervals(dir.path(), options, test_resources(), NEVER, NEVER).unwrap();
        assert!(wait_until(|| !db.has_pending_compaction()));
        assert_eq!(db.l0_sstable_count(), 0);
        assert_eq!(db.level_sstable_counts(), vec![0, 0, 1]);
    }

    // Prepare 阶段 I/O 失败时自动退避重试：目录恢复后无需再次通知就能合并到底层。
    #[test]
    fn r02_compaction_retries_after_prepare_error() {
        run_with_deadline("compaction Prepare 失败后退避重试", || {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("db");
            let mut options = options_with_limit(usize::MAX);
            options.compaction = compaction_options();
            let storage = Arc::new(LsmStorage::open(&path, options, test_resources()).unwrap());
            flush_one_l0_file(&storage, "a", "1");
            flush_one_l0_file(&storage, "b", "2");

            let (tx, rx) = mpsc::channel();
            let compaction =
                RegionCompaction::new(&storage, SOON, move |e| tx.send(e).unwrap()).unwrap();
            let away = dir.path().join("away");
            std::fs::rename(&path, &away).unwrap();

            assert!(compaction.notify());
            let error = rx.recv_timeout(DEADLINE).unwrap();
            assert!(matches!(error, crate::error::Error::Io(_)));
            assert_eq!(storage.l0_sstable_count(), 2);

            std::fs::rename(away, &path).unwrap();
            assert!(wait_until(|| !storage.has_pending_compaction()));
            assert_eq!(storage.l0_sstable_count(), 0);
            assert_eq!(storage.level_sstable_counts(), vec![0, 0, 1]);
            compaction.stop_and_wait();
        });
    }

    // Cleanup 删旧 SST 失败时，报告错误但不停止也不等待重试间隔，直接排回队尾完成后续合并。
    #[test]
    fn r02_compaction_continues_after_cleanup_error() {
        run_with_deadline("compaction Cleanup 失败后继续后续任务", || {
            let dir = tempfile::tempdir().unwrap();
            let mut options = options_with_limit(usize::MAX);
            options.compaction = compaction_options();
            let storage =
                Arc::new(LsmStorage::open(dir.path(), options, test_resources()).unwrap());
            flush_one_l0_file(&storage, "a", "1");
            flush_one_l0_file(&storage, "b", "2");
            let l0_id = storage.snapshot().l0_sstables[0].id();
            std::fs::remove_file(dir.path().join(format!("{l0_id:05}.sst"))).unwrap();

            let (tx, rx) = mpsc::channel();
            let compaction =
                RegionCompaction::new(&storage, NEVER, move |e| tx.send(e).unwrap()).unwrap();
            assert!(compaction.notify());
            let error = rx.recv_timeout(DEADLINE).unwrap();
            assert!(matches!(error, crate::error::Error::Io(_)));
            // 重试间隔是 NEVER，说明后面的 L1→L2、L2→L3 是经 Reschedule 立刻排回队尾做完的。
            assert!(wait_until(|| !storage.has_pending_compaction()));
            assert_eq!(storage.l0_sstable_count(), 0);
            assert_eq!(storage.level_sstable_counts(), vec![0, 0, 1]);
            compaction.stop_and_wait();
        });
    }

    // Manifest 阶段失败时永久停止本 region 的 compaction，不再重试，也不会接受新通知。
    #[test]
    fn r02_compaction_stops_after_manifest_error() {
        run_with_deadline("compaction Manifest 失败后停止", || {
            let dir = tempfile::tempdir().unwrap();
            let mut options = options_with_limit(usize::MAX);
            options.compaction = compaction_options();
            let storage =
                Arc::new(LsmStorage::open(dir.path(), options, test_resources()).unwrap());
            flush_one_l0_file(&storage, "a", "1");
            flush_one_l0_file(&storage, "b", "2");
            storage.fail_manifest_appends();

            let (tx, rx) = mpsc::channel();
            let compaction =
                RegionCompaction::new(&storage, SOON, move |e| tx.send(e).unwrap()).unwrap();
            assert!(compaction.notify());
            let error = rx.recv_timeout(DEADLINE).unwrap();
            assert!(matches!(error, crate::error::Error::Io(_)));
            assert!(wait_until(|| !compaction.notify()));
            assert_eq!(storage.l0_sstable_count(), 2);
            compaction.stop_and_wait();
        });
    }

    // ---------- Db ----------

    /// 测试用的数据库：开在一个临时目录里，目录随它一起清理。
    ///
    /// 实现了 `Deref`，可以直接当作 `Db` 用。释放时给 `Db` 的释放设了时限：
    /// 后台线程不肯结束的话，测试失败而不是卡死。
    struct TestDb {
        /// 用 `Arc` 包着，是为了能把它交给另一个线程去关闭或释放。
        db: Option<Arc<Db>>,
        dir: tempfile::TempDir,
    }

    impl std::ops::Deref for TestDb {
        type Target = Db;

        fn deref(&self) -> &Db {
            self.db.as_ref().unwrap()
        }
    }

    impl TestDb {
        fn open(memtable_size_limit: usize, retry_interval: Duration) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let options = options_with_limit(memtable_size_limit);
            let db = Db::open_with_intervals(
                dir.path(),
                options,
                test_resources(),
                retry_interval,
                SOON,
            )
            .unwrap();
            Self {
                db: Some(Arc::new(db)),
                dir,
            }
        }

        /// 打开一个会在后台自动合并的数据库：memtable 写满 `memtable_size_limit` 字节就冻结，
        /// 合并的参数是 `compaction_options()`，compaction 线程每隔 `compaction_interval`
        /// 自己醒来一次。
        fn open_with_compaction(memtable_size_limit: usize, compaction_interval: Duration) -> Self {
            Self::open_with_strategy(
                memtable_size_limit,
                compaction_interval,
                compaction_options(),
            )
        }

        /// 与 `open_with_compaction` 相同，只是合并策略由调用方给出。
        fn open_with_strategy(
            memtable_size_limit: usize,
            compaction_interval: Duration,
            compaction: CompactionOptions,
        ) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let mut options = options_with_limit(memtable_size_limit);
            options.compaction = compaction;
            let db = Db::open_with_intervals(
                dir.path(),
                options,
                test_resources(),
                SOON,
                compaction_interval,
            )
            .unwrap();
            Self {
                db: Some(Arc::new(db)),
                dir,
            }
        }

        /// 现在的形状是否满足合并策略：没有要做的任务。
        fn settled(&self) -> bool {
            !self.has_pending_compaction()
        }

        fn dir(&self) -> &Path {
            self.dir.path()
        }

        /// 调用 `close`，设了时限。
        fn close(&self) -> Result<()> {
            let db = Arc::clone(self.db.as_ref().unwrap());
            run_with_deadline("close ", move || db.close())
        }

        /// 释放 `Db`，设了时限。返回有没有按时释放完。
        fn drop_db(&mut self) -> bool {
            let Some(db) = self.db.take() else {
                return true;
            };
            let dropper = thread::spawn(move || drop(db));
            wait_until(|| dropper.is_finished())
        }

        fn get_str(&self, key: &str) -> Option<String> {
            let value = self.get(key.as_bytes()).unwrap();
            value.map(|value| String::from_utf8_lossy(&value).into_owned())
        }

        fn scan_all(&self) -> Vec<(String, String)> {
            let mut iter = self.scan(Bound::Unbounded, Bound::Unbounded).unwrap();
            collect_all(&mut iter)
        }
    }

    impl Drop for TestDb {
        fn drop(&mut self) {
            let dropped_in_time = self.drop_db();
            // 测试本身已经失败时不再报第二个错。
            if !dropped_in_time && !thread::panicking() {
                panic!("释放 Db 没有按时结束：后台线程很可能没有在收到 Stop 之后结束");
            }
        }
    }

    // 读写都转给引擎：写入、覆盖、删除、点查、扫描的结果与直接用引擎一样。
    #[test]
    fn db_reads_what_was_written() {
        let db = TestDb::open(usize::MAX, SOON);

        db.put(b"a", b"1").unwrap();
        db.put(b"b", b"2").unwrap();
        db.put(b"c", b"3").unwrap();
        db.put(b"a", b"11").unwrap();
        db.delete(b"b").unwrap();

        assert_eq!(db.get_str("a"), Some("11".to_string()));
        assert_eq!(db.get_str("b"), None);
        assert_eq!(db.scan_all(), expected(&[("a", "11"), ("c", "3")]));
    }

    // 不用任何人手动触发：写满的表被冻结之后，后台线程把它们写成 SST。
    #[test]
    fn db_flushes_in_the_background() {
        // 上限很小，每写几条就冻结一次。
        let db = TestDb::open(64, SOON);

        for i in 0..200 {
            db.put(format!("key-{i:03}").as_bytes(), b"value").unwrap();
        }

        assert!(
            wait_until(|| db.imm_memtable_count() == 0),
            "冻结的表一直没有被 flush 完"
        );
        assert!(db.l0_sstable_count() > 1);
        assert!(!sst_file_names(db.dir()).is_empty());
        for i in 0..200 {
            let key = format!("key-{i:03}");
            assert_eq!(db.get_str(&key), Some("value".to_string()), "{key}");
        }
    }

    // 写入冻结了一张表时会叫醒后台线程。间隔极长，所以只可能是被叫醒的。
    #[test]
    fn db_wakes_the_flush_thread_when_a_memtable_freezes() {
        let db = TestDb::open(64, NEVER);

        for i in 0..50 {
            db.put(format!("key-{i:03}").as_bytes(), b"value").unwrap();
        }
        // 删除也一样会叫醒。
        for i in 0..50 {
            db.delete(format!("key-{i:03}").as_bytes()).unwrap();
        }

        assert!(
            wait_until(|| db.imm_memtable_count() == 0 && db.l0_sstable_count() > 0),
            "表被冻结之后后台线程没有被叫醒"
        );
    }

    // 写批次冻结了一张表时也会叫醒后台线程；批次里的写入与删除都生效。
    #[test]
    fn db_write_batch_wakes_the_flush_thread() {
        let db = TestDb::open(64, NEVER);
        let keys: Vec<String> = (0..20).map(|i| format!("key-{i:03}")).collect();
        let mut batch: Vec<WriteBatchRecord<&[u8]>> = keys
            .iter()
            .map(|key| WriteBatchRecord::Put(key.as_bytes(), &b"value"[..]))
            .collect();
        batch.push(WriteBatchRecord::Delete(keys[0].as_bytes()));

        db.write_batch(&batch).unwrap();

        assert!(
            wait_until(|| db.imm_memtable_count() == 0 && db.l0_sstable_count() > 0),
            "写批次冻结了表之后后台线程没有被叫醒"
        );
        assert_eq!(db.get_str("key-000"), None);
        assert_eq!(db.get_str("key-019"), Some("value".to_string()));
    }

    // 几个线程同时写入，后台线程同时在 flush：每条记录写完立刻读得到，最后一条不少。
    #[test]
    fn db_keeps_data_readable_while_flushing_in_the_background() {
        let db = TestDb::open(256, SOON);
        let writers = 4;
        let puts_per_writer = 500;

        thread::scope(|scope| {
            let db = &db;
            for writer in 0..writers {
                scope.spawn(move || {
                    for i in 0..puts_per_writer {
                        let key = format!("w{writer}-{i:04}");
                        db.put(key.as_bytes(), b"v").unwrap();
                        // 不管它此刻在表里还是已经在文件里，都读得到。
                        assert_eq!(db.get_str(&key), Some("v".to_string()));
                    }
                });
            }
        });

        assert!(wait_until(|| db.imm_memtable_count() == 0));
        assert!(db.l0_sstable_count() > 1);
        assert_eq!(db.scan_all().len(), writers * puts_per_writer);
    }

    // 写入、后台 flush、compaction 同时进行：每条记录写完立刻读得到；
    // 最后再合并一次，L0 清空，数据一条不少，目录里只剩 L1 的文件。
    // 整个测试设了时限：几把锁的先后顺序出错时，测试报"卡住"而不是停在那里。
    #[test]
    fn db_compacts_while_writing_and_flushing() {
        run_with_deadline("写入、flush 与 compaction 同时进行", || {
            let db = TestDb::open(256, SOON);
            let writers = 2;
            let puts_per_writer = 500;

            thread::scope(|scope| {
                let db = &db;
                for writer in 0..writers {
                    scope.spawn(move || {
                        for i in 0..puts_per_writer {
                            let key = format!("w{writer}-{i:04}");
                            db.put(key.as_bytes(), b"v").unwrap();
                            assert_eq!(db.get_str(&key), Some("v".to_string()));
                        }
                    });
                }
                // 写入期间反复合并：每次都可能撞上正在进行的 flush。
                scope.spawn(move || {
                    for _ in 0..20 {
                        db.force_full_compaction().unwrap();
                    }
                });
            });

            assert!(wait_until(|| db.imm_memtable_count() == 0));
            db.force_full_compaction().unwrap();
            assert_eq!(db.l0_sstable_count(), 0);
            let level_counts = db.level_sstable_counts();
            let bottom_count = *level_counts.last().unwrap();
            assert!(bottom_count > 0);
            assert_eq!(db.scan_all().len(), writers * puts_per_writer);
            assert_eq!(sst_file_names(db.dir()).len(), bottom_count);
        });
    }

    // 选项里给了合并参数：完全靠 flush 唤醒与时间片重排（不靠轮询），后台把文件一层一层
    // 合并下去直到满足策略；数据一条不少。
    #[test]
    fn db_compacts_in_the_background() {
        let db = TestDb::open_with_compaction(64, NEVER);

        for i in 0..300 {
            db.put(format!("key-{i:03}").as_bytes(), b"value").unwrap();
        }

        assert!(
            wait_until(|| db.imm_memtable_count() == 0 && db.settled()),
            "后台没有合并到停下：L0 {}，各层 {:?}",
            db.l0_sstable_count(),
            db.level_sstable_counts()
        );
        let level_counts = db.level_sstable_counts();
        assert!(
            level_counts.iter().sum::<usize>() > 0,
            "没有任何文件被合并下去"
        );
        assert_eq!(db.scan_all().len(), 300);
    }

    // tiered：靠 flush 唤醒与重排自动合并，L0 一直是空的，停下时 tier 数不到 num_tiers；数据一条不少。
    #[test]
    fn db_compacts_in_the_background_with_tiered() {
        let db = TestDb::open_with_strategy(64, NEVER, tiered_options());

        for i in 0..300 {
            db.put(format!("key-{i:03}").as_bytes(), b"value").unwrap();
        }

        assert!(
            wait_until(|| db.imm_memtable_count() == 0 && db.settled()),
            "后台没有合并到停下：各 tier {:?}",
            db.level_sstable_counts()
        );
        assert_eq!(db.l0_sstable_count(), 0);
        let tier_count = db.level_sstable_counts().len();
        assert!((1..4).contains(&tier_count), "tier 数是 {tier_count}");
        assert!(db.stats().compaction_bytes_written > 0);
        assert_eq!(db.scan_all().len(), 300);
    }

    // 没有开启自动合并时，不管 L0 积了多少文件，都不算有待做的合并。
    #[test]
    fn has_pending_compaction_is_false_without_compaction_options() {
        let db = TestDb::open(usize::MAX, SOON);
        for key in ["a", "b", "c"] {
            db.put(key.as_bytes(), b"v").unwrap();
            db.storage.freeze_memtable().unwrap();
            db.storage.flush_all_imm_memtables().unwrap();
        }

        assert_eq!(db.l0_sstable_count(), 3);
        assert!(!db.has_pending_compaction());
    }

    // 选项里没有合并参数：不起 compaction 线程，L0 的文件只增不减。
    #[test]
    fn db_without_compaction_options_never_compacts() {
        let db = TestDb::open(64, SOON);

        for i in 0..300 {
            db.put(format!("key-{i:03}").as_bytes(), b"value").unwrap();
        }

        assert!(wait_until(|| db.imm_memtable_count() == 0));
        // 再多等几轮 compaction 的间隔，确认没有人在合并。
        thread::sleep(SOON * 10);
        assert!(db.l0_sstable_count() > 2);
        assert_eq!(db.level_sstable_counts(), vec![0, 0, 0]);
    }

    // 几个线程同时写入和读，后台同时在 flush 和合并：每条记录写完立刻读得到；
    // 关闭之后数据一条不少，目录里的文件正好是状态里的文件。
    #[test]
    fn db_keeps_data_readable_while_compacting_in_the_background() {
        keeps_data_readable_while_compacting(compaction_options());
    }

    // 同上，策略换成 tiered：合并期间 flush 不断在最前面加 tier，换状态时要原样留下它们。
    #[test]
    fn db_keeps_data_readable_while_tiered_compacting_in_the_background() {
        keeps_data_readable_while_compacting(tiered_options());
    }

    // 同上，策略换成 leveled：合并期间 flush 不断往 L0 加文件，部分合并只换掉下层的一部分。
    #[test]
    fn db_keeps_data_readable_while_leveled_compacting_in_the_background() {
        keeps_data_readable_while_compacting(leveled_options());
    }

    /// 几个线程同时写入和读，后台按 `compaction` 同时在 flush 和合并，最后关闭并检查；
    /// 再在同一个目录里重新打开，状态与数据都与关闭时相同（flush 与合并交错着往 manifest
    /// 追加记录，重放的结果仍是最后的状态）。
    /// 整个过程设了时限：几把锁的先后顺序出错时，测试报"卡住"而不是停在那里。
    fn keeps_data_readable_while_compacting(compaction: CompactionOptions) {
        run_with_slow_deadline("写入、flush 与后台合并同时进行", move || {
            let mut db = TestDb::open_with_strategy(256, SOON, compaction.clone());
            let writers = 4;
            let puts_per_writer = 500;

            thread::scope(|scope| {
                let db = &db;
                for writer in 0..writers {
                    scope.spawn(move || {
                        for i in 0..puts_per_writer {
                            let key = format!("w{writer}-{i:04}");
                            db.put(key.as_bytes(), b"v").unwrap();
                            assert_eq!(db.get_str(&key), Some("v".to_string()));
                        }
                    });
                }
            });

            db.close().unwrap();
            assert_eq!(db.scan_all().len(), writers * puts_per_writer);
            let snapshot = db.storage.snapshot();
            let mut ids: Vec<usize> = snapshot.l0_sstables.iter().map(|sst| sst.id()).collect();
            for level in &snapshot.levels {
                ids.extend(level.iter().map(|sst| sst.id()));
            }
            ids.sort();
            let names_in_state: Vec<String> = ids.iter().map(|id| format!("{id:05}.sst")).collect();
            assert_eq!(sst_file_names(db.dir()), names_in_state);

            // 重新打开引擎本身（不起后台任务）核对 manifest 重放出的状态与数据是否与关闭时一致。
            let ids_before = state_ids(&db.storage);
            let data_before = db.scan_all();
            assert!(db.drop_db());
            let mut options = options_with_limit(256);
            options.compaction = compaction;
            let reopened = LsmStorage::open(db.dir(), options, test_resources()).unwrap();
            assert_eq!(state_ids(&reopened), ids_before);
            let mut iter = reopened.scan(Bound::Unbounded, Bound::Unbounded).unwrap();
            assert_eq!(collect_all(&mut iter), data_before);
        });
    }

    /// 状态里各处的文件编号：L0（新的在前），以及 L1 往下各层（或各个 tier）。
    fn state_ids(storage: &LsmStorage) -> (Vec<usize>, Vec<Vec<usize>>) {
        let snapshot = storage.snapshot();
        let ids_of =
            |ssts: &[Arc<SsTable>]| -> Vec<usize> { ssts.iter().map(|sst| sst.id()).collect() };
        let levels = snapshot.levels.iter().map(|level| ids_of(level)).collect();
        (ids_of(&snapshot.l0_sstables), levels)
    }

    // 关闭：可写的表里的数据也被写成 SST。直接读文件核对，墓碑也在里面。
    #[test]
    fn close_writes_the_memtable_to_an_sst() {
        let db = TestDb::open(usize::MAX, SOON);
        db.put(b"a", b"1").unwrap();
        db.put(b"b", b"2").unwrap();
        db.delete(b"c").unwrap();

        db.close().unwrap();

        assert_eq!(db.imm_memtable_count(), 0);
        assert_eq!(db.l0_sstable_count(), 1);
        assert_eq!(
            records_in_sst_files(db.dir()),
            expected(&[("a", "1"), ("b", "2"), ("c", "")])
        );
        // 关闭之后数据照常读得到。
        assert_eq!(db.get_str("a"), Some("1".to_string()));
        assert_eq!(db.get_str("c"), None);
    }

    // 关闭：后台线程还没来得及写的冻结表，连同可写的表，全部写成 SST。
    #[test]
    fn close_flushes_frozen_memtables_and_the_memtable() {
        // 间隔极长，冻结时又绕过了 Db、不通知线程：关闭之前后台线程一张都不会写。
        let db = TestDb::open(usize::MAX, NEVER);
        db.put(b"a", b"1").unwrap();
        db.storage.freeze_memtable().unwrap();
        db.put(b"b", b"2").unwrap();
        db.storage.freeze_memtable().unwrap();
        db.put(b"c", b"3").unwrap();
        assert_eq!(db.imm_memtable_count(), 2);

        db.close().unwrap();

        assert_eq!(db.imm_memtable_count(), 0);
        assert_eq!(db.l0_sstable_count(), 3);
        assert_eq!(
            records_in_sst_files(db.dir()),
            expected(&[("a", "1"), ("b", "2"), ("c", "3")])
        );
    }

    // 什么都没写就关闭：不留下文件。
    #[test]
    fn close_an_empty_db_writes_no_file() {
        let db = TestDb::open(usize::MAX, SOON);

        db.close().unwrap();

        assert_eq!(db.l0_sstable_count(), 0);
        assert!(sst_file_names(db.dir()).is_empty());
    }

    // 关闭两次：第二次没有事可做，照样成功。
    #[test]
    fn close_twice_is_fine() {
        let db = TestDb::open(usize::MAX, SOON);
        db.put(b"a", b"1").unwrap();

        db.close().unwrap();
        db.close().unwrap();

        assert_eq!(db.l0_sstable_count(), 1);
        assert_eq!(sst_file_names(db.dir()).len(), 1);
    }

    // 关闭一个 Db 后，这个 region 的登记拒绝新的 flush 通知。
    #[test]
    fn close_stops_the_flush_thread() {
        let db = TestDb::open(usize::MAX, SOON);

        db.close().unwrap();

        assert!(!db.flush.notify());
        assert_eq!(
            Arc::strong_count(&db.storage),
            1,
            "close 返回之后后台线程还在"
        );
    }

    // 写文件失败（目录被删掉了）：关闭返回错误，数据还读得到；目录恢复后再关闭一次就成功。
    #[test]
    fn close_reports_flush_error_and_can_be_retried() {
        let db = TestDb::open(usize::MAX, NEVER);
        db.put(b"a", b"1").unwrap();
        std::fs::remove_dir_all(db.dir()).unwrap();

        let result = db.close();

        assert!(matches!(result, Err(crate::error::Error::Io(_))));
        assert_eq!(db.get_str("a"), Some("1".to_string()));

        std::fs::create_dir(db.dir()).unwrap();
        db.close().unwrap();

        assert_eq!(records_in_sst_files(db.dir()), expected(&[("a", "1")]));
    }

    // 关闭停止本 region 的 compaction 与 flush 登记，等待在途回调结束后释放引擎引用。
    #[test]
    fn close_stops_the_compaction_thread_too() {
        let db = TestDb::open_with_compaction(usize::MAX, SOON);

        db.close().unwrap();

        assert!(!db.flush.notify());
        assert!(!db.compaction.as_ref().unwrap().notify());
        assert_eq!(
            Arc::strong_count(&db.storage),
            1,
            "close 返回之后还有后台回调持有引擎"
        );
    }

    // 释放 Db 时同样停止本 region 的 compaction 与 flush 登记。
    #[test]
    fn dropping_the_db_stops_the_compaction_thread_too() {
        let mut db = TestDb::open_with_compaction(usize::MAX, NEVER);
        let storage = Arc::clone(&db.storage);
        let compaction = Arc::clone(db.compaction.as_ref().unwrap());

        assert!(db.drop_db(), "释放 Db 没有按时结束");

        assert!(!compaction.notify());
        assert_eq!(Arc::strong_count(&storage), 1);
    }

    // 没有调用 close 就释放：后台线程照样被停下，不会留在进程里。
    #[test]
    fn dropping_the_db_stops_the_flush_thread() {
        let mut db = TestDb::open(usize::MAX, NEVER);
        let storage = Arc::clone(&db.storage);
        let pool = Arc::clone(&db.flush.pool);
        let registration = Arc::clone(&db.flush.registration);

        assert!(db.drop_db(), "释放 Db 没有按时结束");

        // 保留池与登记的引用，确认 Db 的 Drop 已禁止再次提交。
        assert!(!pool.submit(&registration));
        assert_eq!(Arc::strong_count(&storage), 1);
    }

    // 开着 WAL，不 close 就释放（像进程被杀掉）：重新打开后数据都在；重放出的表由后台
    // flush 线程写成 SST，它们的 WAL 随后删掉，只剩新表的 WAL。
    #[test]
    fn data_survives_drop_without_close_when_wal_is_enabled() {
        run_with_deadline("不 close 就重开", || {
            let dir = tempfile::tempdir().unwrap();
            let options = LsmStorageOptions {
                enable_wal: true,
                ..options_with_limit(200)
            };
            let db = Db::open_with_intervals(
                dir.path(),
                options.clone(),
                test_resources(),
                NEVER,
                NEVER,
            )
            .unwrap();
            for i in 0..50 {
                db.put(format!("key-{i:03}").as_bytes(), b"value").unwrap();
            }
            db.delete(b"key-007").unwrap();
            drop(db);

            let db = Db::open_with_intervals(dir.path(), options, test_resources(), SOON, NEVER)
                .unwrap();

            for i in 0..50 {
                let expected = if i == 7 {
                    None
                } else {
                    Some(Bytes::from_static(b"value"))
                };
                assert_eq!(db.get(format!("key-{i:03}").as_bytes()).unwrap(), expected);
            }
            assert!(
                wait_until(|| db.imm_memtable_count() == 0),
                "重放出的表没有被 flush"
            );
            let wal_count = std::fs::read_dir(dir.path())
                .unwrap()
                .filter(|entry| {
                    let name = entry.as_ref().unwrap().file_name();
                    name.to_string_lossy().ends_with(".wal")
                })
                .count();
            assert_eq!(wal_count, 1);
            db.close().unwrap();
        });
    }

    // 多个 Db 共用全局 memtable 额度时，单表上限极大也不阻挡全局挑选：优先冻结最大的库并在后台落盘，
    // 压到低水位后不误冻较小的库；全部关闭后两本账归零。
    #[test]
    fn global_memtable_budget_freezes_largest_region_and_flushes_in_background() {
        use crate::resources::{MemtableUsage, SharedOptions};

        run_with_deadline("全局额度挑选最大 region 并落盘", || {
            let resources = Arc::new(SharedResources::new(SharedOptions {
                memtable_memory_limit: 1000,
                ..SharedOptions::default()
            }));
            let dir_a = tempfile::tempdir().unwrap();
            let dir_b = tempfile::tempdir().unwrap();
            let dir_c = tempfile::tempdir().unwrap();
            let open = |dir: &Path| {
                Db::open_with_intervals(
                    dir,
                    options_with_limit(usize::MAX),
                    Arc::clone(&resources),
                    NEVER,
                    NEVER,
                )
                .unwrap()
            };
            let db_a = open(dir_a.path());
            let db_b = open(dir_b.path());
            let db_c = open(dir_c.path());

            // A 写 300 字节、B 写 150 字节（合计 450 < 高水位 500，不触发）；
            // 再往 C 写 100 字节（合计 550 >= 500），触发全局挑选：
            // 冻掉最大的 A(300) 后剩余可写 250 <= 低水位 250，立刻停手保留 B 与 C。
            let payload_a = vec![b'a'; 295];
            let payload_b = vec![b'b'; 145];
            let payload_c = vec![b'c'; 95];
            db_a.put(b"key_a", &payload_a).unwrap();
            db_b.put(b"key_b", &payload_b).unwrap();
            assert_eq!(resources.memtable_usage().active_bytes, 450);

            db_c.put(b"key_c", &payload_c).unwrap();

            assert!(
                wait_until(|| {
                    db_a.l0_sstable_count() == 1
                        && db_a.imm_memtable_count() == 0
                        && resources.memtable_usage()
                            == MemtableUsage {
                                total_bytes: 250,
                                active_bytes: 250,
                            }
                }),
                "最大的 region A 应被全局额度冻结并由后台 flush 写成 SST 且释放总账"
            );
            assert_eq!(db_b.l0_sstable_count(), 0);
            assert_eq!(db_b.imm_memtable_count(), 0);
            assert_eq!(db_c.l0_sstable_count(), 0);
            assert_eq!(db_c.imm_memtable_count(), 0);
            assert_eq!(db_a.get(b"key_a").unwrap(), Some(Bytes::from(payload_a)));

            db_a.close().unwrap();
            db_b.close().unwrap();
            db_c.close().unwrap();
            assert_eq!(resources.memtable_usage(), MemtableUsage::default());
        });
    }

    // 启用年龄兜底后，小而老的冷 region 在触发全局挑选时优先被冻结并落盘。
    #[test]
    fn global_memtable_budget_flushes_aged_cold_region_first() {
        use crate::resources::{MemtableUsage, SharedOptions};

        run_with_deadline("全局额度年龄兜底清理冷 region", || {
            let age = Duration::from_millis(20);
            let resources = Arc::new(SharedResources::new(SharedOptions {
                memtable_memory_limit: 1000,
                memtable_auto_flush_age: Some(age),
                ..SharedOptions::default()
            }));
            let dir_cold = tempfile::tempdir().unwrap();
            let dir_hot = tempfile::tempdir().unwrap();
            let open = |dir: &Path| {
                Db::open_with_intervals(
                    dir,
                    options_with_limit(usize::MAX),
                    Arc::clone(&resources),
                    NEVER,
                    NEVER,
                )
                .unwrap()
            };
            let cold = open(dir_cold.path());
            let hot = open(dir_hot.path());

            cold.put(b"cold", b"small").unwrap();
            let cold_first = cold
                .storage
                .active_memtable_info()
                .1
                .expect("写入后应记录首写时间");
            assert!(wait_until(
                || cold_first.elapsed() >= age + Duration::from_millis(5)
            ));

            // 热 region 写入触发高水位 500：超龄的 cold 虽然只有 9 字节，也应优先被冻结刷盘。
            let hot_val = vec![b'h'; 500];
            hot.put(b"hot", &hot_val).unwrap();

            assert!(
                wait_until(|| cold.l0_sstable_count() == 1 && cold.imm_memtable_count() == 0),
                "超龄冷 region 应被全局额度优先冻结并落盘"
            );
            assert!(
                wait_until(|| hot.l0_sstable_count() == 1 && hot.imm_memtable_count() == 0),
                "热 region 超过低水位也应一并冻结并落盘"
            );
            assert_eq!(
                cold.get(b"cold").unwrap(),
                Some(Bytes::from_static(b"small"))
            );
            cold.close().unwrap();
            hot.close().unwrap();
            assert_eq!(resources.memtable_usage(), MemtableUsage::default());
        });
    }

    // WAL 写入不关闭直接 drop 时原共享资源计数归零；重开恢复出的表只记总账，后台刷完后归零。
    #[test]
    fn global_memtable_accounting_recovers_wal_and_clears_after_flush_or_drop() {
        use crate::resources::{MemtableUsage, SharedOptions};

        run_with_deadline("WAL 重开与 drop 的全局平账", || {
            let dir = tempfile::tempdir().unwrap();
            let options = LsmStorageOptions {
                enable_wal: true,
                ..options_with_limit(usize::MAX)
            };

            let first_resources = Arc::new(SharedResources::new(SharedOptions::default()));
            {
                let db = Db::open_with_intervals(
                    dir.path(),
                    options.clone(),
                    Arc::clone(&first_resources),
                    NEVER,
                    NEVER,
                )
                .unwrap();
                db.put(b"k1", b"val1").unwrap();
                db.put(b"k2", b"val2").unwrap();
                assert_eq!(
                    first_resources.memtable_usage(),
                    MemtableUsage {
                        total_bytes: 12,
                        active_bytes: 12,
                    }
                );
                // 故意不调用 close 直接 drop。
            }
            assert_eq!(
                first_resources.memtable_usage(),
                MemtableUsage::default(),
                "直接 drop 后两本账应自动归零"
            );

            let second_resources = Arc::new(SharedResources::new(SharedOptions::default()));
            let db = Db::open_with_intervals(
                dir.path(),
                options,
                Arc::clone(&second_resources),
                NEVER,
                NEVER,
            )
            .unwrap();
            // 恢复出的表是冻结态，不应计入 active_bytes。
            assert_eq!(second_resources.memtable_usage().active_bytes, 0);
            assert!(
                wait_until(|| db.imm_memtable_count() == 0 && db.l0_sstable_count() == 1),
                "重放出的冻结表应由后台刷成 SST"
            );
            assert!(
                wait_until(|| second_resources.memtable_usage() == MemtableUsage::default()),
                "刷盘释放旧表后总账应归零"
            );
            assert_eq!(db.get(b"k1").unwrap(), Some(Bytes::from_static(b"val1")));
            assert_eq!(db.get(b"k2").unwrap(), Some(Bytes::from_static(b"val2")));
            db.close().unwrap();
        });
    }

    // 多个 region 在较小的全局额度下并发写入：无死锁、数据完整、刷盘关闭后两本账精确归零。
    #[test]
    fn concurrent_multi_region_writes_under_global_budget_keep_accounting_exact() {
        use std::num::NonZeroUsize;

        use crate::resources::{MemtableUsage, SharedOptions};

        run_with_deadline("多 region 并发写全局额度压测", || {
            let resources = Arc::new(SharedResources::new(SharedOptions {
                flush_workers: NonZeroUsize::new(2).unwrap(),
                memtable_memory_limit: 512,
                ..SharedOptions::default()
            }));
            let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
            let dbs: Vec<Arc<Db>> = dirs
                .iter()
                .map(|dir| {
                    Arc::new(
                        Db::open_with_intervals(
                            dir.path(),
                            options_with_limit(usize::MAX),
                            Arc::clone(&resources),
                            NEVER,
                            NEVER,
                        )
                        .unwrap(),
                    )
                })
                .collect();

            let handles: Vec<_> = dbs
                .iter()
                .enumerate()
                .map(|(region, db)| {
                    let db = Arc::clone(db);
                    thread::spawn(move || {
                        for i in 0..80 {
                            let key = format!("r{region}-k{i:03}");
                            let val = format!("value-{region}-{i:03}");
                            db.put(key.as_bytes(), val.as_bytes()).unwrap();
                        }
                    })
                })
                .collect();
            for handle in handles {
                handle.join().unwrap();
            }

            for (region, db) in dbs.iter().enumerate() {
                for i in 0..80 {
                    let key = format!("r{region}-k{i:03}");
                    let val = format!("value-{region}-{i:03}");
                    assert_eq!(db.get(key.as_bytes()).unwrap(), Some(Bytes::from(val)));
                }
            }
            for db in &dbs {
                db.close().unwrap();
            }
            assert_eq!(
                resources.memtable_usage(),
                MemtableUsage::default(),
                "并发写与关闭结束后全局两本账必须精确归零"
            );
        });
    }
}
