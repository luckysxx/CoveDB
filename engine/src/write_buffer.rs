//! 多个 region 共用的 memtable 内存额度管理。
//!
//! 每个 region 仍保留自己的单表上限（`memtable_size_limit`），防止单张表太大；
//! 本模块在全引擎层面维护一个共享预算，池化各 region 的写缓冲内存：
//!
//! - **两本账**：冻结一张 memtable 只会让它停止接收写入，并不会立刻释放内存，必须等后台
//!   flush 写盘且没有扫描游标再引用它时才会释放。因此分开记录：
//!   - `total_bytes`：所有仍在内存中的 memtable（可写 + 已冻结未释放）；
//!   - `active_bytes`：尚未冻结、仍在增长的可写 memtable。
//! - **双水位与迟滞**：总预算为 `L` 时，给正在刷盘的冻结表留一半空间，可写上限设为
//!   `mutable_limit = L / 2`（`L > 0` 时至少 1 字节），低水位目标为 `low_watermark = L / 4`。
//!   触发后一口气压到低水位以下再停手，避免贴线高频抖动。
//! - **挑选策略**：先带走超过设定年龄的非空冷表（防止冷 region 的 WAL 长期无法推进），
//!   若可写占用仍高于低水位，再按可写表从大到小冻结并通知刷盘池。
//! - **防惊群与锁顺序**：多条写入线程同时超额时，只放抢到协调锁的那个线程执行挑选；
//!   遍历注册表只在短锁内抓取候选快照，释放注册表锁后再逐个冻结，避免与各库内部锁死锁。

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, TryLockError, Weak};
use std::time::{Duration, Instant};

use crate::error::Result;

/// 全部 region 合计的 memtable 内存占用快照（估算字节数，按写入的 key + value 长度计）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MemtableUsage {
    /// 可写表与尚未释放的冻结表合计字节数。
    pub total_bytes: usize,
    /// 尚未冻结的可写表合计字节数。
    pub active_bytes: usize,
}

/// 参与全局 memtable 额度挑选的一个对象（生产中对应一个 `Db`，测试中可以是假 region）。
pub(crate) trait ReclaimTarget: Send + Sync {
    /// 当前可写 memtable 的估算字节数；为 0 表示空表，不参与挑选。
    fn active_memtable_bytes(&self) -> usize;

    /// 当前可写 memtable 首次写入的时间；空表尚未写入时返回 `None`。
    fn active_memtable_first_write_at(&self) -> Option<Instant>;

    /// 若当前可写 memtable 非空，则冻结它并通知后台 flush 池。
    /// 返回本次调用是否真的冻结了一张表。
    fn freeze_and_notify(&self) -> Result<bool>;
}

struct RegisteredRegion {
    id: u64,
    target: Weak<dyn ReclaimTarget>,
}

/// 放开注册表锁后用于排序挑选的一条候选快照。
struct Candidate {
    target: Arc<dyn ReclaimTarget>,
    active_bytes: usize,
    first_write_at: Option<Instant>,
}

/// 一个 region 在全局预算管理器里的登记守卫；关闭或释放时自动注销。
pub(crate) struct RegionBudgetGuard {
    id: u64,
    manager: Arc<WriteBufferManager>,
    unregistered: AtomicBool,
}

impl RegionBudgetGuard {
    /// 主动从全局预算的候选列表中摘除本 region（幂等，重复调用无害）。
    pub(crate) fn unregister(&self) {
        if !self.unregistered.swap(true, Ordering::AcqRel) {
            self.manager.unregister(self.id);
        }
    }
}

impl Drop for RegionBudgetGuard {
    fn drop(&mut self) {
        self.unregister();
    }
}

/// 跨 region 共享的 memtable 额度管理器与挑选协调器。
pub(crate) struct WriteBufferManager {
    /// 全局 memtable 内存总额度（字节）；为 0 时不限制，仅统计占用、不触发全局冻结。
    limit: usize,
    /// 冷表年龄兜底阈值：触发全局挑选时，非空且超过该年龄的可写表优先冻结。
    auto_flush_age: Option<Duration>,
    /// 所有仍在内存里的 memtable（可写 + 冻结）字节数之和。
    total_bytes: AtomicUsize,
    /// 尚未冻结的可写 memtable 字节数之和。
    active_bytes: AtomicUsize,
    /// 已登记参与全局挑选的 region 列表；只做短锁登记、注销与快照抓取。
    regions: Mutex<Vec<RegisteredRegion>>,
    /// 协调锁：保证同一时刻只有一个线程在做全局挑选与冻结，防止惊群。
    reclaim_lock: Mutex<()>,
    /// 分配单调递增的登记编号，用于注销时精准定位。
    next_region_id: AtomicU64,
}

impl WriteBufferManager {
    /// 建一份全局额度管理器；`limit == 0` 表示不设全局上限。
    pub(crate) fn new(limit: usize, auto_flush_age: Option<Duration>) -> Self {
        Self {
            limit,
            auto_flush_age,
            total_bytes: AtomicUsize::new(0),
            active_bytes: AtomicUsize::new(0),
            regions: Mutex::default(),
            reclaim_lock: Mutex::new(()),
            next_region_id: AtomicU64::new(1),
        }
    }

    /// 全局 memtable 内存上限（字节）；0 表示不限。
    #[cfg(test)]
    pub(crate) fn limit(&self) -> usize {
        self.limit
    }

    /// 读出此刻两本账的估算占用。
    pub(crate) fn usage(&self) -> MemtableUsage {
        MemtableUsage {
            total_bytes: self.total_bytes.load(Ordering::Relaxed),
            active_bytes: self.active_bytes.load(Ordering::Relaxed),
        }
    }

    /// 登记一个参与全局挑选的 region，返回注销守卫。
    pub(crate) fn register(self: &Arc<Self>, target: Weak<dyn ReclaimTarget>) -> RegionBudgetGuard {
        let id = self.next_region_id.fetch_add(1, Ordering::Relaxed);
        self.regions
            .lock()
            .unwrap()
            .push(RegisteredRegion { id, target });
        RegionBudgetGuard {
            id,
            manager: Arc::clone(self),
            unregistered: AtomicBool::new(false),
        }
    }

    fn unregister(&self, id: u64) {
        self.regions.lock().unwrap().retain(|entry| entry.id != id);
    }

    /// 记录一次写入可写 memtable 的字节数：总账与可写账同时增加。
    pub(crate) fn record_write(&self, bytes: usize) {
        self.total_bytes.fetch_add(bytes, Ordering::Relaxed);
        self.active_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    /// 记录从 WAL 重放恢复出的冻结表字节数：一出生就是冻结态，只计入总账、不计入可写账。
    pub(crate) fn record_recovered(&self, bytes: usize) {
        self.total_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    /// 一张表冻结（或未冻结就被销毁）时，把它的字节数从可写账中划出。
    ///
    /// 应当检查扣减前不小于 `bytes`（`debug_assert!`），尽早暴露记账漂移或重复扣减。
    pub(crate) fn release_active(&self, bytes: usize) {
        let prev = self.active_bytes.fetch_sub(bytes, Ordering::Relaxed);
        debug_assert!(
            prev >= bytes,
            "active_bytes 下溢：原有 {prev} 字节，试图扣除 {bytes} 字节"
        );
    }

    /// 一张表彻底离开内存（析构释放）时，把它的字节数从总账中扣掉。
    ///
    /// 应当检查扣减前不小于 `bytes`（`debug_assert!`），尽早暴露记账漂移。
    pub(crate) fn release_total(&self, bytes: usize) {
        let prev = self.total_bytes.fetch_sub(bytes, Ordering::Relaxed);
        debug_assert!(
            prev >= bytes,
            "total_bytes 下溢：原有 {prev} 字节，试图扣除 {bytes} 字节"
        );
    }

    /// 可写部分的高水位触发线：为 0 时不触发；总额度 > 0 时取总额度的一半（至少 1 字节，
    /// 避免 `limit == 1` 时算成 0 导致空表也触发）。
    pub(crate) fn mutable_limit(&self) -> usize {
        if self.limit == 0 {
            0
        } else {
            (self.limit / 2).max(1)
        }
    }

    /// 触发一轮全局挑选后，压降可写占用的停手目标（总额度的四分之一）。
    pub(crate) fn low_watermark(&self) -> usize {
        self.limit / 4
    }

    /// 当前是否需要启动一轮全局挑选冻结。
    ///
    /// 触发条件：
    /// - `limit > 0`；
    /// - 且满足以下之一：
    ///   1. `active_bytes >= mutable_limit()`（可写区触及高水位）；
    ///   2. `total_bytes >= limit && active_bytes > low_watermark()`（总占用已触顶且可写区
    ///      仍有超过低水位的数据可腾挪；若可写区已不高于低水位，说明积压都在冻结表里，
    ///      继续冻结零星小表只会切碎文件而无法降总占用）。
    ///
    /// TODO(STO-39): 当写入持续快于后台刷盘导致 `total_bytes >= limit` 居高不下时，
    /// 阶段 1 定完同步/异步边界后再在此处配套写入停顿（write stall / reject）反压。
    pub(crate) fn should_reclaim(&self) -> bool {
        if self.limit > 0 {
            let usage = self.usage();
            return usage.active_bytes >= self.mutable_limit()
                || (usage.total_bytes >= self.limit && usage.active_bytes > self.low_watermark());
        }
        false
    }

    /// 写入返回前调用：若达到全局水位，挑选一批 region 冻结并通知刷盘池。
    pub(crate) fn reclaim_if_needed(&self) {
        self.reclaim_at(Instant::now());
    }

    /// 以 `now` 作为当前时刻执行一轮全局挑选冻结，返回本轮成功冻结的 region 数。
    ///
    /// 要求与不变量：
    /// 1. 锁外先用 `should_reclaim()` 快速返回，正常热路径不碰互斥锁。
    /// 2. 用 `reclaim_lock.try_lock()` 防惊群：已有线程在挑选时直接返回 0。
    /// 3. 拿到协调锁后再次检查 `should_reclaim()`。
    /// 4. 在 `regions` 短锁内：清理已失效（`Weak::upgrade` 为 `None`）的条目，把存活且
    ///    `active_memtable_bytes() > 0` 的候选收集出来，立刻释放 `regions` 锁。
    /// 5. 放锁后分两步挑选并冻结：
    ///    - **年龄兜底**：若配置了 `auto_flush_age`，先把 `first_write_at` 存在且
    ///      `now.saturating_duration_since(first_write_at) >= max_age` 的超龄冷表按
    ///      `first_write_at` 从老到新全部尝试冻结；
    ///    - **按大小补足**：其余非空候选按 `active_bytes` 从大到小排序（大小相同时按
    ///      `first_write_at` 从老到新），在 `self.usage().active_bytes > low_watermark`
    ///      期间逐个冻结，降到低水位以下立刻停手。
    /// 6. 某个 region 冻结返回 `Err` 时打印错误并继续尝试下一个候选，不中断整轮。
    pub(crate) fn reclaim_at(&self, now: Instant) -> usize {
        if !self.should_reclaim() {
            return 0;
        }
        let _guard = match self.reclaim_lock.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::WouldBlock) => return 0,
            Err(TryLockError::Poisoned(err)) => panic!("reclaim_lock 已中毒：{err}"),
        };
        if !self.should_reclaim() {
            return 0;
        }

        let candidates = self.collect_candidates();
        let (mut expired, mut by_size): (Vec<_>, Vec<_>) =
            candidates.into_iter().partition(|candidate| {
                self.auto_flush_age.is_some_and(|max_age| {
                    candidate
                        .first_write_at
                        .is_some_and(|first| now.saturating_duration_since(first) >= max_age)
                })
            });

        // 1. 先清理超龄冷表（越老越先），防止小而冷的 region 长期不落盘、WAL 无法推进。
        expired.sort_by_key(|candidate| candidate.first_write_at);
        let mut frozen = 0;
        for candidate in expired {
            if freeze_candidate(candidate.target.as_ref()) {
                frozen += 1;
            }
        }

        // 2. 若可写占用仍高于低水位，再按可写表从大到小冻结，压回低水位以下即停手。
        by_size.sort_by(|a, b| {
            b.active_bytes
                .cmp(&a.active_bytes)
                .then_with(|| a.first_write_at.cmp(&b.first_write_at))
        });
        let low = self.low_watermark();
        for candidate in by_size {
            if self.usage().active_bytes <= low {
                break;
            }
            if freeze_candidate(candidate.target.as_ref()) {
                frozen += 1;
            }
        }
        frozen
    }

    /// 在短锁内抓取当前存活且非空的候选快照，同时顺手清理已失效的弱引用。
    fn collect_candidates(&self) -> Vec<Candidate> {
        let mut candidates = Vec::new();
        self.regions.lock().unwrap().retain(|entry| {
            let Some(target) = entry.target.upgrade() else {
                return false;
            };
            let active_bytes = target.active_memtable_bytes();
            if active_bytes > 0 {
                candidates.push(Candidate {
                    first_write_at: target.active_memtable_first_write_at(),
                    target,
                    active_bytes,
                });
            }
            true
        });
        candidates
    }

    #[cfg(test)]
    fn registered_count(&self) -> usize {
        self.regions.lock().unwrap().len()
    }
}

/// 尝试冻结一个候选 region 并通知刷盘池；单库 I/O 失败时打印错误并跳过，不中断整轮回收。
fn freeze_candidate(target: &dyn ReclaimTarget) -> bool {
    match target.freeze_and_notify() {
        Ok(froze) => froze,
        Err(error) => {
            eprintln!("全局 memtable 额度冻结 region 失败：{error}");
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::{Barrier, Mutex};
    use std::thread;

    use crate::error::Error;
    use crate::test_util::run_with_deadline;

    use super::*;

    /// 测试用的假 region：直接操作同一个 `WriteBufferManager` 的两本账，便于精确控制大小、
    /// 首写时间、冻结失败以及并发冻结时的同步屏障。
    struct FakeRegion {
        name: &'static str,
        manager: Arc<WriteBufferManager>,
        active_bytes: AtomicUsize,
        first_write_at: Mutex<Option<Instant>>,
        fail_freeze: AtomicBool,
        freeze_log: Arc<Mutex<Vec<&'static str>>>,
        on_freeze_hook: Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
    }

    impl FakeRegion {
        fn new(
            name: &'static str,
            manager: &Arc<WriteBufferManager>,
            freeze_log: &Arc<Mutex<Vec<&'static str>>>,
        ) -> Arc<Self> {
            Arc::new(Self {
                name,
                manager: Arc::clone(manager),
                active_bytes: AtomicUsize::new(0),
                first_write_at: Mutex::new(None),
                fail_freeze: AtomicBool::new(false),
                freeze_log: Arc::clone(freeze_log),
                on_freeze_hook: Mutex::new(None),
            })
        }

        fn write_at(&self, bytes: usize, at: Instant) {
            let mut first = self.first_write_at.lock().unwrap();
            if first.is_none() {
                *first = Some(at);
            }
            self.active_bytes.fetch_add(bytes, Ordering::Relaxed);
            self.manager.record_write(bytes);
        }

        fn set_fail_freeze(&self, fail: bool) {
            self.fail_freeze.store(fail, Ordering::Relaxed);
        }

        fn set_on_freeze_hook(&self, hook: impl Fn() + Send + Sync + 'static) {
            *self.on_freeze_hook.lock().unwrap() = Some(Box::new(hook));
        }
    }

    impl ReclaimTarget for FakeRegion {
        fn active_memtable_bytes(&self) -> usize {
            self.active_bytes.load(Ordering::Relaxed)
        }

        fn active_memtable_first_write_at(&self) -> Option<Instant> {
            *self.first_write_at.lock().unwrap()
        }

        fn freeze_and_notify(&self) -> Result<bool> {
            if let Some(hook) = self.on_freeze_hook.lock().unwrap().as_ref() {
                hook();
            }
            if self.fail_freeze.load(Ordering::Relaxed) {
                return Err(Error::Io(io::Error::other("simulated freeze failure")));
            }
            let bytes = self.active_bytes.swap(0, Ordering::Relaxed);
            if bytes == 0 {
                return Ok(false);
            }
            *self.first_write_at.lock().unwrap() = None;
            self.manager.release_active(bytes);
            self.freeze_log.lock().unwrap().push(self.name);
            Ok(true)
        }
    }

    // 写入同时增两本账，冻结只划出可写账，释放才扣总账；WAL 恢复只计入总账。
    #[test]
    fn accounting_tracks_active_and_total_across_lifecycle() {
        let manager = WriteBufferManager::new(1000, None);
        assert_eq!(
            manager.usage(),
            MemtableUsage {
                total_bytes: 0,
                active_bytes: 0,
            }
        );

        manager.record_write(300);
        assert_eq!(
            manager.usage(),
            MemtableUsage {
                total_bytes: 300,
                active_bytes: 300,
            }
        );

        manager.record_recovered(200);
        assert_eq!(
            manager.usage(),
            MemtableUsage {
                total_bytes: 500,
                active_bytes: 300,
            }
        );

        manager.release_active(300);
        assert_eq!(
            manager.usage(),
            MemtableUsage {
                total_bytes: 500,
                active_bytes: 0,
            }
        );

        manager.release_total(200);
        manager.release_total(300);
        assert_eq!(
            manager.usage(),
            MemtableUsage {
                total_bytes: 0,
                active_bytes: 0,
            }
        );
    }

    // 双水位满足迟滞约束：不设额度时永不触发；极小额度不除零空转；总账超限但可写已不高于低水位时不切碎。
    #[test]
    fn watermarks_and_trigger_respect_hysteresis_and_small_limits() {
        let unlimited = WriteBufferManager::new(0, None);
        assert_eq!(unlimited.mutable_limit(), 0);
        assert_eq!(unlimited.low_watermark(), 0);
        unlimited.record_write(10_000);
        assert!(!unlimited.should_reclaim());

        let tiny = WriteBufferManager::new(1, None);
        assert_eq!(tiny.mutable_limit(), 1);
        assert_eq!(tiny.low_watermark(), 0);
        assert!(!tiny.should_reclaim(), "空表不应触发");
        tiny.record_write(1);
        assert!(tiny.should_reclaim());

        let manager = WriteBufferManager::new(1000, None);
        assert_eq!(manager.mutable_limit(), 500);
        assert_eq!(manager.low_watermark(), 250);

        // 平时只在可写占用触及 L/2 (500) 时触发。
        manager.record_write(499);
        assert!(!manager.should_reclaim());
        manager.record_write(1);
        assert!(manager.should_reclaim());

        // 冻结后可写回到 0，总账 500 未超 L，不触发。
        manager.release_active(500);
        assert!(!manager.should_reclaim());

        // 冻结表积压到 900（总账 >= 1000），可写 <= 低水位 (250) 时不把小表切碎；超过 250 才提前收紧。
        manager.record_recovered(400);
        manager.record_write(250);
        assert_eq!(manager.usage().total_bytes, 1150);
        assert!(!manager.should_reclaim());
        manager.record_write(1);
        assert!(manager.should_reclaim());
    }

    // 超额时按可写表从大到小冻结，压到低水位以下立刻停手，不波及最小的表。
    #[test]
    fn reclaim_freezes_largest_regions_until_low_watermark() {
        let manager = Arc::new(WriteBufferManager::new(1000, None));
        let log = Arc::new(Mutex::new(Vec::new()));
        let now = Instant::now();

        let small = FakeRegion::new("small", &manager, &log);
        let medium = FakeRegion::new("medium", &manager, &log);
        let large = FakeRegion::new("large", &manager, &log);
        let _g1 = manager.register(Arc::downgrade(&small) as Weak<dyn ReclaimTarget>);
        let _g2 = manager.register(Arc::downgrade(&medium) as Weak<dyn ReclaimTarget>);
        let _g3 = manager.register(Arc::downgrade(&large) as Weak<dyn ReclaimTarget>);

        // 合计 600 >= mutable_limit(500)，low_watermark = 250。
        // 冻完 large(300) 剩 300 > 250，继续冻 medium(200) 剩 100 <= 250，停手保留 small(100)。
        small.write_at(100, now);
        medium.write_at(200, now);
        large.write_at(300, now);

        let frozen = manager.reclaim_at(now);
        assert_eq!(frozen, 2);
        assert_eq!(*log.lock().unwrap(), vec!["large", "medium"]);
        assert_eq!(large.active_memtable_bytes(), 0);
        assert_eq!(medium.active_memtable_bytes(), 0);
        assert_eq!(small.active_memtable_bytes(), 100);
        assert_eq!(manager.usage().active_bytes, 100);
        assert_eq!(manager.usage().total_bytes, 600);
    }

    // 启用年龄兜底时，触发全局挑选先把超龄的非空冷表按从老到新冻掉，再按大小补足到低水位。
    #[test]
    fn reclaim_prioritizes_expired_cold_regions_before_largest() {
        let manager = Arc::new(WriteBufferManager::new(1000, Some(Duration::from_secs(60))));
        let log = Arc::new(Mutex::new(Vec::new()));
        let base = Instant::now();

        let oldest_cold = FakeRegion::new("oldest_cold", &manager, &log);
        let older_cold = FakeRegion::new("older_cold", &manager, &log);
        let hot_big = FakeRegion::new("hot_big", &manager, &log);
        let hot_small = FakeRegion::new("hot_small", &manager, &log);
        let _g1 = manager.register(Arc::downgrade(&oldest_cold) as Weak<dyn ReclaimTarget>);
        let _g2 = manager.register(Arc::downgrade(&older_cold) as Weak<dyn ReclaimTarget>);
        let _g3 = manager.register(Arc::downgrade(&hot_big) as Weak<dyn ReclaimTarget>);
        let _g4 = manager.register(Arc::downgrade(&hot_small) as Weak<dyn ReclaimTarget>);

        oldest_cold.write_at(20, base);
        older_cold.write_at(30, base + Duration::from_secs(10));
        let recent = base + Duration::from_secs(90);
        hot_big.write_at(350, recent);
        hot_small.write_at(150, recent);

        // 此时 now = base + 100s：oldest_cold(100s) 与 older_cold(90s) 均超过 60s，优先按年龄冻掉；
        // 剩余 active = 500 > low_watermark(250)，再冻 hot_big(350)，剩余 150 <= 250 停手。
        let frozen = manager.reclaim_at(base + Duration::from_secs(100));
        assert_eq!(frozen, 3);
        assert_eq!(
            *log.lock().unwrap(),
            vec!["oldest_cold", "older_cold", "hot_big"]
        );
        assert_eq!(hot_small.active_memtable_bytes(), 150);
    }

    // 某个候选冻结失败时不中断整轮，跳过它继续冻结次大候选直到压回低水位。
    #[test]
    fn reclaim_skips_failed_region_and_continues_to_next_candidate() {
        let manager = Arc::new(WriteBufferManager::new(1000, None));
        let log = Arc::new(Mutex::new(Vec::new()));
        let now = Instant::now();

        let broken = FakeRegion::new("broken", &manager, &log);
        let healthy = FakeRegion::new("healthy", &manager, &log);
        let _g1 = manager.register(Arc::downgrade(&broken) as Weak<dyn ReclaimTarget>);
        let _g2 = manager.register(Arc::downgrade(&healthy) as Weak<dyn ReclaimTarget>);

        broken.write_at(400, now);
        broken.set_fail_freeze(true);
        healthy.write_at(300, now);

        // broken 失败后，应继续冻结 healthy；尽管 broken 的 400 仍高于 250，无更多候选后安全结束。
        let frozen = manager.reclaim_at(now);
        assert_eq!(frozen, 1);
        assert_eq!(*log.lock().unwrap(), vec!["healthy"]);
        assert_eq!(healthy.active_memtable_bytes(), 0);
        assert_eq!(broken.active_memtable_bytes(), 400);
    }

    // 注销或释放的目标不再被选中，死弱引用会在挑选时自动从注册表清理。
    #[test]
    fn reclaim_cleans_up_dropped_and_unregistered_targets() {
        let manager = Arc::new(WriteBufferManager::new(1000, None));
        let log = Arc::new(Mutex::new(Vec::new()));
        let now = Instant::now();

        let unregistered = FakeRegion::new("unregistered", &manager, &log);
        let guard_unregistered =
            manager.register(Arc::downgrade(&unregistered) as Weak<dyn ReclaimTarget>);
        guard_unregistered.unregister();
        assert_eq!(manager.registered_count(), 0);

        let dropped_guard = {
            let dropped = FakeRegion::new("dropped", &manager, &log);
            let guard = manager.register(Arc::downgrade(&dropped) as Weak<dyn ReclaimTarget>);
            // 故意让目标提前释放而守卫仍在，验证挑选时会自动清理失效弱引用。
            guard
        };
        let active = FakeRegion::new("active", &manager, &log);
        let _active_guard = manager.register(Arc::downgrade(&active) as Weak<dyn ReclaimTarget>);
        assert_eq!(manager.registered_count(), 2);

        active.write_at(600, now);
        let frozen = manager.reclaim_at(now);
        assert_eq!(frozen, 1);
        assert_eq!(*log.lock().unwrap(), vec!["active"]);
        assert_eq!(manager.registered_count(), 1);
        drop(dropped_guard);
    }

    // 多线程同时超额时，只有一个线程拿到协调锁执行挑选，其余直接跳过，不惊群冻光所有表。
    #[test]
    fn concurrent_reclaim_prevents_thundering_herd() {
        run_with_deadline("并发挑选防惊群", || {
            let manager = Arc::new(WriteBufferManager::new(1000, None));
            let log = Arc::new(Mutex::new(Vec::new()));
            let now = Instant::now();

            let first = FakeRegion::new("first", &manager, &log);
            let second = FakeRegion::new("second", &manager, &log);
            let _g1 = manager.register(Arc::downgrade(&first) as Weak<dyn ReclaimTarget>);
            let _g2 = manager.register(Arc::downgrade(&second) as Weak<dyn ReclaimTarget>);

            // 两个表合计 600 >= 500；冻完 first(400) 后剩 200 <= 250，不应动 second。
            first.write_at(400, now);
            second.write_at(200, now);

            let entered = Arc::new(Barrier::new(2));
            let release = Arc::new(Barrier::new(2));
            let entered_hook = Arc::clone(&entered);
            let release_hook = Arc::clone(&release);
            first.set_on_freeze_hook(move || {
                entered_hook.wait();
                release_hook.wait();
            });

            let m1 = Arc::clone(&manager);
            let t1 = thread::spawn(move || m1.reclaim_at(now));

            // 等第一个线程进入冻结并持有协调锁后，再由主线程并发触发一次挑选。
            entered.wait();
            assert_eq!(manager.reclaim_at(now), 0, "已有线程在挑选时不应重入");
            release.wait();

            assert_eq!(t1.join().unwrap(), 1);
            assert_eq!(*log.lock().unwrap(), vec!["first"]);
            assert_eq!(second.active_memtable_bytes(), 200);
        });
    }
}
