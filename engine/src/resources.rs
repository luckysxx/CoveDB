//! 多个库共用的资源。
//!
//! 一个进程里可能同时打开很多个库（多 region 时每个 region 一个）。有些资源如果每个库
//! 各备一份，总量会跟着库的个数涨；把它们放进一个 [`SharedResources`]，由打开这些库的
//! 一方建一份，打开每个库时传进去，总量就由这一份决定。
//!
//! 块缓存按容量共享：所有库的块放进同一个缓存，一个总容量，一起淘汰，热的库自然多占。
//! 缓存的键是 `(文件的唯一 ID, 块的起点)`，不同库的文件不会撞。flush 池与 compaction 池
//! 分别按需创建并共享。以后 memtable 的总额度也放在这里。
//!
//! 单独使用一个库时，也是先建一份共享资源再打开，只是用它的只有一个库：引擎里只有一条
//! 打开的路径。
//!
//! 共享资源用 `Arc` 传：每个库拿一份指针，最后一个持有者放手时资源才释放。

use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::scheduler::Scheduler;
use crate::table::{BlockCache, new_block_cache};
pub use crate::write_buffer::MemtableUsage;
use crate::write_buffer::WriteBufferManager;

/// 共享资源的配置：资源的总量，不论有几个库在用。
///
/// 每个库自己的配置（memtable 上限、块大小、合并策略等）在
/// [`crate::lsm_storage::LsmStorageOptions`] 里。
#[derive(Debug, Clone)]
pub struct SharedOptions {
    /// 块缓存的总容量，字节。为 0 时不用块缓存，每次读块都从文件读。
    pub block_cache_size: usize,
    /// 共享 flush 池的 worker 数，所有 region 合计，默认一个。
    pub flush_workers: NonZeroUsize,
    /// 共享 compaction 池的 worker 数，所有 region 合计，默认一个。
    /// 池子大小即全引擎的合并并发上限。
    pub compaction_workers: NonZeroUsize,
    /// 全部 region 的 memtable 内存总额度，字节。为 0 时不设全局上限，
    /// 仅按各 region 自己的 `memtable_size_limit` 冻结。
    pub memtable_memory_limit: usize,
    /// 冷表年龄兜底阈值：触发全局 memtable 冻结时，距首次写入超过此时长的非空可写表
    /// 优先被冻结，防止冷 region 的 WAL 长期无法清理。`None` 表示不启用年龄兜底。
    pub memtable_auto_flush_age: Option<Duration>,
}

impl Default for SharedOptions {
    fn default() -> Self {
        Self {
            block_cache_size: 0,
            flush_workers: NonZeroUsize::MIN,
            compaction_workers: NonZeroUsize::MIN,
            memtable_memory_limit: 0,
            memtable_auto_flush_age: None,
        }
    }
}

/// 多个库共用的资源，见模块的说明。
pub struct SharedResources {
    /// 所有库共用的块缓存。容量设为 0 时没有缓存。
    ///
    /// 库里的文件被合并删掉、库被关掉之后，它们的块不主动清出缓存，留给淘汰：
    /// ID 不会重复，留着不会读错，只是暂时占着容量；而 R03 分裂之后，父 region 的文件由
    /// 子 region 共用，父 region 关闭时清掉这些块，子 region 就命中不了了。
    block_cache: Option<Arc<BlockCache>>,
    flush_pool: Mutex<Option<Arc<Scheduler>>>,
    flush_workers: NonZeroUsize,
    compaction_pool: Mutex<Option<Arc<Scheduler>>>,
    compaction_workers: NonZeroUsize,
    write_buffer: Arc<WriteBufferManager>,
}

impl SharedResources {
    /// 按 `options` 建一份共享资源。
    pub fn new(options: SharedOptions) -> Self {
        let cache_size = options.block_cache_size;
        Self {
            block_cache: (cache_size > 0).then(|| Arc::new(new_block_cache(cache_size as u64))),
            flush_pool: Mutex::default(),
            flush_workers: options.flush_workers,
            compaction_pool: Mutex::default(),
            compaction_workers: options.compaction_workers,
            write_buffer: Arc::new(WriteBufferManager::new(
                options.memtable_memory_limit,
                options.memtable_auto_flush_age,
            )),
        }
    }

    /// 同一份资源只在第一次请求时启动 flush 池；启动失败后允许下次再试。
    pub(crate) fn flush_pool(&self) -> std::io::Result<Arc<Scheduler>> {
        get_or_init_pool(&self.flush_pool, "lsm-flush", self.flush_workers)
    }

    /// 同一份资源只在第一次请求时启动 compaction 池；启动失败后允许下次再试。
    /// 策略是 `NoCompaction` 的库不调用它，不会平白启动合并线程。
    pub(crate) fn compaction_pool(&self) -> std::io::Result<Arc<Scheduler>> {
        get_or_init_pool(
            &self.compaction_pool,
            "lsm-compaction",
            self.compaction_workers,
        )
    }

    /// 块缓存；没有缓存时是 `None`。克隆出的指针指向同一个缓存。
    pub(crate) fn block_cache(&self) -> Option<Arc<BlockCache>> {
        self.block_cache.clone()
    }

    /// 块缓存里现在有几个块、一共多少字节。没有缓存时都是 0。
    ///
    /// 这是所有库加在一起的占用：缓存不按库分开计数。
    pub fn block_cache_usage(&self) -> (u64, u64) {
        let Some(block_cache) = &self.block_cache else {
            return (0, 0);
        };
        block_cache.run_pending_tasks();
        (block_cache.entry_count(), block_cache.weighted_size())
    }

    /// 全部库合在一起的 memtable 内存占用（总字节与可写字节）。
    pub fn memtable_usage(&self) -> MemtableUsage {
        self.write_buffer.usage()
    }

    /// 跨 region 的 memtable 额度管理器。
    pub(crate) fn write_buffer(&self) -> &Arc<WriteBufferManager> {
        &self.write_buffer
    }

    /// 若全局 memtable 达到高水位，挑选一批 region 冻结并通知刷盘池。
    pub(crate) fn reclaim_memtable_if_needed(&self) {
        self.write_buffer.reclaim_if_needed();
    }

    #[cfg(test)]
    pub(crate) fn has_compaction_pool(&self) -> bool {
        self.compaction_pool.lock().unwrap().is_some()
    }
}

/// 懒初始化一个共享调度池：首次请求时创建并缓存，失败时不写入，下次调用仍可重试。
fn get_or_init_pool(
    slot: &Mutex<Option<Arc<Scheduler>>>,
    name_prefix: &str,
    workers: NonZeroUsize,
) -> std::io::Result<Arc<Scheduler>> {
    let mut lock = slot.lock().unwrap();
    match &*lock {
        Some(pool) => Ok(Arc::clone(pool)),
        None => {
            let pool = Arc::new(Scheduler::new(name_prefix, workers.get())?);
            *lock = Some(Arc::clone(&pool));
            Ok(pool)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // 并发打开的 region 取得同一个池；没有 region 请求时不启动线程。
    #[test]
    fn concurrent_regions_share_one_flush_pool() {
        let resources = SharedResources::new(SharedOptions::default());
        assert!(resources.flush_pool.lock().unwrap().is_none());
        let start = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            let open = || {
                start.wait();
                resources.flush_pool().unwrap()
            };
            let first = scope.spawn(open);
            let second = open();
            assert!(Arc::ptr_eq(&first.join().unwrap(), &second));
            assert!(Arc::ptr_eq(&second, &resources.flush_pool().unwrap()));
        });
    }

    // 并发打开的 region 取得同一个 compaction 池，且与 flush 池互相独立；未请求时不启动。
    #[test]
    fn concurrent_regions_share_one_compaction_pool() {
        let resources = SharedResources::new(SharedOptions::default());
        assert!(resources.compaction_pool.lock().unwrap().is_none());
        let start = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            let open = || {
                start.wait();
                resources.compaction_pool().unwrap()
            };
            let first = scope.spawn(open);
            let second = open();
            let first = first.join().unwrap();
            assert!(Arc::ptr_eq(&first, &second));
            assert!(Arc::ptr_eq(&second, &resources.compaction_pool().unwrap()));
            assert!(!Arc::ptr_eq(&second, &resources.flush_pool().unwrap()));
        });
    }

    // 容量为 0 时没有缓存，占用报 0。
    #[test]
    fn zero_capacity_means_no_block_cache() {
        let resources = SharedResources::new(SharedOptions {
            block_cache_size: 0,
            ..SharedOptions::default()
        });

        assert!(resources.block_cache().is_none());
        assert_eq!(resources.block_cache_usage(), (0, 0));
    }

    // 容量不为 0 时有一个缓存；每次取出的都是同一个，按给定的容量建。
    #[test]
    fn every_caller_gets_the_same_block_cache() {
        let resources = SharedResources::new(SharedOptions {
            block_cache_size: 1 << 20,
            ..SharedOptions::default()
        });

        let first = resources.block_cache().unwrap();
        let second = resources.block_cache().unwrap();

        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(first.policy().max_capacity(), Some(1 << 20));
        assert_eq!(resources.block_cache_usage(), (0, 0));
    }

    // 默认不设全局 memtable 额度，初始占用为 0；配置额度后原样传入管理器。
    #[test]
    fn memtable_budget_defaults_to_unlimited_and_tracks_configured_limit() {
        let defaults = SharedResources::new(SharedOptions::default());
        assert_eq!(defaults.write_buffer().limit(), 0);
        assert_eq!(defaults.memtable_usage(), MemtableUsage::default());

        let limited = SharedResources::new(SharedOptions {
            memtable_memory_limit: 4 << 20,
            ..SharedOptions::default()
        });
        assert_eq!(limited.write_buffer().limit(), 4 << 20);
        assert_eq!(limited.memtable_usage(), MemtableUsage::default());
    }
}
