//! 路由层（客户端）：把"一个 key"翻译成"哪个 region、哪个版本"，出错时修正缓存再重发。
//!
//! 调用方只说 `put("hello", ...)`，不知道 region 的存在。路由层手里只有一份缓存，
//! 丢了可以从 `Store` 重新要，旧了由版本号发现并纠正，它不是权威。
//!
//! ```text
//! Router::put("hello", v)
//!   ① 查缓存：哪个 region 包含 "hello"？没命中 → 问 Store::region_by_key，放进缓存
//!   ② 用缓存里的 (region ID, 版本号) 发 Store::put
//!   ③ 看结果：
//!        成功             → 返回
//!        EpochNotMatch    → 用错误带回的当前记录更新缓存，回到 ①
//!        RegionNotFound   → 从缓存里删掉用过的那一项，回到 ①
//!        KeyNotInRegion   → 不重试（版本号对得上还算错，是路由层的错）
//!        Storage          → 不重试
//!   最多试 MAX_ATTEMPTS 次，用完返回最后一次的错误
//! ```
//!
//! 缓存按需、逐个 region 加载（TiKV 客户端 client-go 的做法）：启动时是空的，查不到才去要；
//! 放进新记录前删掉与它范围重叠的旧项，所以缓存里的范围互不重叠，但中间可以有空洞。
//!
//! 写批次按 region 拆开，各组分别发：每组在自己的 region 里原子，组与组之间不原子。
//! region 的边界调用方看不见、而且会变（分裂），所以不能要求调用方的批次落在一个 region 里。
//! 跨 region 的原子性由以后的事务层提供，与 TiKV 的 raw KV 与事务 KV 的分层相同。

use std::collections::{BTreeMap, VecDeque};
use std::ops::Bound;
use std::sync::{Arc, RwLock};

use bytes::Bytes;
use lsm::lsm_storage::{WriteBatchRecord, WriteOptions};

use crate::error::{Error, Result};
use crate::range::{normalize_range, successor};
use crate::region::{RegionContext, RegionMeta};
use crate::store::Store;

/// 扫描时每批向服务端要多少条。与 TiKV 客户端 client-go 的默认值相同。
pub const SCAN_BATCH_SIZE: usize = 256;

/// 一个请求最多试几次。同一个进程里缓存过期刷新后立刻重发就能成功，不需要等待。
// TODO: 隔上网络以后改成"总等待时间有上限、两次之间退避"，像 TiKV 客户端的 Backoffer。
pub const MAX_ATTEMPTS: usize = 5;

/// 客户端缓存的 region 记录：下界 → 记录。范围互不重叠，中间可以有空洞。
#[derive(Debug, Default)]
pub struct RegionCache {
    by_start: BTreeMap<Vec<u8>, RegionMeta>,
}

impl RegionCache {
    /// 空的缓存。
    pub fn new() -> Self {
        Self::default()
    }

    /// 缓存里包含 `key` 的 region；没有时返回 `None`。
    ///
    /// 下界不大于 `key` 的项里下界最大的那个只是候选：缓存有空洞，它的范围可能在 `key`
    /// 之前就结束了，要再用 `contains` 确认。
    pub fn find(&self, key: &[u8]) -> Option<RegionMeta> {
        // 1. 与 RegionTable::locate 相同的 range(..=key).next_back() 找候选
        // 2. 候选的 contains(key) 为真才返回它的副本
        let (_, meta) = self
            .by_start
            .range::<[u8], _>((Bound::Unbounded, Bound::Included(key)))
            .next_back()?;
        if meta.contains(key) {
            return Some(meta.clone());
        }
        None
    }

    /// 放进一条记录：先删掉与它范围重叠的所有旧项，再插入。
    ///
    /// 与新范围 `[s, e)` 重叠的旧项有两种：
    ///
    /// ```text
    /// 新：              [s ─────────── e)
    /// 旧：   [a ──────────── b)                ← 下界在 s 之前、上界在 s 之后：前一项
    ///                     [c ── d)  [f ─────── g)  ← 下界落在 [s, e) 里
    /// ```
    ///
    /// 上界正好等于 `s` 的前一项不重叠（左闭右开），要留着。
    pub fn insert(&mut self, meta: RegionMeta) {
        let start = meta.start_key.as_slice();
        let mut deletes: Vec<Vec<u8>> = Vec::new();

        // 前一项：下界在 start 之前的最后一项；上界没有或伸过了 start 才算重叠。
        let previous = self
            .by_start
            .range::<[u8], _>((Bound::Unbounded, Bound::Excluded(start)))
            .next_back();
        if let Some((previous_start, previous_meta)) = previous {
            let overlaps = match &previous_meta.end_key {
                None => true,
                Some(previous_end) => previous_end.as_slice() > start,
            };
            if overlaps {
                deletes.push(previous_start.clone());
            }
        }

        // 下界落在 [start, end) 里的项都重叠。
        let upper = match meta.end_key.as_deref() {
            Some(end) => Bound::Excluded(end),
            None => Bound::Unbounded,
        };
        let inside = self
            .by_start
            .range::<[u8], _>((Bound::Included(start), upper));
        for (inside_start, _) in inside {
            deletes.push(inside_start.clone());
        }

        for key in deletes {
            self.by_start.remove(&key);
        }
        self.by_start.insert(meta.start_key.clone(), meta);
    }

    /// 删掉 `stale` 这一项：只有缓存里同一个下界上放的还是这一条记录（ID、范围、版本号都相同）
    /// 时才删；别的线程已经换成别的 region 或同一个 region 的新版本，就不动。
    pub fn invalidate(&mut self, stale: &RegionMeta) {
        let meta = match self.by_start.get(&stale.start_key) {
            None => return,
            Some(meta) => meta,
        };
        if meta == stale {
            self.by_start.remove(&stale.start_key);
        }
    }

    /// 缓存里全部记录，按下界从小到大。
    pub fn regions(&self) -> Vec<RegionMeta> {
        self.by_start.values().cloned().collect()
    }
}

/// 路由层。多个线程可以共用一个 `Router`。
pub struct Router {
    store: Arc<Store>,
    /// 读多写少：查缓存拿读锁，修正缓存拿写锁。
    cache: RwLock<RegionCache>,
}

impl Router {
    /// 缓存为空的路由层。
    pub fn new(store: Arc<Store>) -> Self {
        Self {
            store,
            cache: RwLock::new(RegionCache::new()),
        }
    }

    /// 读一个 key。
    ///
    /// # Errors
    ///
    /// 重试用完时返回最后一次的错误；[`Error::KeyNotInRegion`] 与 [`Error::Storage`] 不重试，
    /// 直接返回。
    pub fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.with_retry(key, |meta| self.store.get(&RegionContext::from(meta), key))
    }

    /// 写入一条记录。错误同 [`Router::get`]。
    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.with_retry(key, |meta| {
            self.store.put(&RegionContext::from(meta), key, value)
        })
    }

    /// 删除一个 key。错误同 [`Router::get`]。
    pub fn delete(&self, key: &[u8]) -> Result<()> {
        self.with_retry(key, |meta| {
            self.store.delete(&RegionContext::from(meta), key)
        })
    }

    /// 按 key 从小到大扫描 `lower` 到 `upper` 之间的记录，可以跨多个 region。每批要
    /// [`SCAN_BATCH_SIZE`] 条，见 [`Router::scan_with_batch_size`]。
    pub fn scan(&self, lower: Bound<&[u8]>, upper: Bound<&[u8]>) -> Scanner<'_> {
        self.scan_with_batch_size(lower, upper, SCAN_BATCH_SIZE)
    }

    /// 同 [`Router::scan`]，每批向服务端要 `batch_size` 条。
    ///
    /// 返回的 [`Scanner`] 是惰性的：要下一条时缓冲空了才去要下一批，用 `.take(n)` 只取
    /// 前几条时不会多要。不是一致快照：各批在不同时刻读。
    ///
    /// # Panics
    ///
    /// `batch_size` 为 0 时：一批 0 条永远推进不了，扫描会卡住。这是调用方的编程错误。
    pub fn scan_with_batch_size(
        &self,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
        batch_size: usize,
    ) -> Scanner<'_> {
        Scanner::new(self, lower, upper, batch_size)
    }

    /// 写入一批记录：按 region 分组，每组发一次 `Store::write_batch`。
    ///
    /// 每组在自己的 region 里原子；**组与组之间不原子**：中途有一组最终失败时，已经成功的
    /// 组不会撤回。同一个 key 出现几次时后面的覆盖前面的（同一个 key 总在同一组，组内顺序不变）。
    ///
    /// 一组收到缓存过期的错误时，修正缓存后把这一组的记录放回去**重新分组**：region 可能
    /// 已经分裂，这一组的 key 可能分散到了几个 region。
    ///
    /// # Errors
    ///
    /// 同 [`Router::get`]；返回的是失败的那一组的错误。
    pub fn write_batch<T: AsRef<[u8]>>(
        &self,
        batch: &[WriteBatchRecord<T>],
        options: WriteOptions,
    ) -> Result<()> {
        // 借用调用方的数据，不复制字节；后面分组、重试都用这一种类型。
        let mut pending: Vec<WriteBatchRecord<&[u8]>> = batch
            .iter()
            .map(|record| match record {
                WriteBatchRecord::Put(key, value) => {
                    WriteBatchRecord::Put(key.as_ref(), value.as_ref())
                }
                WriteBatchRecord::Delete(key) => WriteBatchRecord::Delete(key.as_ref()),
            })
            .collect();
        let mut last_error = None;
        for _ in 0..MAX_ATTEMPTS {
            if pending.is_empty() {
                return Ok(());
            }
            let groups = self.group_by_region(pending);
            pending = Vec::new();
            for (meta, records) in groups {
                let ctx = RegionContext {
                    region_id: meta.id,
                    version: meta.version,
                };
                if let Err(error) = self.store.write_batch(&ctx, &records, options) {
                    if !self.refresh_on_error(&meta, &error) {
                        return Err(error);
                    }
                    pending.extend(records);
                    last_error = Some(error);
                }
            }
        }
        if pending.is_empty() {
            return Ok(());
        }
        Err(last_error.expect("还有没写完的记录，说明至少失败过一次"))
    }

    /// 按缓存把记录分组：每个 region 一组，组内保持原来的顺序。缓存没命中的 key 会去
    /// `Store` 要它的 region。
    // TODO: 一批跨很多 region 时，线性查找组会变慢，可以加一个 RegionId → 组下标的 HashMap；先用基准确认。
    fn group_by_region<'a>(
        &self,
        records: Vec<WriteBatchRecord<&'a [u8]>>,
    ) -> Vec<(RegionMeta, Vec<WriteBatchRecord<&'a [u8]>>)> {
        let mut groups: Vec<(RegionMeta, Vec<WriteBatchRecord<&[u8]>>)> = Vec::new();
        for record in records {
            let (WriteBatchRecord::Put(key, _) | WriteBatchRecord::Delete(key)) = record;
            let meta = self.locate(key);
            let found = groups
                .iter_mut()
                .find(|(group_meta, _)| group_meta.id == meta.id);
            match found {
                Some((_, group)) => group.push(record),
                None => groups.push((meta, vec![record])),
            }
        }
        groups
    }

    /// 单个请求的重试循环：找包含 `key` 的 region，把它的记录交给 `request`；缓存过期就修正
    /// 后重来，最多 [`MAX_ATTEMPTS`] 次。
    ///
    /// `request` 是一个闭包：拿到这一次用的 `&RegionMeta`，发出真正的请求。`get`、`put`、
    /// `delete`、扫描的一批只有这一步不同，所以由调用方传进来，例如
    /// `|meta| self.store.get(&RegionContext::from(meta), key)`。交的是整条记录而不只是
    /// ID 与版本号，因为扫描还要用这条记录的上界决定下一批从哪里开始。
    /// `Fn` 表示这个闭包可以被调用多次（每次重试调一次），而且调用时不改它捕获的变量。
    fn with_retry<R>(&self, key: &[u8], request: impl Fn(&RegionMeta) -> Result<R>) -> Result<R> {
        let mut last_error = None;
        for _ in 0..MAX_ATTEMPTS {
            let meta = self.locate(key);
            match request(&meta) {
                Ok(res) => {
                    return Ok(res);
                }
                Err(e) => {
                    if !self.refresh_on_error(&meta, &e) {
                        return Err(e);
                    }
                    last_error = Some(e);
                }
            }
        }
        Err(last_error.expect("MAX_ATTEMPTS 大于 0，至少试过一次"))
    }

    /// 包含 `key` 的 region 的记录：先查缓存，没命中就问 `Store`，放进缓存再返回。
    fn locate(&self, key: &[u8]) -> RegionMeta {
        // 拿着读锁去拿写锁会等自己放锁，永远等不到，所以先放读锁。
        // 问 Store 时不拿任何锁：以后那是一次远程请求，拿着写锁会挡住所有线程查缓存。
        // 两个线程同时没命中、先后插入同一条记录也没关系，insert 会先删重叠的旧项。
        let cache = self.cache.read().unwrap();
        match cache.find(key) {
            Some(meta) => meta,
            None => {
                drop(cache);
                let meta = self.store.region_by_key(key);
                let mut guard = self.cache.write().unwrap();
                guard.insert(meta.clone());
                meta
            }
        }
    }

    /// 按请求失败的原因修正缓存。返回 `true` 表示是缓存过期、已经修正、可以重发。
    ///
    /// - [`Error::EpochNotMatch`]：把错误带回的当前记录放进缓存（会顶掉 `used` 这一项）。
    /// - [`Error::RegionNotFound`]：从缓存里删掉 `used`。
    /// - 其余：不动缓存，返回 `false`。
    fn refresh_on_error(&self, used: &RegionMeta, error: &Error) -> bool {
        match error {
            Error::EpochNotMatch { current, .. } => {
                let mut guard = self.cache.write().unwrap();
                guard.insert(current.clone());
                true
            }
            Error::RegionNotFound(_) => {
                let mut guard = self.cache.write().unwrap();
                guard.invalidate(used);
                true
            }
            _ => false,
        }
    }
}

/// 跨 region 的扫描器，由 [`Router::scan`] 创建。
///
/// 一批批地向服务端要，按 key 接起来：
///
/// ```text
/// 缓冲里还有 → 交出一条
/// 缓冲空了、没结束 → 要下一批（fetch）：
///   cur 已经到达 end → 结束
///   找包含 cur 的 region，要 [cur, end) 的最多 batch_size 条（缓存过期时修正后重试）
///   满一批 → cur = successor(最后一个 key)，下一批还从这里要
///   不满   → 这个 region 扫完了：cur = 这次所用记录的上界；没有上界 → 结束
/// ```
///
/// 每批都按 `cur` 重新找 region，不记"当前是哪个 region"：换 region、途中分裂都由这一条
/// 处理，`cur` 正好落在上界上时找到的就是下一个 region。"不满就跳到上界"用的是这次成功
/// 请求所用的那条记录：它的版本号对得上，范围就是服务端此刻的范围，所以不会漏掉一段。
///
/// 出错时交出一项 `Err`，之后一直返回 `None`；已经交出的记录不能当作完整结果。
///
/// `'a` 是借用的 [`Router`] 至少要活多久：扫描器不能比它借用的路由层活得久。
pub struct Scanner<'a> {
    router: &'a Router,
    /// 下一个要读的 key。
    cur: Vec<u8>,
    /// 范围的上界，不包含；`None` 表示没有上界。
    end: Option<Vec<u8>>,
    batch_size: usize,
    /// 已经要来、还没交出的记录。从前面取，用 `VecDeque` 不必挪动后面的元素。
    buffer: VecDeque<(Bytes, Bytes)>,
    /// 范围扫完了，或者出过错。为真以后不再去要。
    finished: bool,
}

impl<'a> Scanner<'a> {
    /// 规范范围、准备好第一批之前的状态；不发任何请求。
    ///
    /// # Panics
    ///
    /// `batch_size` 为 0 时，见 [`Router::scan_with_batch_size`]。
    fn new(
        router: &'a Router,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
        batch_size: usize,
    ) -> Self {
        // 范围为空时不必在这里判断：第一次 fetch 会发现 cur 不小于 end，不发请求就结束。
        assert!(batch_size > 0, "批大小不能为 0：一批 0 条永远推进不了扫描");
        let (start, end) = normalize_range(lower, upper);
        Self {
            router,
            cur: start,
            end,
            batch_size,
            buffer: VecDeque::new(),
            finished: false,
        }
    }

    /// 要下一批，放进 `buffer`，推进 `cur`，必要时把 `finished` 置为真。
    ///
    /// 可能放进 0 条（例如中间有一个空的 region），这时还没结束，调用方要接着要。
    fn fetch(&mut self) -> Result<()> {
        if let Some(end) = &self.end
            && self.cur >= *end
        {
            self.finished = true;
            return Ok(());
        }
        // 除了这一批，还要带出这次所用记录的上界：它的版本号对得上，不满一批时跳到这里不会漏。
        let (batch, region_end) = self.router.with_retry(&self.cur, |meta| {
            let ctx = RegionContext::from(meta);
            let batch =
                self.router
                    .store
                    .scan(&ctx, &self.cur, self.end.as_deref(), self.batch_size)?;
            Ok((batch, meta.end_key.clone()))
        })?;
        if batch.len() == self.batch_size {
            // 满一批：这个 region 可能还有，从最后一个 key 的下一个接着要
            let (last_key, _) = batch.last().expect("满一批，至少有一条");
            self.cur = successor(last_key);
        } else {
            // 不满：这个 region 在 [cur, end) 里的部分扫完了，跳到它的上界
            match region_end {
                None => self.finished = true,
                Some(region_end) => self.cur = region_end,
            }
        }
        self.buffer.extend(batch);
        Ok(())
    }
}

impl Iterator for Scanner<'_> {
    type Item = Result<(Bytes, Bytes)>;

    /// 下一条记录；扫完或出过错之后返回 `None`。
    fn next(&mut self) -> Option<Self::Item> {
        // 先看缓冲再看 finished：最后一批是在 finished 变为真的那次 fetch 里放进来的。
        // 要循环：一批可能是空的（中间有空的 region），还没结束就接着要。
        loop {
            match self.buffer.pop_front() {
                Some(record) => return Some(Ok(record)),
                None => {
                    if self.finished {
                        return None;
                    }
                    match self.fetch() {
                        Ok(_) => continue,
                        Err(e) => {
                            self.finished = true;
                            return Some(Err(e));
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use lsm::compaction::CompactionOptions;
    use lsm::lsm_storage::LsmStorageOptions;
    use lsm::resources::SharedOptions;

    use super::*;
    use crate::region::{RegionId, RegionState};
    use crate::store::StoreOptions;

    /// 测试用的记录：范围 `[start, end)`，状态正常。
    fn meta(id: u64, start: &[u8], end: Option<&[u8]>, version: u64) -> RegionMeta {
        RegionMeta {
            id: RegionId(id),
            start_key: start.to_vec(),
            end_key: end.map(|end| end.to_vec()),
            version,
            state: RegionState::Normal,
        }
    }

    /// 缓存里各项的 `(ID, 版本号)`，按下界排好。
    fn cached(cache: &RegionCache) -> Vec<(u64, u64)> {
        cache
            .regions()
            .iter()
            .map(|meta| (meta.id.0, meta.version))
            .collect()
    }

    /// 打开一个按 `g`、`p` 切成三个 region 的 store，配上缓存为空的路由层。
    /// region 1 是 `["", "g")`，2 是 `["g", "p")`，3 是 `["p", +∞)`，版本号都是 1。
    fn open(dir: &Path) -> (Arc<Store>, Router) {
        open_with_splits(dir, &[b"g", b"p"])
    }

    /// 按给定的切分点打开 store，配上缓存为空的路由层。
    fn open_with_splits(dir: &Path, split_keys: &[&[u8]]) -> (Arc<Store>, Router) {
        let options = StoreOptions {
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
        };
        let store = Arc::new(Store::open(dir, options).unwrap());
        let router = Router::new(Arc::clone(&store));
        (store, router)
    }

    /// 往路由层的缓存里塞一条记录，模拟缓存过期或算错。
    fn seed(router: &Router, meta: RegionMeta) {
        router.cache.write().unwrap().insert(meta);
    }

    /// 绕过路由层与检查，直接看某个 region 的 Db 里这个 key 的值：数据实际落在了哪里。
    fn read(store: &Store, region: u64, key: &[u8]) -> Option<Bytes> {
        let region = store.region(RegionId(region)).unwrap();
        region.db().get(key).unwrap()
    }

    // ---- RegionCache ----

    // 找 key：候选的范围在 key 之前就结束时（缓存有空洞）算没找到。
    #[test]
    fn find_respects_holes() {
        let mut cache = RegionCache::new();
        cache.insert(meta(2, b"g", Some(b"p"), 1));
        assert_eq!(cache.find(b"g").map(|meta| meta.id), Some(RegionId(2)));
        assert_eq!(cache.find(b"hello").map(|meta| meta.id), Some(RegionId(2)));
        assert_eq!(cache.find(b"apple"), None);
        assert_eq!(cache.find(b"p"), None);
        assert_eq!(cache.find(b"zebra"), None);

        cache.insert(meta(3, b"p", None, 1));
        assert_eq!(cache.find(b"zebra").map(|meta| meta.id), Some(RegionId(3)));
        assert_eq!(
            cache.find(&[0xff; 8]).map(|meta| meta.id),
            Some(RegionId(3))
        );
    }

    // 放进新记录时删掉与它重叠的旧项：下界在它之前但伸进来的前一项，以及下界落在它里面的项。
    #[test]
    fn insert_removes_overlapping() {
        let mut cache = RegionCache::new();
        cache.insert(meta(1, b"a", Some(b"h"), 1));
        cache.insert(meta(2, b"h", Some(b"p"), 1));
        cache.insert(meta(3, b"p", None, 1));

        cache.insert(meta(9, b"c", Some(b"k"), 1));
        assert_eq!(cached(&cache), vec![(9, 1), (3, 1)]);
    }

    // 首尾相接不算重叠：前一项的上界等于新下界、后一项的下界等于新上界，都留着。
    #[test]
    fn insert_keeps_adjacent() {
        let mut cache = RegionCache::new();
        cache.insert(meta(1, b"", Some(b"g"), 1));
        cache.insert(meta(3, b"p", None, 1));
        cache.insert(meta(2, b"g", Some(b"p"), 1));
        assert_eq!(cached(&cache), vec![(1, 1), (2, 1), (3, 1)]);
    }

    // 没有上界的新记录顶掉它下界之后的全部旧项，以及伸进来的前一项。
    #[test]
    fn insert_unbounded_removes_everything_after() {
        let mut cache = RegionCache::new();
        cache.insert(meta(1, b"", Some(b"g"), 1));
        cache.insert(meta(2, b"g", Some(b"p"), 1));
        cache.insert(meta(3, b"p", None, 1));

        cache.insert(meta(8, b"h", None, 1));
        assert_eq!(cached(&cache), vec![(1, 1), (8, 1)]);
    }

    // 下界相同的新记录替换旧的（分裂后父 region 缩小）；没有上界的项与后来的记录重叠时被顶掉。
    #[test]
    fn insert_replaces_same_start_and_unbounded_predecessor() {
        let mut cache = RegionCache::new();
        cache.insert(meta(2, b"g", None, 1));
        cache.insert(meta(2, b"g", Some(b"p"), 2));
        assert_eq!(cached(&cache), vec![(2, 2)]);

        cache.insert(meta(1, b"", None, 1));
        assert_eq!(cached(&cache), vec![(1, 1)]);

        // 前一项没有上界、下界在新记录之前：它伸进了新范围，也要删。
        cache.insert(meta(2, b"g", Some(b"p"), 3));
        assert_eq!(cached(&cache), vec![(2, 3)]);
    }

    // invalidate 只删同一个下界上的同一个 region，换成了别的 region 就不动。
    #[test]
    fn invalidate_only_matching_region() {
        let mut cache = RegionCache::new();
        cache.insert(meta(2, b"g", Some(b"p"), 1));
        cache.invalidate(&meta(7, b"g", Some(b"p"), 1));
        assert_eq!(cached(&cache), vec![(2, 1)]);
        cache.invalidate(&meta(2, b"g", Some(b"p"), 1));
        assert!(cached(&cache).is_empty());
    }

    // ---- Router：单 key ----

    // 读写删跨三个 region 都正常，数据落在对的 region；缓存按需加载，用到哪个才有哪个。
    #[test]
    fn routes_single_keys() {
        let dir = tempfile::tempdir().unwrap();
        let (store, router) = open(dir.path());

        router.put(b"hello", b"world").unwrap();
        assert_eq!(cached(&router.cache.read().unwrap()), vec![(2, 1)]);

        router.put(b"apple", b"red").unwrap();
        router.put(b"zebra", b"stripes").unwrap();
        assert_eq!(read(&store, 1, b"apple").as_deref(), Some(&b"red"[..]));
        assert_eq!(read(&store, 2, b"hello").as_deref(), Some(&b"world"[..]));
        assert_eq!(read(&store, 3, b"zebra").as_deref(), Some(&b"stripes"[..]));

        assert_eq!(
            router.get(b"zebra").unwrap().as_deref(),
            Some(&b"stripes"[..])
        );
        router.delete(b"hello").unwrap();
        assert_eq!(router.get(b"hello").unwrap(), None);
        assert_eq!(
            cached(&router.cache.read().unwrap()),
            vec![(1, 1), (2, 1), (3, 1)]
        );
    }

    // 缓存里的版本号旧了：收到 EpochNotMatch 后换成当前记录，重发成功。
    #[test]
    fn stale_version_is_refreshed() {
        let dir = tempfile::tempdir().unwrap();
        let (store, router) = open(dir.path());
        seed(&router, meta(2, b"g", Some(b"p"), 0));

        router.put(b"hello", b"world").unwrap();
        assert_eq!(read(&store, 2, b"hello").as_deref(), Some(&b"world"[..]));
        assert_eq!(cached(&router.cache.read().unwrap()), vec![(2, 1)]);
    }

    // 缓存还是"分裂前"的样子（region 2 一直到 +∞、版本旧）：写 zebra 先撞上 EpochNotMatch，
    // 缓存里的 region 2 缩回 ["g", "p")，再去要 zebra 所在的 region 3，写进去。
    #[test]
    fn pre_split_view_is_corrected() {
        let dir = tempfile::tempdir().unwrap();
        let (store, router) = open(dir.path());
        seed(&router, meta(2, b"g", None, 0));

        router.put(b"zebra", b"stripes").unwrap();
        assert_eq!(read(&store, 3, b"zebra").as_deref(), Some(&b"stripes"[..]));
        assert_eq!(read(&store, 2, b"zebra"), None);
        assert_eq!(cached(&router.cache.read().unwrap()), vec![(2, 1), (3, 1)]);
    }

    // 缓存里有一个已经不存在的 region：收到 RegionNotFound 后删掉它，重新要到真正的 region。
    #[test]
    fn unknown_region_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let (store, router) = open(dir.path());
        seed(&router, meta(99, b"g", Some(b"p"), 1));

        router.put(b"hello", b"world").unwrap();
        assert_eq!(read(&store, 2, b"hello").as_deref(), Some(&b"world"[..]));
        assert_eq!(cached(&router.cache.read().unwrap()), vec![(2, 1)]);
    }

    // 版本号对、范围却算错：KeyNotInRegion 直接返回，不重试，缓存也不动。
    #[test]
    fn key_not_in_region_is_not_retried() {
        let dir = tempfile::tempdir().unwrap();
        let (store, router) = open(dir.path());
        seed(&router, meta(2, b"a", Some(b"z"), 1));

        let result = router.put(b"apple", b"red");
        assert!(
            matches!(result, Err(Error::KeyNotInRegion { .. })),
            "{result:?}"
        );
        assert_eq!(cached(&router.cache.read().unwrap()), vec![(2, 1)]);
        assert_eq!(read(&store, 1, b"apple"), None);
    }

    // ---- Router：写批次 ----

    /// 测试里的一批记录。
    type Batch = Vec<WriteBatchRecord<&'static [u8]>>;

    // 跨三个 region 的批次拆开写：每个 key 落在自己的 region，同一个 key 后面的覆盖前面的。
    #[test]
    fn write_batch_splits_by_region() {
        let dir = tempfile::tempdir().unwrap();
        let (store, router) = open(dir.path());
        router.put(b"old", b"to be deleted").unwrap();

        let batch: Batch = vec![
            WriteBatchRecord::Put(b"hello", b"v1"),
            WriteBatchRecord::Put(b"apple", b"red"),
            WriteBatchRecord::Delete(b"hello"),
            WriteBatchRecord::Put(b"zebra", b"stripes"),
            WriteBatchRecord::Delete(b"old"),
            WriteBatchRecord::Put(b"hello", b"v2"),
        ];
        router.write_batch(&batch, WriteOptions::default()).unwrap();

        assert_eq!(read(&store, 1, b"apple").as_deref(), Some(&b"red"[..]));
        assert_eq!(read(&store, 2, b"hello").as_deref(), Some(&b"v2"[..]));
        assert_eq!(read(&store, 2, b"old"), None);
        assert_eq!(read(&store, 3, b"zebra").as_deref(), Some(&b"stripes"[..]));
    }

    // 缓存是"分裂前"的样子：整批先被当成一组发给 region 2，收到 EpochNotMatch 后重新分组，
    // zebra 改发给 region 3。
    #[test]
    fn write_batch_regroups_after_stale_cache() {
        let dir = tempfile::tempdir().unwrap();
        let (store, router) = open(dir.path());
        seed(&router, meta(2, b"g", None, 0));

        let batch: Batch = vec![
            WriteBatchRecord::Put(b"hello", b"world"),
            WriteBatchRecord::Put(b"zebra", b"stripes"),
            WriteBatchRecord::Put(b"night", b"dark"),
        ];
        router.write_batch(&batch, WriteOptions::default()).unwrap();

        assert_eq!(read(&store, 2, b"hello").as_deref(), Some(&b"world"[..]));
        assert_eq!(read(&store, 2, b"night").as_deref(), Some(&b"dark"[..]));
        assert_eq!(read(&store, 3, b"zebra").as_deref(), Some(&b"stripes"[..]));
        assert_eq!(read(&store, 2, b"zebra"), None);
    }

    // 某一组收到 KeyNotInRegion：直接返回这个错误，不重试，这一组什么都没写。
    #[test]
    fn write_batch_stops_on_key_not_in_region() {
        let dir = tempfile::tempdir().unwrap();
        let (store, router) = open(dir.path());
        seed(&router, meta(2, b"a", Some(b"z"), 1));

        let batch: Batch = vec![
            WriteBatchRecord::Put(b"apple", b"red"),
            WriteBatchRecord::Put(b"hello", b"world"),
        ];
        let result = router.write_batch(&batch, WriteOptions::default());
        assert!(
            matches!(result, Err(Error::KeyNotInRegion { .. })),
            "{result:?}"
        );
        assert_eq!(read(&store, 2, b"hello"), None);
        assert_eq!(read(&store, 1, b"apple"), None);
    }

    // 空批次直接成功，不去要任何 region。
    #[test]
    fn empty_batch_touches_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (_store, router) = open(dir.path());
        let empty: Batch = Vec::new();
        router.write_batch(&empty, WriteOptions::default()).unwrap();
        assert!(cached(&router.cache.read().unwrap()).is_empty());
    }

    // 同步选项传到了每一组：同步的批次让涉及的每个 region 的 WAL 都同步一次。
    #[test]
    fn write_batch_passes_sync_option() {
        let dir = tempfile::tempdir().unwrap();
        let (store, router) = open(dir.path());
        let left = store.region(RegionId(1)).unwrap();
        let right = store.region(RegionId(3)).unwrap();
        let batch: Batch = vec![
            WriteBatchRecord::Put(b"apple", b"red"),
            WriteBatchRecord::Put(b"zebra", b"stripes"),
        ];

        let left_before = left.db().stats().wal_syncs;
        let right_before = right.db().stats().wal_syncs;
        router.write_batch(&batch, WriteOptions::default()).unwrap();
        assert_eq!(left.db().stats().wal_syncs, left_before);
        assert_eq!(right.db().stats().wal_syncs, right_before);

        router
            .write_batch(&batch, WriteOptions { sync: true })
            .unwrap();
        assert!(left.db().stats().wal_syncs > left_before);
        assert!(right.db().stats().wal_syncs > right_before);
    }

    // ---- RegionContext::from ----

    // 从记录组出的 ctx 带着它的 ID 与版本号。
    #[test]
    fn context_from_meta() {
        let ctx = RegionContext::from(&meta(7, b"g", Some(b"p"), 3));
        assert_eq!(
            ctx,
            RegionContext {
                region_id: RegionId(7),
                version: 3
            }
        );
    }

    // ---- 扫描器 ----

    /// 扫描结果里的 key，换成字符串便于比较；遇到错误就 panic。
    fn scan_keys(scanner: Scanner<'_>) -> Vec<String> {
        scanner
            .map(|item| {
                let (key, _) = item.unwrap();
                String::from_utf8_lossy(&key).into_owned()
            })
            .collect()
    }

    /// 往三个 region 里写一些 key：region 1 有 a、b、c，region 2 有 h、i、j、k，region 3 有 p、q、z。
    fn fill(router: &Router) {
        for key in ["a", "b", "c", "h", "i", "j", "k", "p", "q", "z"] {
            router.put(key.as_bytes(), key.as_bytes()).unwrap();
        }
    }

    // 扫整个 key 空间：跨三个 region、按 key 排好；批大小 1、2、3、默认值结果都一样。
    #[test]
    fn scan_whole_space_across_regions() {
        let dir = tempfile::tempdir().unwrap();
        let (_store, router) = open(dir.path());
        fill(&router);
        let all = vec!["a", "b", "c", "h", "i", "j", "k", "p", "q", "z"];

        for batch_size in [1, 2, 3, 4, 100] {
            let scanner =
                router.scan_with_batch_size(Bound::Unbounded, Bound::Unbounded, batch_size);
            assert_eq!(scan_keys(scanner), all, "batch_size = {batch_size}");
        }
        let scanner = router.scan(Bound::Unbounded, Bound::Unbounded);
        assert_eq!(scan_keys(scanner), all);
    }

    /// 一个扫描用例：`(下界, 上界, 应扫到的 key)`。
    type BoundsCase<'a> = (Bound<&'a [u8]>, Bound<&'a [u8]>, Vec<&'a str>);

    // 范围的两端按 Included、Excluded 处理，跨 region 的边界也对。
    #[test]
    fn scan_respects_bounds() {
        let dir = tempfile::tempdir().unwrap();
        let (_store, router) = open(dir.path());
        fill(&router);
        let cases: [BoundsCase; 5] = [
            (
                Bound::Included(b"b"),
                Bound::Excluded(b"i"),
                vec!["b", "c", "h"],
            ),
            (
                Bound::Excluded(b"b"),
                Bound::Included(b"i"),
                vec!["c", "h", "i"],
            ),
            (
                Bound::Included(b"g"),
                Bound::Excluded(b"p"),
                vec!["h", "i", "j", "k"],
            ),
            (Bound::Excluded(b"k"), Bound::Included(b"p"), vec!["p"]),
            (Bound::Included(b"d"), Bound::Excluded(b"h"), vec![]),
        ];
        for (lower, upper, expected) in cases {
            let scanner = router.scan_with_batch_size(lower, upper, 2);
            assert_eq!(scan_keys(scanner), expected, "{lower:?} {upper:?}");
        }
    }

    // 中间有空的 region、最后一个 region 也是空的：照样往后走，不提前结束也不卡住。
    #[test]
    fn scan_passes_empty_regions() {
        let dir = tempfile::tempdir().unwrap();
        let (_store, router) = open(dir.path());
        router.put(b"a", b"a").unwrap();
        router.put(b"q", b"q").unwrap();
        let scanner = router.scan_with_batch_size(Bound::Unbounded, Bound::Unbounded, 1);
        assert_eq!(scan_keys(scanner), vec!["a", "q"]);

        let dir = tempfile::tempdir().unwrap();
        let (_store, router) = open(dir.path());
        router.put(b"a", b"a").unwrap();
        let scanner = router.scan_with_batch_size(Bound::Unbounded, Bound::Unbounded, 1);
        assert_eq!(scan_keys(scanner), vec!["a"]);
    }

    // 一批正好满、最后一个 key 的 successor 正好是 region 的上界：下一批找到的是下一个 region，
    // 不会把落在上界上的起点发给原来的 region。
    #[test]
    fn scan_full_batch_ending_at_region_boundary() {
        let dir = tempfile::tempdir().unwrap();
        let (_store, router) = open_with_splits(dir.path(), &[b"k\x00"]);
        for key in [&b"j"[..], b"k", b"k\x00", b"m"] {
            router.put(key, key).unwrap();
        }
        let scanner = router.scan_with_batch_size(Bound::Unbounded, Bound::Unbounded, 2);
        let keys: Vec<Vec<u8>> = scanner.map(|item| item.unwrap().0.to_vec()).collect();
        assert_eq!(
            keys,
            vec![
                b"j".to_vec(),
                b"k".to_vec(),
                b"k\x00".to_vec(),
                b"m".to_vec()
            ]
        );
    }

    // 空范围：什么都不交出，也不去要任何 region。
    #[test]
    fn scan_empty_range_touches_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (_store, router) = open(dir.path());
        let scanner = router.scan(Bound::Included(b"m"), Bound::Excluded(b"c"));
        assert!(scan_keys(scanner).is_empty());
        let scanner = router.scan(Bound::Excluded(b"m"), Bound::Included(b"m"));
        assert!(scan_keys(scanner).is_empty());
        assert!(cached(&router.cache.read().unwrap()).is_empty());
    }

    // 惰性：只取前几条时不会多要后面的 region；创建扫描器本身不发请求。
    #[test]
    fn scan_is_lazy() {
        let dir = tempfile::tempdir().unwrap();
        let (_store, router) = open(dir.path());
        fill(&router);
        router.cache.write().unwrap().by_start.clear();

        let scanner = router.scan_with_batch_size(Bound::Unbounded, Bound::Unbounded, 2);
        assert!(cached(&router.cache.read().unwrap()).is_empty());
        let first: Vec<String> = scanner
            .take(3)
            .map(|item| String::from_utf8_lossy(&item.unwrap().0).into_owned())
            .collect();
        assert_eq!(first, vec!["a", "b", "c"]);
        assert_eq!(cached(&router.cache.read().unwrap()), vec![(1, 1)]);
    }

    // 范围在某个 region 中间结束：扫到 end 就停，不再去要后面的 region。
    #[test]
    fn scan_stops_at_end() {
        let dir = tempfile::tempdir().unwrap();
        let (_store, router) = open(dir.path());
        fill(&router);
        router.cache.write().unwrap().by_start.clear();

        let scanner = router.scan_with_batch_size(Bound::Unbounded, Bound::Excluded(b"j"), 10);
        assert_eq!(scan_keys(scanner), vec!["a", "b", "c", "h", "i"]);
        assert_eq!(cached(&router.cache.read().unwrap()), vec![(1, 1), (2, 1)]);
    }

    // 缓存还是"分裂前"的样子（region 2 一直到 +∞）：扫描不能因为 region 2 不满一批就以为
    // 扫完了，要靠版本号发现缓存旧了，修正后接着扫到 region 3。
    #[test]
    fn scan_with_pre_split_cache_misses_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (_store, router) = open(dir.path());
        fill(&router);
        router.cache.write().unwrap().by_start.clear();
        seed(&router, meta(2, b"g", None, 0));

        let scanner = router.scan_with_batch_size(Bound::Included(b"h"), Bound::Unbounded, 10);
        assert_eq!(scan_keys(scanner), vec!["h", "i", "j", "k", "p", "q", "z"]);
    }

    // 出错：交出一项 Err，之后一直是 None；收集成 Result<Vec<_>> 时整体是这个错误。
    #[test]
    fn scan_error_ends_iteration() {
        let dir = tempfile::tempdir().unwrap();
        let (_store, router) = open(dir.path());
        fill(&router);
        router.cache.write().unwrap().by_start.clear();
        seed(&router, meta(2, b"a", Some(b"z"), 1));

        let mut scanner = router.scan_with_batch_size(Bound::Included(b"b"), Bound::Unbounded, 2);
        let first = scanner.next();
        assert!(
            matches!(first, Some(Err(Error::KeyNotInRegion { .. }))),
            "{first:?}"
        );
        assert!(scanner.next().is_none());
        assert!(scanner.next().is_none());

        let scanner = router.scan_with_batch_size(Bound::Included(b"b"), Bound::Unbounded, 2);
        let collected: Result<Vec<(Bytes, Bytes)>> = scanner.collect();
        assert!(
            matches!(collected, Err(Error::KeyNotInRegion { .. })),
            "{collected:?}"
        );
    }

    // 批大小为 0 是调用方的编程错误：创建扫描器时 panic。
    #[test]
    #[should_panic]
    fn scan_zero_batch_size_panics() {
        let dir = tempfile::tempdir().unwrap();
        let (_store, router) = open(dir.path());
        let _scanner = router.scan_with_batch_size(Bound::Unbounded, Bound::Unbounded, 0);
    }
}
