//! 内存里的 region 表：按 ID、按 key、按范围找到打开着的 region。
//!
//! 里面是两张映射，像数据库表的主键加一个二级索引：
//!
//! ```text
//! by_start:  ""  → 1     "g" → 2     "p" → 3          下界 → ID，按 key、按范围找时用
//! by_id:     1 → Arc(Region ["", "g"))                  ID → region，按 ID 找时用
//!            2 → Arc(Region ["g", "p"))
//!            3 → Arc(Region ["p", +∞))
//! ```
//!
//! 表建好以后不再修改：要改（R03 的分裂）就建一张新的，整张换上去，见 `Store` 的 `table` 字段。
//! 两张映射只在 [`RegionTable::new`] 里一起建出来，所以不会出现一张改了、另一张没改的情况。
//!
//! 表里放 `Arc<Region>`：查找交出去的是一份 `Arc`，表换掉以后调用方手里的 region 照样能用。

use std::collections::{BTreeMap, HashMap};
use std::ops::Bound;
use std::sync::Arc;

use crate::region::RegionId;
use crate::store::Region;

/// 某一时刻全部状态正常的 region。建好后只读。
pub struct RegionTable {
    /// 下界 → ID。region 互不重叠，所以下界也互不相同。
    by_start: BTreeMap<Vec<u8>, RegionId>,
    /// ID → region。
    by_id: HashMap<RegionId, Arc<Region>>,
}

impl RegionTable {
    /// 用一批状态正常的 region 建表。调用方保证它们恰好覆盖整个 key 空间
    /// （打开时已经由 `check_coverage` 检查过）。
    ///
    /// # Panics
    ///
    /// 有两个 region 的 ID 相同，或者下界相同时。
    pub fn new(regions: Vec<Region>) -> Self {
        let mut by_start = BTreeMap::new();
        let mut by_id = HashMap::new();
        for region in regions {
            // meta() 每次复制一份记录，取一次就够了。
            let meta = region.meta();
            let id = meta.id;
            let start_key = meta.start_key.clone();
            // insert 返回这个键原来的值：不是 None 说明之前已经有一个同样的键。
            if let Some(old_id) = by_start.insert(start_key, id) {
                panic!(
                    "region {} 与 region {} 的下界相同：{:?}",
                    old_id.0, id.0, meta.start_key
                );
            }
            if by_id.insert(id, Arc::new(region)).is_some() {
                panic!("有两个 region 的 ID 都是 {}", id.0);
            }
        }
        RegionTable { by_start, by_id }
    }

    /// 按 ID 找 region。ID 不在表里时返回 `None`，例如请求带着的是一个已经分裂掉的 region。
    pub fn get(&self, id: RegionId) -> Option<Arc<Region>> {
        self.by_id.get(&id).cloned()
    }

    /// 全部 region 的 ID，从小到大。
    pub fn region_ids(&self) -> Vec<RegionId> {
        let mut ids: Vec<RegionId> = self.by_id.keys().copied().collect();
        ids.sort();
        ids
    }

    /// 全部 region，顺序不定。
    pub fn regions(&self) -> impl Iterator<Item = &Arc<Region>> {
        self.by_id.values()
    }

    /// 找 `key` 所在的 region：下界不大于 `key` 的 region 里下界最大的那个。
    ///
    /// # Panics
    ///
    /// 找不到时：表没有覆盖整个 key 空间，或者两张映射对不上。这说明程序有错，继续运行
    /// 只会把数据写到错误的地方。
    pub fn locate(&self, key: &[u8]) -> Arc<Region> {
        // 下界不大于 key 的全部项，按下界从小到大；最后一项就是下界最大的那个。
        let (_, id) = self
            .by_start
            .range::<[u8], _>((Bound::Unbounded, Bound::Included(key)))
            .next_back()
            .unwrap_or_else(|| panic!("key {key:?} 不在任何 region 里：表没有覆盖整个 key 空间"));
        let region = self
            .by_id
            .get(id)
            .unwrap_or_else(|| panic!("by_start 里有 region {}，by_id 里却没有", id.0));
        Arc::clone(region)
    }

    /// 与范围 `[start, end)` 有交集的 region，按下界从小到大。`end` 为 `None` 表示没有上界。
    ///
    /// 从 `start` 所在的 region 开始，往后直到某个 region 的下界不小于 `end`。
    /// 范围为空（`end` 不大于 `start`）时返回空的 `Vec`。
    ///
    /// # Panics
    ///
    /// 同 [`RegionTable::locate`]。
    pub fn overlapping(&self, start: &[u8], end: Option<&[u8]>) -> Vec<Arc<Region>> {
        if let Some(end) = end
            && end <= start
        {
            return Vec::new();
        }

        // start 不一定是某个 region 的下界，要从它所在的 region 的下界开始往后走。
        // meta() 返回的是一份副本，先存进变量，下面借它的下界时它还活着。
        let first_meta = self.locate(start).meta();
        let first_start = first_meta.start_key.as_slice();
        let following = self
            .by_start
            .range::<[u8], _>((Bound::Included(first_start), Bound::Unbounded));

        let mut regions = Vec::new();
        for (region_start, id) in following {
            // 下界不小于 end 的 region 整段都在范围之后，再往后的更是。
            if let Some(end) = end
                && region_start.as_slice() >= end
            {
                break;
            }
            let region = self
                .by_id
                .get(id)
                .unwrap_or_else(|| panic!("by_start 里有 region {}，by_id 里却没有", id.0));
            regions.push(Arc::clone(region));
        }
        regions
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use lsm::compaction::CompactionOptions;
    use lsm::db::Db;
    use lsm::lsm_storage::LsmStorageOptions;
    use lsm::resources::{SharedOptions, SharedResources};

    use super::*;
    use crate::region::{RegionMeta, RegionState};

    /// 测试里描述一个 region：`(ID, 下界, 上界)`，上界为 `None` 表示没有上界。
    type RegionSpec<'a> = (u64, &'a [u8], Option<&'a [u8]>);

    /// `overlapping` 的一个用例：`(start, end, 应返回的 region ID)`。
    type OverlapCase<'a> = (&'a [u8], Option<&'a [u8]>, &'a [u64]);

    /// 测试用的引擎选项：表很小，不自动合并。
    fn db_options() -> LsmStorageOptions {
        LsmStorageOptions {
            memtable_size_limit: 4096,
            block_size: 256,
            target_sst_size: 4096,
            max_levels: 1,
            compaction: CompactionOptions::NoCompaction,
            enable_wal: false,
        }
    }

    /// 按 `(ID, 下界, 上界)` 建出 region，每个在 `dir` 下有自己的空 `Db`。
    fn regions(dir: &Path, ranges: &[RegionSpec]) -> Vec<Region> {
        let resources = Arc::new(SharedResources::new(SharedOptions::default()));
        let mut result = Vec::new();
        for &(id, start, end) in ranges {
            let meta = RegionMeta {
                id: RegionId(id),
                start_key: start.to_vec(),
                end_key: end.map(|end| end.to_vec()),
                version: 1,
                state: RegionState::Normal,
            };
            let db = Db::open(
                &dir.join(id.to_string()),
                db_options(),
                Arc::clone(&resources),
            )
            .unwrap();
            result.push(Region::new(meta, db));
        }
        result
    }

    /// 三个 region：1 是 `["", "g")`，2 是 `["g", "p")`，3 是 `["p", +∞)`。传入时故意打乱顺序。
    fn three_regions(dir: &Path) -> RegionTable {
        let ranges: &[RegionSpec] = &[(3, b"p", None), (1, b"", Some(b"g")), (2, b"g", Some(b"p"))];
        RegionTable::new(regions(dir, ranges))
    }

    /// 一组 region 的 ID，便于比较。
    fn ids(regions: &[Arc<Region>]) -> Vec<u64> {
        regions.iter().map(|region| region.meta().id.0).collect()
    }

    // 按 key 找到所在的 region：下界包含、上界不包含，两端的极端 key 也找得到。
    #[test]
    fn locate_finds_containing_region() {
        let dir = tempfile::tempdir().unwrap();
        let table = three_regions(dir.path());
        let cases: &[(&[u8], u64)] = &[
            (b"", 1),
            (&[0x00], 1),
            (b"apple", 1),
            (b"g", 2),
            (b"hello", 2),
            (b"ozzz", 2),
            (b"p", 3),
            (&[0xff; 16], 3),
        ];
        for &(key, expected) in cases {
            let region = table.locate(key);
            assert_eq!(region.meta().id.0, expected, "{key:?}");
            assert!(region.meta().contains(key));
        }
    }

    // 只有一个 region 时，任何 key 都落在它里面。
    #[test]
    fn locate_with_one_region() {
        let dir = tempfile::tempdir().unwrap();
        let ranges: &[RegionSpec] = &[(7, b"", None)];
        let table = RegionTable::new(regions(dir.path(), ranges));
        assert_eq!(table.locate(b"").meta().id, RegionId(7));
        assert_eq!(table.locate(b"anything").meta().id, RegionId(7));
    }

    // 按 ID 找：在表里的找得到，不在的返回 None；ID 列表从小到大。
    #[test]
    fn get_and_region_ids() {
        let dir = tempfile::tempdir().unwrap();
        let table = three_regions(dir.path());
        assert_eq!(table.get(RegionId(2)).unwrap().meta().start_key, b"g");
        assert!(table.get(RegionId(99)).is_none());
        assert_eq!(
            table.region_ids(),
            vec![RegionId(1), RegionId(2), RegionId(3)]
        );
    }

    // 按范围找：从 start 所在的 region 开始，按下界排好，到下界不小于 end 的 region 为止。
    #[test]
    fn overlapping_returns_regions_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let table = three_regions(dir.path());
        let cases: &[OverlapCase] = &[
            (b"", None, &[1, 2, 3]),
            (b"b", Some(b"y"), &[1, 2, 3]),
            (b"g", Some(b"p"), &[2]),
            (b"h", Some(b"i"), &[2]),
            (b"a", Some(b"g"), &[1]),
            (b"a", Some(b"h"), &[1, 2]),
            (b"g", Some(b"p\x00"), &[2, 3]),
            (b"q", None, &[3]),
            (b"zzz", Some(&[0xff, 0xff]), &[3]),
        ];
        for &(start, end, expected) in cases {
            let found = table.overlapping(start, end);
            assert_eq!(ids(&found), expected, "[{start:?}, {end:?})");
        }
    }

    // 范围为空时（end 不大于 start）返回空的 Vec。
    #[test]
    fn overlapping_empty_range() {
        let dir = tempfile::tempdir().unwrap();
        let table = three_regions(dir.path());
        assert!(table.overlapping(b"m", Some(b"m")).is_empty());
        assert!(table.overlapping(b"m", Some(b"c")).is_empty());
    }

    // 表没有从空 key 开始覆盖时，找比第一个下界还小的 key 会 panic。
    #[test]
    #[should_panic]
    fn locate_panics_on_uncovered_key() {
        let dir = tempfile::tempdir().unwrap();
        let ranges: &[RegionSpec] = &[(1, b"g", None)];
        let table = RegionTable::new(regions(dir.path(), ranges));
        table.locate(b"a");
    }

    // 两个 region 的 ID 相同时，建表 panic。
    #[test]
    #[should_panic]
    fn new_panics_on_duplicate_id() {
        let dir = tempfile::tempdir().unwrap();
        let first: &[RegionSpec] = &[(1, b"", Some(b"g"))];
        let second: &[RegionSpec] = &[(1, b"g", None)];
        let mut all = regions(&dir.path().join("a"), first);
        all.extend(regions(&dir.path().join("b"), second));
        RegionTable::new(all);
    }

    // 两个 region 的下界相同时，建表 panic。
    #[test]
    #[should_panic]
    fn new_panics_on_duplicate_start() {
        let dir = tempfile::tempdir().unwrap();
        let ranges: &[RegionSpec] = &[(1, b"", Some(b"g")), (2, b"", None)];
        RegionTable::new(regions(dir.path(), ranges));
    }
}
