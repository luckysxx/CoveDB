//! 元数据库：记下有哪些 region、各管哪段范围，以及下一个可用的 region ID。
//!
//! 它本身是一个 `Db`，放在 `{根目录}/meta/`，和 region 的数据分开：region 会被创建、删除、
//! 分裂，"有哪些 region"必须记在所有 region 之外。里面只有两种 key：
//!
//! ```text
//! "next_region_id"               → 8 字节大端序的 ID：下一个新 region 用的编号
//! "region/" + 8 字节大端序的 ID   → RegionMeta::encode 的结果，每个 region 一条
//! ```
//!
//! 每次修改是一个 [`MetaEdit`]，整个写进同一个写批次并同步到磁盘：崩溃之后要么整个生效、
//! 要么整个没有，分裂时"父 region 缩小、子 region 出现、下一个 ID 加一"不会只做一半。
//! 帧与校验和由 `Db` 的 WAL 与 SST 负责，这里不再加一层。

use std::ops::Bound;
use std::path::Path;
use std::sync::Arc;

use lsm::compaction::CompactionOptions;
use lsm::compaction::simple_leveled::SimpleLeveledOptions;
use lsm::db::Db;
use lsm::error::{Error, Result};
use lsm::iterators::StorageIterator;
use lsm::lsm_storage::{LsmStorageOptions, WriteBatchRecord, WriteOptions};
use lsm::resources::{SharedOptions, SharedResources};

use crate::region::{RegionId, RegionMeta, region_state_key};

/// 记下一个 region ID 的 key。它不以 [`crate::region::REGION_STATE_PREFIX`] 开头，扫描 region 记录时不会扫到它。
pub const NEXT_REGION_ID_KEY: &[u8] = b"next_region_id";

/// 新建的元数据库里，第一个 region 用的编号。
pub const FIRST_REGION_ID: RegionId = RegionId(1);

/// 对元数据的一次修改。[`MetaStore::apply`] 把它整个写进同一个写批次。
///
/// 同一个 region ID 不要同时出现在 `put_regions` 与 `delete_regions` 里。
#[derive(Debug, Default, Clone)]
pub struct MetaEdit {
    /// 新增或覆盖的记录：已有同一个 ID 的记录时整条替换。
    pub put_regions: Vec<RegionMeta>,
    /// 要删掉记录的 region。
    pub delete_regions: Vec<RegionId>,
    /// 改成这个值；`None` 表示不改。
    pub next_region_id: Option<RegionId>,
}

/// 元数据库里的全部内容，打开时读出来一次。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetaSnapshot {
    /// 全部 region 记录（包括墓碑），按 ID 从小到大。
    pub regions: Vec<RegionMeta>,
    /// 下一个新 region 用的编号。从来没写过时是 [`FIRST_REGION_ID`]。
    pub next_region_id: RegionId,
}

/// 元数据库的句柄。
pub struct MetaStore {
    db: Db,
}

impl MetaStore {
    /// 在 `path` 打开元数据库；目录不存在就新建一个空的。
    ///
    /// 元数据库有自己的一份共享资源，不与 region 共用：它的读写不占 region 的块缓存，
    /// 以后也不算进 memtable 的总额度、不和 region 的 flush 排在一起。
    pub fn open(path: &Path) -> Result<Self> {
        let db = Db::open(path, meta_options(), meta_resources())?;
        Ok(Self { db })
    }

    /// 读出全部内容。
    ///
    /// # Errors
    ///
    /// 某条记录解不出来、记录里的 ID 与它的 key 对不上、下一个 ID 的长度不是 8 字节时，
    /// 返回 [`Error::Corruption`]。
    pub fn load(&self) -> Result<MetaSnapshot> {
        let regions = self.load_regions()?;
        let next_region_id = self.load_next_region_id()?;
        Ok(MetaSnapshot {
            regions,
            next_region_id,
        })
    }

    /// 把一次修改整个写进同一个写批次，同步到磁盘之后才返回。
    pub fn apply(&self, edit: &MetaEdit) -> Result<()> {
        let mut batch = Vec::new();
        for record in &edit.put_regions {
            batch.push(WriteBatchRecord::Put(
                region_state_key(record.id),
                record.encode(),
            ))
        }
        for delete in &edit.delete_regions {
            batch.push(WriteBatchRecord::Delete(region_state_key(*delete)))
        }
        if let Some(next_region_id) = edit.next_region_id {
            batch.push(WriteBatchRecord::Put(
                NEXT_REGION_ID_KEY.to_vec(),
                next_region_id.0.to_be_bytes().to_vec(),
            ));
        }
        self.db
            .write_batch_opt(&batch, WriteOptions { sync: true })?;
        Ok(())
    }

    /// 关闭元数据库，见 `Db::close`。
    pub fn close(&self) -> Result<()> {
        self.db.close()
    }

    /// 扫描所有以 [`crate::region::REGION_STATE_PREFIX`] 开头的 key，逐条解码。
    ///
    /// 每条记录的 ID 要与它的 key 里的 ID 相同，否则说明写错了地方，返回 [`Error::Corruption`]。
    fn load_regions(&self) -> Result<Vec<RegionMeta>> {
        let mut regions = Vec::new();
        let lower = region_state_key(RegionId(0));
        let upper = region_state_key(RegionId(u64::MAX));
        let mut iter = self
            .db
            .scan(Bound::Included(&lower), Bound::Included(&upper))?;
        while iter.is_valid() {
            let meta = RegionMeta::decode(iter.value())?;
            if iter.key() != region_state_key(meta.id) {
                return Err(Error::Corruption(format!(
                    "key {:?} 下的 region 记录，ID 却是 {}",
                    iter.key(),
                    meta.id.0
                )));
            }
            regions.push(meta);
            iter.next()?;
        }
        Ok(regions)
    }

    /// 读出下一个 region ID；没有这个 key 时是 [`FIRST_REGION_ID`]。
    fn load_next_region_id(&self) -> Result<RegionId> {
        match self.db.get(NEXT_REGION_ID_KEY)? {
            Some(value) => {
                let array: [u8; 8] = value.as_ref().try_into().map_err(|error| {
                    Error::Corruption(format!("next_region_id长度不对 {error}"))
                })?;
                Ok(RegionId(u64::from_be_bytes(array)))
            }
            None => Ok(FIRST_REGION_ID),
        }
    }
}

/// 元数据库自己的共享资源：数据只有每个 region 一百字节左右，不要块缓存。
fn meta_resources() -> Arc<SharedResources> {
    Arc::new(SharedResources::new(SharedOptions {
        block_cache_size: 0,
        ..SharedOptions::default()
    }))
}

/// 元数据库用的引擎选项。
///
/// 数据只有每个 region 一百字节左右，所以 memtable 与文件都很小。
/// 要开 compaction：每次关闭都会把 memtable 写成一个 L0 文件，不合并的话 L0 会随着重启
/// 越积越多。只有一层，合并进去时墓碑与被删的记录一起丢掉。
fn meta_options() -> LsmStorageOptions {
    LsmStorageOptions {
        memtable_size_limit: 64 * 1024,
        block_size: 4096,
        target_sst_size: 64 * 1024,
        max_levels: 1,
        compaction: CompactionOptions::SimpleLeveled(SimpleLeveledOptions {
            level0_file_num_compaction_trigger: 4,
            size_ratio_percent: 200,
        }),
        enable_wal: true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::region::RegionState;

    /// 测试用的记录：范围 `[start, end)`，状态正常。
    fn region(id: u64, start: &[u8], end: Option<&[u8]>, version: u64) -> RegionMeta {
        RegionMeta {
            id: RegionId(id),
            start_key: start.to_vec(),
            end_key: end.map(|end| end.to_vec()),
            version,
            state: RegionState::Normal,
        }
    }

    // 新建的元数据库里没有 region，下一个 ID 是第一个编号。
    #[test]
    fn new_store_is_empty() {
        let dir = tempfile::tempdir().unwrap();
        let store = MetaStore::open(dir.path()).unwrap();
        let snapshot = store.load().unwrap();
        assert!(snapshot.regions.is_empty());
        assert_eq!(snapshot.next_region_id, FIRST_REGION_ID);
    }

    // 写进去的记录按 ID 从小到大读回来，下一个 ID 也读得到，且不会被当成 region 记录。
    #[test]
    fn apply_then_load() {
        let dir = tempfile::tempdir().unwrap();
        let store = MetaStore::open(dir.path()).unwrap();
        let first = region(1, b"", Some(b"g"), 1);
        let second = region(2, b"g", Some(b"p"), 1);
        let third = region(300, b"p", None, 1);
        let edit = MetaEdit {
            put_regions: vec![third.clone(), first.clone(), second.clone()],
            delete_regions: vec![],
            next_region_id: Some(RegionId(301)),
        };
        store.apply(&edit).unwrap();

        let snapshot = store.load().unwrap();
        assert_eq!(snapshot.regions, vec![first, second, third]);
        assert_eq!(snapshot.next_region_id, RegionId(301));
    }

    // ID 取最小值 0 与最大值 u64::MAX 的记录也扫得到：扫描的范围两端都要包含。
    #[test]
    fn extreme_ids_are_loaded() {
        let dir = tempfile::tempdir().unwrap();
        let store = MetaStore::open(dir.path()).unwrap();
        let smallest = region(0, b"", Some(b"m"), 1);
        let largest = region(u64::MAX, b"m", None, 1);
        let edit = MetaEdit {
            put_regions: vec![largest.clone(), smallest.clone()],
            ..MetaEdit::default()
        };
        store.apply(&edit).unwrap();

        let snapshot = store.load().unwrap();
        assert_eq!(snapshot.regions, vec![smallest, largest]);
    }

    // 同一个 ID 再写一次，整条替换；不改下一个 ID 时它保持原样。
    #[test]
    fn put_same_id_replaces_record() {
        let dir = tempfile::tempdir().unwrap();
        let store = MetaStore::open(dir.path()).unwrap();
        let edit = MetaEdit {
            put_regions: vec![region(1, b"", None, 1)],
            delete_regions: vec![],
            next_region_id: Some(RegionId(2)),
        };
        store.apply(&edit).unwrap();

        let shrunk = region(1, b"", Some(b"m"), 2);
        let edit = MetaEdit {
            put_regions: vec![shrunk.clone()],
            ..MetaEdit::default()
        };
        store.apply(&edit).unwrap();

        let snapshot = store.load().unwrap();
        assert_eq!(snapshot.regions, vec![shrunk]);
        assert_eq!(snapshot.next_region_id, RegionId(2));
    }

    // 一次修改里同时有新增、删除与下一个 ID，全部生效。
    #[test]
    fn one_edit_puts_and_deletes() {
        let dir = tempfile::tempdir().unwrap();
        let store = MetaStore::open(dir.path()).unwrap();
        let edit = MetaEdit {
            put_regions: vec![region(1, b"", None, 1)],
            delete_regions: vec![],
            next_region_id: Some(RegionId(2)),
        };
        store.apply(&edit).unwrap();

        let left = region(2, b"", Some(b"m"), 2);
        let right = region(3, b"m", None, 2);
        let edit = MetaEdit {
            put_regions: vec![left.clone(), right.clone()],
            delete_regions: vec![RegionId(1)],
            next_region_id: Some(RegionId(4)),
        };
        store.apply(&edit).unwrap();

        let snapshot = store.load().unwrap();
        assert_eq!(snapshot.regions, vec![left, right]);
        assert_eq!(snapshot.next_region_id, RegionId(4));
    }

    // 关闭后重新打开，内容都在。
    #[test]
    fn survives_close_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let mut tombstone = region(1, b"", Some(b"g"), 3);
        tombstone.state = RegionState::Tombstone;
        let normal = region(2, b"g", None, 1);
        {
            let store = MetaStore::open(dir.path()).unwrap();
            let edit = MetaEdit {
                put_regions: vec![tombstone.clone(), normal.clone()],
                delete_regions: vec![],
                next_region_id: Some(RegionId(3)),
            };
            store.apply(&edit).unwrap();
            store.close().unwrap();
        }

        let store = MetaStore::open(dir.path()).unwrap();
        let snapshot = store.load().unwrap();
        assert_eq!(snapshot.regions, vec![tombstone, normal]);
        assert_eq!(snapshot.next_region_id, RegionId(3));
    }

    // 不关闭直接丢掉句柄（memtable 没写成 SST），重新打开时从 WAL 恢复，内容都在。
    #[test]
    fn survives_drop_without_close() {
        let dir = tempfile::tempdir().unwrap();
        let record = region(1, b"", None, 1);
        {
            let store = MetaStore::open(dir.path()).unwrap();
            let edit = MetaEdit {
                put_regions: vec![record.clone()],
                delete_regions: vec![],
                next_region_id: Some(RegionId(2)),
            };
            store.apply(&edit).unwrap();
        }

        let store = MetaStore::open(dir.path()).unwrap();
        let snapshot = store.load().unwrap();
        assert_eq!(snapshot.regions, vec![record]);
        assert_eq!(snapshot.next_region_id, RegionId(2));
    }

    // 记录的内容解不出来时返回 Corruption。
    #[test]
    fn garbage_record_is_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let store = MetaStore::open(dir.path()).unwrap();
        store
            .db
            .put(&region_state_key(RegionId(5)), b"not a record")
            .unwrap();
        let result = store.load();
        assert!(matches!(result, Err(Error::Corruption(_))), "{result:?}");
    }

    // 记录里的 ID 与它的 key 对不上时返回 Corruption。
    #[test]
    fn record_under_wrong_key_is_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let store = MetaStore::open(dir.path()).unwrap();
        let record = region(2, b"", None, 1);
        store
            .db
            .put(&region_state_key(RegionId(1)), &record.encode())
            .unwrap();
        let result = store.load();
        assert!(matches!(result, Err(Error::Corruption(_))), "{result:?}");
    }

    // 下一个 ID 的长度不是 8 字节时返回 Corruption。
    #[test]
    fn bad_next_region_id_is_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let store = MetaStore::open(dir.path()).unwrap();
        store.db.put(NEXT_REGION_ID_KEY, &[0, 0, 7]).unwrap();
        let result = store.load();
        assert!(matches!(result, Err(Error::Corruption(_))), "{result:?}");
    }
}
