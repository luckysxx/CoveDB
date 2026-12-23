//! 学习用的 LSM 存储引擎。
//!
//! 对外的入口是 `db::Db`：打开一个目录，写入、删除、点查、扫描，用完关闭。
//! 数据先进 memtable，写满后冻结，由后台线程写成 SST 文件放进 L0。
//! manifest 记下每一层有哪些 SST，重新打开时据此恢复；开了 WAL 时，写入先追加到 WAL，
//! 重新打开时重放还没写成 SST 的那部分，进程崩溃也不丢。
//! compaction 等按知识点顺序加入，见 `lsm/notes/README.md`。

pub mod block;
mod codec;
pub mod compaction;
pub mod db;
pub mod error;
pub mod iterators;
pub mod lsm_iterator;
pub mod lsm_storage;
pub mod manifest;
pub mod mem_table;
pub mod resources;
mod scheduler;
mod serde_hex;
pub mod stats;
pub mod table;
#[cfg(test)]
pub mod test_util;
pub mod wal;
mod write_buffer;
