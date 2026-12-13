# 提交与恢复

内存状态、MANIFEST 和目录中的实际文件可能处于不同的更新阶段。先看新状态何时发布，再看重开时如何确定有效文件。文件的精确布局见[磁盘格式](on-disk-format.md)。

## 换状态的协议

冻结、flush、各种合并、全量合并都按同一个顺序改变结构，这是正确性的核心：

```text
1. 在锁外写好新文件（SST），每个文件 fsync         ← 读写照常进行
2. 有新文件时同步目录（sync_dir）
3. 拿 state_lock
4. 复制当前状态，在副本上改
5. 把这次的变化作为一条 VersionEdit 追加进 manifest 并 fsync   ← commit_state
6. 用 state 的写锁把指针换成副本                                ← commit_state
7. 放开 state_lock
8. 删除不再被引用的文件：旧的 SST，或者已经 flush 的那张表的 WAL
```

由这个顺序可以得到：

- **第 5 步失败时内存状态尚未发布。** MANIFEST 同步报错时，记录可能已经写出。重开时应按实际恢复出的记录判断哪些文件有效。
- **manifest 里记录的先后与状态生效的先后相同**，因为追加只能在 `state_lock` 里做。重放 manifest 得到的就是最后一份状态的文件列表。
- **第 8 步之前崩溃，只会留下多余的文件，不会缺文件。** 下次打开时，多余的 SST 被删掉，编号在高水位以下的 WAL 也被删掉。反过来先删后记的话，崩溃会丢数据。
- **读者手里的旧快照照样能读完。** 它的 `Arc<SsTable>` 一直开着文件；在 Unix 上删除只去掉文件名，最后一个打开它的人关闭后，文件系统才回收空间。

冻结只有第 3、4、6、7 步，外加在第 4 步之前新建 WAL。它不写 manifest：新表的 WAL 编号在打开时从目录里找回来。trivial move 没有第 1、2、8 步，manifest 里记成"去掉这几个文件，再把它们加进下层"。

## 打开与恢复

```text
Db::open(path, options, resources)
├─ LsmStorage::open
│  ├─ open_manifest
│  │  ├─ 没有 MANIFEST：目录里已有 .sst 或 .wal → Error::Corruption；否则新建，写 Init(Shape)
│  │  ├─ MANIFEST 是空的：补写 Init
│  │  └─ Manifest::recover（截掉不完整的最后一条）→ replay → 与选项核对形状
│  ├─ 逐个打开 manifest 里的 SST；分层时每层按首 key 排序
│  ├─ remove_unlisted_ssts       删掉目录里不在 manifest 中的 .sst
│  ├─ recover_memtables           编号不超过高水位的 .wal 删掉；其余按编号重放，都成为冻结的表
│  └─ 新的可写表：编号取 manifest 的 next_sst_id 与重放出的最大编号 + 1 中较大的
└─ 启动 flush 线程（和 compaction 线程）
```

重放出的冻结表由 flush 线程在第一轮写成 SST，之后删掉它们的 WAL。哪些情况会被当作损坏而拒绝打开，见[笔记 L13](../notes/13-manifest.md) 与 [L14](../notes/14-wal.md)。

## 出错时的行为

| 在哪里出错 | 返回 | 之后的状态 |
| --- | --- | --- |
| key 或 value 太长 | `InvalidArgument` | 什么都没写 |
| 空 key、`Put` 的空 value | panic | 调用方的错误，不算运行时错误 |
| 追加 WAL | `Io` | 跳表没变；文件末尾可能留下半条记录 |
| 冻结时新建 WAL | `Io` | 状态不变，还是原来那张可写的表 |
| flush 或合并写新文件 | `Io` | 状态不变；写了一半的文件下次打开时删掉；后台线程下一轮重试 |
| 一个 SST 超过 4 GiB | `InvalidArgument` | 不创建这个文件，状态不变；flush 的话，下一轮还会失败 |
| 追加或同步 manifest | `Io` | 内存状态尚未发布，磁盘记录可能不完整或已经写出 |
| 删除旧文件 | `Io` | 新状态已经生效；旧文件下次打开时删掉 |
| 读 SST 时校验和不对 | `Corruption` | 这次读失败 |
| 合并期间别的操作改了它的输入 | panic | 程序的错误：见[单引擎的不变量](architecture.md#不变量) |

后台线程出错后只打印错误，引擎照样接受写入；`close` 之后也照样接受写入。这两点和几种会让下次打开报损坏的情况，列在 README 的[已知问题](../README.md#已知问题与限制)里。
