# 多 region 请求路径

一个 Store 管理本机的多个 region，每个 region 覆盖一段左闭右开的 key 范围，各自持有一个 `Db`。例如以 `m` 为切分点，键 `pear` 归右边的 region，边界键 `m` 也归它。下面沿一次写入走到引擎。

1. `Router::put` 按 key 查本地缓存。缺少记录时调用 `Store::region_by_key` 取得范围、region ID 和版本，把记录放进缓存。
2. Router 携带 ID 和版本发起请求。Store 从当前的 `RegionTable` 按 ID 取得 `Arc<Region>`。表还按范围下界建立索引，供按 key 定位。
3. Region 在同一次持读锁期间检查版本、检查 key 是否落在范围内，并调用这个 region 的 `Db`。到引擎这一层，写入走普通的 [LSM 写路径](architecture.md#写入)。
4. 版本过期或 region 已不存在时，Router 修正缓存并在次数上限内重试。版本正确却越界属于路由错误，存储错误也直接交给调用方。

实现入口：[Router](../store/src/router.rs)、[Store 与 Region](../store/src/store.rs)、[RegionTable](../store/src/table.rs)。

## 批写与扫描

Router 将写批次按 region 分组。一个 region 先检查整组 key，全部合法才交给本地引擎；组与组分别提交，可能只有前面的组成功。扫描由客户端的 Scanner 记录进度。每次请求一个 region、取至多一批记录，到达范围上界后继续找下一个 region。跨 region 扫描没有统一的快照。

## 打开与资源归属

`meta/` 是独立的元数据库，保存 region 记录和下一个可用 ID。首次打开时按切分点创建各 region 的目录，同步目录后用一个 MetaEdit 发布全部记录。重开时以记录为准，检查正常 region 是否完整覆盖 key 空间；正常记录缺少对应目录会报损坏，孤立的数字目录可以清理。[元数据库](../store/src/meta.rs)

同一个 Store 的数据 region 共用块缓存、flush 池、compaction 池与 memtable 全局额度，元数据库使用独立的不带缓存、不限额的资源。每个 Db 管理自己在共享池与全局额度里的登记，见[线程与并发](concurrency.md)。共享资源的完整设计见 [R02 设计笔记](../notes/r02-shared-resources.md)。
