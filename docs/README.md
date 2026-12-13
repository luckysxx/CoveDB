# 工程文档

这个 workspace 把按 key 范围路由的服务建在单机 LSM 引擎上。箭头表示 Cargo 包之间的依赖。

```mermaid
flowchart TD
    CLI[lsm-cli] --> E[lsm · 单机引擎]
    B[lsm-bench] --> E
    B --> S[lsm-store · 多 region]
    S --> E
```

| 想查的问题 | 阅读入口 |
| --- | --- |
| 一个 key 属于哪个 region，路由过期怎么办？ | [多 region 请求路径](multi-region.md) |
| 写入、点查、扫描和合并经过哪些模块？ | [单引擎架构](architecture.md) |
| 谁持有线程，哪些锁可以同时持有，关闭等什么？ | [线程与并发](concurrency.md) |
| 哪一步提交新状态，崩溃后怎样恢复？ | [提交与恢复](recovery.md) |
| SST、WAL 和 MANIFEST 的字节怎样解释？ | [磁盘格式](on-disk-format.md) |

改变运行行为时，同步更新对应主题。设计方案、取舍和开源实现对照放在[设计笔记](../notes/README.md)，各包的依赖以 [Cargo workspace](../Cargo.toml) 和成员清单为准。
