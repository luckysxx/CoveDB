## 运行条件

- 被测对象：store
- 被测对象说明：16 个 region，资源总量与单个引擎相同（memtable 静态平分对照）：每个 region 的单表上限 4.00 MB，全局 memtable 额度 0.00 MB，全部 region 共用的块缓存 16.00 MB，不写 WAL，L0 之下 4 层，后台按 leveled 合并（L0 触发值 2，层间比例 10，基准大小 128 MB）；结束时各 region 合计：memtable 25.2 MB，0 张冻结的 memtable 等待落盘，L0 有 0 个 SST，L1 往下各层依次有 0 / 0 / 0 / 2 个；块缓存里有 4180 个块（16.0 MB）
- 参数：`--target store --regions 16 --budget split-static --threads 4 --batch-size 1 --num 2000000 --value-size 100 --seed 1 --scan-length 100 --hot-key-percent 10 --hot-op-percent 90 --idle-secs 10 --memtable-mb 64 --block-cache-mb 16 --max-levels 4 --compaction leveled --l0-trigger 2 --level-multiplier 10 --base-level-mb 128 --wal off --workloads writehot`
- key 16 字节，value 100 字节，4 个线程；范围扫描每次读 100 条；写负载每次调用写 1 条
- 编译：release，工具链 1.98.1-aarch64-apple-darwin
- 系统：macos aarch64，逻辑 CPU 10 个
- CSV：追加到 `bench/results/2026-12-24-r02-writehot.csv`，label 为 `split-static`

## 吞吐与延迟

| 负载 | 操作数 | 耗时 (s) | 吞吐 (ops/s) | 写入 (MB/s) | p50 (µs) | p99 (µs) | p99.9 (µs) | 最大 (µs) | 查到或读到的记录 | 之后等后台 (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| writehot | 2000000 | 0.749 | 2671524 | 295.5 | 1.25 | 3.46 | 11.09 | 5922.81 | 0 | 0.326 |

## CPU 与线程

CPU 时间是整个进程的（所有线程合计，含基准自己的工作线程），由 `getrusage` 读出；线程数在计时结束、工作线程退出之后读，基本是被测对象的后台线程加主线程。

| 负载 | 计时期间 CPU (s) | 平均用的核数 | 等后台期间 CPU (s) | 结束时的线程数 |
| --- | ---: | ---: | ---: | ---: |
| writehot | 3.775 | 5.04 | 0.343 | 6 |

## 放大

| 负载 | 用户写入 (字节) | 磁盘写入 (字节) | 其中 WAL (字节) | WAL fsync 次数 | 写放大 | 每次点查进入的 SST | 每次点查被 Bloom filter 排除的 SST | 每次点查读的数据块 | 结束时 L0 / L1 / … 的 SST | 结束时 SST 的总字节 | 空间放大 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| writehot | 232000000 | 424365581 | 0 | 0 | 1.83 | — | — | — | 0 / 0 / 0 / 0 / 2 | 23217303 | 0.10 |
| 合计 | 232000000 | 424365581 | 0 | 0 | 1.83 | — | — | — | — | — | — |

空间放大 = 结束时 SST 的总字节 ÷ 全部 key 各一份的大小（232000000 字节）。
