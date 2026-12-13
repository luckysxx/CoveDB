# R02 共享 flush 池接线前

4 个 region、单次 release 冒烟，用于核对线程数与落盘，不据此比较吞吐。

## 运行条件

- 被测对象：store
- 被测对象说明：4 个 region，资源总量与单个引擎相同：每个 region 的 memtable 上限 0.25 MB，全部 region 共用的块缓存 64.00 MB，不写 WAL，L0 之下 4 层，后台按 leveled 合并（L0 触发值 2，层间比例 10，基准大小 2 MB）；结束时各 region 合计：memtable 0.1 MB，0 张冻结的 memtable 等待落盘，L0 有 3 个 SST，L1 往下各层依次有 0 / 0 / 0 / 12 个；块缓存里有 7220 个块（27.6 MB）
- 参数：`--target store --regions 4 --budget split --threads 4 --batch-size 1 --num 100000 --value-size 100 --seed 1 --scan-length 100 --hot-key-percent 10 --hot-op-percent 90 --idle-secs 1 --memtable-mb 1 --block-cache-mb 64 --max-levels 4 --compaction leveled --l0-trigger 2 --level-multiplier 10 --base-level-mb 2 --wal off --workloads fillrandom,idle`
- key 16 字节，value 100 字节，4 个线程；范围扫描每次读 100 条；写负载每次调用写 1 条
- 编译：release，工具链 1.98.1-aarch64-apple-darwin
- 系统：macos aarch64，逻辑 CPU 10 个

## 吞吐与延迟

| 负载 | 操作数 | 耗时 (s) | 吞吐 (ops/s) | 写入 (MB/s) | p50 (µs) | p99 (µs) | p99.9 (µs) | 最大 (µs) | 查到或读到的记录 | 之后等后台 (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| fillrandom | 100000 | 0.082 | 1222845 | 135.3 | 1.83 | 6.38 | 27.76 | 5734.40 | 0 | 0.376 |
| idle | 0 | 1.005 | — | — | — | — | — | — | — | 0.001 |

## CPU 与线程

CPU 时间是整个进程的（所有线程合计，含基准自己的工作线程），由 `getrusage` 读出；线程数在计时结束、工作线程退出之后读，基本是被测对象的后台线程加主线程。

| 负载 | 计时期间 CPU (s) | 平均用的核数 | 等后台期间 CPU (s) | 结束时的线程数 |
| --- | ---: | ---: | ---: | ---: |
| fillrandom | 0.246 | 3.00 | 0.194 | 11 |
| idle | 0.003 | 0.00 | 0.001 | 11 |

## 放大

| 负载 | 用户写入 (字节) | 磁盘写入 (字节) | 其中 WAL (字节) | WAL fsync 次数 | 写放大 | 每次点查进入的 SST | 每次点查被 Bloom filter 排除的 SST | 每次点查读的数据块 | 结束时 L0 / L1 / … 的 SST | 结束时 SST 的总字节 | 空间放大 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| fillrandom | 11600000 | 40878848 | 0 | 0 | 3.52 | — | — | — | 3 / 0 / 0 / 0 / 12 | 11277268 | 0.97 |
| idle | 0 | 0 | 0 | 0 | — | — | — | — | 3 / 0 / 0 / 0 / 12 | 11277268 | 0.97 |
| 合计 | 11600000 | 40878848 | 0 | 0 | 3.52 | — | — | — | — | — | — |

空间放大 = 结束时 SST 的总字节 ÷ 全部 key 各一份的大小（11600000 字节）。
