# 基准结果记录

每个文件是一次运行的完整记录：驱动程序的输出，加上程序自己拿不到的环境信息。方法与指标的含义见 [基准方案与三种放大的测量](../../notes/01-benchmark-plan-and-amplification.md)。

## 怎样记一次结果

在仓库根目录下运行，输出保存为 `日期-说明.md`：

```sh
cargo run --release -p lsm-bench > bench/results/2026-10-07-btreemap-baseline.md
```

然后在文件开头手工补上：

- 标题与一句话说明：这次运行要回答什么问题，对应哪一次改动的之前或之后。
- 机器：机型、内存、磁盘类型与文件系统、是否接电源。
- 代码状态：对应的改动说明；有版本库时写提交号。
- 重复运行几次、数字浮动多大。

## CSV：把多次运行收进一张表

Markdown 是每次运行的完整记录；要横着比较多次运行（不同的 region 数、资源分法、改动前后）、画图时，另加 `--csv` 把结果追加到一个 CSV 文件，与同一组的 Markdown 放在一起，命名为 `日期-说明.csv`：

```sh
for regions in 1 4 16 64; do
  cargo run --release -p lsm-bench -- --target store --regions $regions --budget split \
    --label before --csv bench/results/2026-11-28-regions-before.csv \
    > bench/results/2026-11-28-regions-before-$regions.md
done
```

- 每段负载一行，参数与指标并排（长表）：前 15 列描述这次运行（`run_id` 是开始时的 Unix 秒数，同一次运行的各行相同；`label` 是 `--label` 给的文字），后面是这段负载的指标。
- 数字写原始值、不取整；时间单位是秒（`_s`）或微秒（`_us`）。不适用的格子留空：`idle` 的吞吐与延迟，不写磁盘的被测对象的放大。
- `sst_layout` 是 L0、L1、… 的文件数，用斜杠分隔（`3/5/0/0`）。合并策略只写名字，细项参数看 Markdown 的参数行。
- 文件不存在或是空的时先写表头；已有的表头与这一版基准的列不同时，开跑之前就报错退出，不把两种列混在一个文件里。改了列之后换一个文件。
- "合计"一行不写，需要时把各行相加。

## 比较两次结果的条件

- 同一台机器、同样的电源状态，参数行（`--target`、`--threads`、`--num`、`--value-size`、`--seed`、`--scan-length`、`--memtable-mb`、`--block-cache-mb`、`--max-levels`、`--compaction` 与所选策略的参数、`--wal`、`--workloads`）除了要比较的那一项之外完全相同。
- 都是 release 编译，工具链相同。
- 差距小于同一版本重复运行的浮动（目前约一成）时，不能当作结论。

## 记录

| 文件 | 内容 |
| --- | --- |
| [2026-10-07-btreemap-baseline.md](2026-10-07-btreemap-baseline.md) | 内存基线：互斥锁保护的 `BTreeMap`，引擎出现之前的参照 |
| [2026-10-08-memtable-vs-btreemap.md](2026-10-08-memtable-vs-btreemap.md) | memtable（无锁跳表）与内存基线在 1、2、4、8 个线程下的对比 |
| [2026-10-10-engine-and-scan.md](2026-10-10-engine-and-scan.md) | 引擎层接入基准；第一份范围扫描的数字；memtable 上限 64 MB 与 4 MB 下表的张数对读写的影响 |
| [2026-10-14-disk-cache-and-range.md](2026-10-14-disk-cache-and-range.md) | SST 落盘之后：块缓存 0 / 16 / 64 MB 的对比；顺序与乱序写入下按 key 范围跳过文件的效果；与 2026-10-10 相同参数的对照；第一组写放大与读放大的计数 |
| [2026-10-14-bloom-filter.md](2026-10-14-bloom-filter.md) | Bloom filter 的前后对比：每次点查进入的 SST 与预测一致，查不存在的 key 快 19～43 倍；文件约大 1% |
| [2026-10-15-prefix-compression.md](2026-10-15-prefix-compression.md) | 块内 key 前缀压缩的前后对比：SST 小了 8%，与估算一致；吞吐的变化在浮动之内 |
| [2026-10-15-full-compaction.md](2026-10-15-full-compaction.md) | 全量 compaction 的前后对比：扫描快 7～19 倍、查不存在的 key 快 4～9 倍；整次运行的写放大 1.46～1.95；覆盖写之后的空间放大从 1.95 降到 0.98 |
| [2026-10-17-simple-leveled-compaction.md](2026-10-17-simple-leveled-compaction.md) | 简单分层的自动合并：读回到全量合并一次的水平，写放大 4～6，其中约 2 是穿过空层的复制；合并跟不上写入；扫描因多一层归并慢约三成，归并游标改成当前来源放在堆外之后恢复 |
| [2026-10-18-tiered-compaction.md](2026-10-18-tiered-compaction.md) | tiered 与简单分层的对比：整次运行的写放大从 5.4 降到 2～2.6，合并跟得上写入；读与空间取决于停下时剩几个 tier，7 个 tier 时查不存在的 key 慢一半、扫描慢到三分之一 |
| [2026-10-19-leveled-compaction.md](2026-10-19-leveled-compaction.md) | leveled 与简单分层、tiered 的对比：穿过空层的复制消失（4 层与 2 层相同），整次运行的写放大 4.3，介于两者之间；读与空间接近简单分层；顺序写入时让互不重叠的 L0 文件一起挪，写放大从 1.87 降到 0.95；一千万条时规律不变 |
| [2026-10-20-manifest.md](2026-10-20-manifest.md) | manifest 的前后对比（接电源）：吞吐与放大基本不变，每次换状态多一次 `F_FULLFSYNC`（约 3 毫秒），在 `state_lock` 里，写入的最大延迟从几十微秒变成几毫秒；冻结极频繁时吞吐低三成；写完之后等后台每条记录多约 3 毫秒 |
| [2026-10-21-wal.md](2026-10-21-wal.md) | WAL 的代价（电池供电）：每次写入多一次 `write`（约 1 µs），单线程写入慢五到七倍，写放大多 1.10；不合并时读不变；有合并时写入变慢让合并跟得上，形状改变，SST 的写放大与读也跟着变；每次都同步时每秒 362 次；真实进程崩溃（SIGKILL）后完成了的写入一条不少 |
| [2026-10-22-write-batch-and-checksums.md](2026-10-22-write-batch-and-checksums.md) | 写批次、group commit 与 SST 校验和：16 个线程的同步写入从每秒约 270 次到约 2100 次，每次 fsync 带走约"线程数 ÷ 2"个写入；拿着锁做 fsync 的第一版只到一半；100 条一批的同步写入快 93 倍，10 条一批让不同步写入的锁竞争基本消失；读多一次 crc32，慢 5～12%，文件大 0.1% |
| [2026-11-28-r02-before.md](2026-11-28-r02-before.md) | R02 之前（共享资源之前）的多 region 对照，另有 [CSV](2026-11-28-r02-before.csv)：平分块缓存时热点读慢约三成五、读盘从 0.24 块升到 0.70～0.77 块；线程数是 region 数的两倍加 3，空闲 CPU 随之线性增长，64 个 region 时约占一个核的 3%；均匀写入下平分 memtable 的写放大不变 |
| [真实 flush 回调接入前](2026-12-08-flush-callback-before.md) 与 [参考实现](2026-12-08-flush-callback-after.md) | 4 个 region 的写入与空闲冒烟，两侧均为每库一个 flush 线程 |
| [共享 flush 池接线前](2026-12-08-r02-shared-flush-before.md) 与 [参考实现](2026-12-08-r02-shared-flush-after.md) | 4 个数据 region，空闲段进程线程数 11 → 8 |
| [2026-12-24-r02-after.md](2026-12-24-r02-after.md) | R02 之后（块缓存、flush/compaction 池与 memtable 全局额度全部共享）的完整前后对比，含 3 张 SVG 图与 [主对比 CSV](2026-12-24-r02-after.csv)、[热点写入 CSV](2026-12-24-r02-writehot.csv)：4～64 region 热点读吞吐 +80%～93%、读盘 0.70～0.77 → 0.27～0.30 块；线程数 131 → 5、空闲 CPU 142.6 ms → 0.01 ms；16 region 热点写写放大 1.83 → 1.03（写盘 -44%），并实测出双水位与 64 region 冷表占低水位的边界 |
