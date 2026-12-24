//! 基准驱动：按顺序在同一个被测对象上跑若干种负载，把结果打印成 Markdown。
//!
//! 用法见 `lsm/README.md`；结果怎样保存见 `lsm/bench/results/README.md`。

mod csv;
mod proc_stats;
mod runner;
mod target;
mod workload;

use std::process::ExitCode;
use std::time::Duration;

use lsm::compaction::CompactionOptions;
use lsm::compaction::leveled::LeveledOptions;
use lsm::compaction::simple_leveled::SimpleLeveledOptions;
use lsm::compaction::tiered::TieredOptions;
use runner::{Config, WorkloadResult, run_workload};
use target::{
    Budget, EngineConfig, KvTarget, StoreLayout, TARGET_NAMES, create_target, join_counts,
};
use workload::{KEY_SIZE, MAX_KEYS, Workload};

const USAGE: &str = "\
用法：lsm-bench [选项]

  --num N            key 的个数，也是每种负载的操作次数（默认 1000000）
  --value-size N     value 的字节数（默认 100）
  --seed N           随机种子（默认 1）
  --workloads A,B,C  按顺序执行的负载（默认 fillseq 以外的五种）
  --target NAME      被测对象（默认 btreemap）
  --threads N        同时发起操作的线程数（默认 1）
  --batch-size N     写负载（fillseq、fillrandom、overwrite）每次调用写入几条记录：
                     大于 1 时连续几条攒成一批，引擎用写批次；延迟按每次调用计（默认 1）
  --scan-length N    范围扫描每次读的记录数（默认 100）
  --memtable-mb N    被测对象为 engine 时，memtable 的上限，单位 MB（默认 64）
  --block-cache-mb N 块缓存的容量，单位 MB；0 表示不用（默认 64）。被测对象为 store 时
                     全部 region 共用一个缓存，总容量见 --budget
  --max-levels N     被测对象为 engine 时，L0 之下有几层（默认 4；tiered 不用）
  --compaction NAME  被测对象为 engine 时，后台自动合并的策略：none（不自动合并）、
                     simple（简单分层）、tiered 或 leveled（默认 none）
  --l0-trigger N     simple 与 leveled 策略下，L0 攒到几个文件就往下并（默认 2）
  --size-ratio N     simple 策略下，下层的文件数至少是上层的百分之几（默认 200）
  --level-multiplier N  leveled 策略下，相邻两层目标大小之比（默认 10）
  --base-level-mb N  leveled 策略下，基准层大约多大，单位 MB；0 表示取
                     memtable 上限 × L0 触发值（RocksDB 建议的取法，默认 0）
  --num-tiers N      tiered 策略下，tier 数到几个才开始检查（默认 8）
  --max-size-amp N   tiered 策略下，空间放大的阈值，百分数（默认 200）
  --tier-size-ratio N  tiered 策略下，下一个 tier 比前面之和大出百分之几才算大得多（默认 1）
  --min-merge-width N  tiered 策略下，按大小比例至少合并几个 tier（默认 2）
  --max-merge-width N  tiered 策略下，减少段数时最多合并几个 tier；0 表示不限（默认 0）
  --wal MODE         被测对象为 engine 时的 WAL：off（不写 WAL）、on（每次写入追加到 WAL，
                     不同步）、sync（每次写入追加并同步，返回时已落盘）（默认 off）
  --regions N        被测对象为 store 时，按 key 均匀切成几个 region（默认 1）
  --budget MODE      被测对象为 store 时，memtable 全局额度与块缓存给多少：
                     per-region（总量随 region 数涨：全局 memtable 额度与块缓存均为一整份乘以 region 数）、
                     split（总量与单个引擎相同：全局 memtable 额度与块缓存均为一整份，
                     热点 region 可共享冷 region 闲置额度）、
                     split-static（对照项：块缓存共享一整份，memtable 单表上限按 region 数静态平分）
                     （默认 per-region）
  --hot-key-percent N  readhot/writehot 负载里热点占全部 key 的百分之几，热点是编号最小的一段 key
                     （1 到 100，默认 10）
  --hot-op-percent N   readhot/writehot 负载里落在热点上的请求占百分之几（0 到 100，默认 90）
  --idle-secs N      idle 负载等几秒（至少 1，默认 10）
  --csv PATH         除了打印 Markdown，再把结果追加到这个 CSV 文件：每段负载一行，
                     参数与指标并排；文件不存在时先写表头，表头与这一版不同时报错（默认不写）
  --label TEXT       写进 CSV 的 label 列，区分改动前后等（默认空）
  --help             显示本说明

负载：fillseq（按顺序写）、fillrandom、overwrite、readrandom、readmissing、seekrandom（范围扫描）、
compact（把磁盘上的全部 SST 合并成一层，只做一次；不在默认列表里）、
readhot（点查集中在编号最小的一段 key 上）、writehot（写入集中在编号最小的一段 key 上）、
idle（什么也不做，看后台线程的开销）；后三种是为多 region 的对比加的，也不在默认列表里。
每段负载计时结束后，等引擎把冻结的表全部写成文件、后台合并做完，再开始下一段；
等待的时间单独列出，不计入吞吐。
被测对象：btreemap（互斥锁加 BTreeMap）、memtable（引擎的单张 memtable）、engine（引擎层）、
store（多个 region，每个一个引擎，操作经过路由层；不支持 compact 负载）。
engine 的选项对 store 的每个 region 同样适用。
读负载读的是前面的写负载留下的数据，所以要把 fillrandom 排在前面。";

struct Args {
    config: Config,
    workloads: Vec<Workload>,
    target: String,
    memtable_megabytes: usize,
    block_cache_megabytes: usize,
    max_levels: usize,
    /// `none`、`simple`、`tiered` 或 `leveled`。
    compaction: String,
    l0_trigger: usize,
    size_ratio_percent: usize,
    num_tiers: usize,
    max_size_amplification_percent: usize,
    tier_size_ratio: usize,
    min_merge_width: usize,
    /// 0 表示不限。
    max_merge_width: usize,
    level_multiplier: u64,
    /// 0 表示取 memtable 上限 × L0 触发值，见 `base_level_megabytes`。
    base_level_mb: usize,
    /// `off`、`on` 或 `sync`。
    wal: String,
    /// 被测对象为 store 时切成几个 region。
    regions: u64,
    /// 被测对象为 store 时资源怎样分。
    budget: Budget,
    /// 结果另外追加到这个 CSV 文件；`None` 表示不写。
    csv: Option<String>,
    /// CSV 的 label 列。
    label: String,
}

impl Args {
    /// leveled 实际用的基准大小，MB：给了就用给的，没给（0）就取 memtable 上限 × L0 触发值。
    fn base_level_megabytes(&self) -> usize {
        if self.base_level_mb == 0 {
            self.memtable_megabytes * self.l0_trigger
        } else {
            self.base_level_mb
        }
    }

    /// 复现这次运行的合并参数：只列出所选策略用到的选项。
    fn compaction_flags(&self) -> String {
        match self.compaction.as_str() {
            "simple" => format!(
                "--compaction simple --l0-trigger {} --size-ratio {}",
                self.l0_trigger, self.size_ratio_percent
            ),
            "tiered" => format!(
                "--compaction tiered --num-tiers {} --max-size-amp {} --tier-size-ratio {} --min-merge-width {} --max-merge-width {}",
                self.num_tiers,
                self.max_size_amplification_percent,
                self.tier_size_ratio,
                self.min_merge_width,
                self.max_merge_width
            ),
            "leveled" => format!(
                "--compaction leveled --l0-trigger {} --level-multiplier {} --base-level-mb {}",
                self.l0_trigger,
                self.level_multiplier,
                self.base_level_megabytes()
            ),
            _ => "--compaction none".to_string(),
        }
    }

    /// CSV 里描述这次运行的字段，顺序与 `csv::RUN_COLUMNS` 相同。
    fn csv_run_fields(&self, run_id: u64) -> Vec<String> {
        vec![
            run_id.to_string(),
            self.label.clone(),
            self.target.clone(),
            self.regions.to_string(),
            self.budget.name().to_string(),
            self.config.threads.to_string(),
            self.config.num.to_string(),
            self.config.value_size.to_string(),
            self.config.batch_size.to_string(),
            self.memtable_megabytes.to_string(),
            self.block_cache_megabytes.to_string(),
            self.compaction.clone(),
            self.wal.clone(),
            self.config.hot_key_percent.to_string(),
            self.config.hot_op_percent.to_string(),
        ]
    }

    /// 全部 key 各一份的大小：空间放大的分母。基准里没有删除，写满之后 key 的个数不变。
    fn live_bytes(&self) -> u64 {
        self.config.num * (KEY_SIZE + self.config.value_size) as u64
    }

    /// 被测对象为 store 时怎样切、资源怎样分。
    fn store_layout(&self) -> StoreLayout {
        StoreLayout {
            regions: self.regions,
            budget: self.budget,
            num_keys: self.config.num,
        }
    }

    /// 被测对象为 engine 时用的配置。
    fn engine_config(&self) -> EngineConfig {
        let compaction = match self.compaction.as_str() {
            "simple" => CompactionOptions::SimpleLeveled(SimpleLeveledOptions {
                level0_file_num_compaction_trigger: self.l0_trigger,
                size_ratio_percent: self.size_ratio_percent,
            }),
            "tiered" => CompactionOptions::Tiered(TieredOptions {
                num_tiers: self.num_tiers,
                max_size_amplification_percent: self.max_size_amplification_percent,
                size_ratio: self.tier_size_ratio,
                min_merge_width: self.min_merge_width,
                max_merge_width: if self.max_merge_width == 0 {
                    None
                } else {
                    Some(self.max_merge_width)
                },
            }),
            "leveled" => CompactionOptions::Leveled(LeveledOptions {
                level0_file_num_compaction_trigger: self.l0_trigger,
                level_size_multiplier: self.level_multiplier,
                base_level_size_bytes: (self.base_level_megabytes() * 1024 * 1024) as u64,
            }),
            _ => CompactionOptions::NoCompaction,
        };
        EngineConfig {
            memtable_size_limit: self.memtable_megabytes * 1024 * 1024,
            block_cache_size: self.block_cache_megabytes * 1024 * 1024,
            max_levels: self.max_levels,
            compaction,
            enable_wal: self.wal != "off",
            sync_writes: self.wal == "sync",
        }
    }
}

fn parse_args(raw: &[String]) -> Result<Option<Args>, String> {
    let mut config = Config {
        num: 1_000_000,
        value_size: 100,
        seed: 1,
        threads: 1,
        scan_length: 100,
        batch_size: 1,
        hot_key_percent: 10,
        hot_op_percent: 90,
        idle: Duration::from_secs(10),
    };
    let mut workloads = Workload::DEFAULT.to_vec();
    let mut target = "btreemap".to_string();
    let mut memtable_megabytes = 64;
    let mut block_cache_megabytes = 64;
    let mut max_levels = 4;
    let mut compaction = "none".to_string();
    let mut l0_trigger = 2;
    let mut size_ratio_percent = 200;
    let mut num_tiers = 8;
    let mut max_size_amplification_percent = 200;
    let mut tier_size_ratio = 1;
    let mut min_merge_width = 2;
    let mut max_merge_width = 0;
    let mut level_multiplier = 10;
    let mut base_level_mb = 0;
    let mut wal = "off".to_string();
    let mut regions = 1;
    let mut budget = Budget::PerRegion;
    let mut csv = None;
    let mut label = String::new();

    let mut index = 0;
    while index < raw.len() {
        let flag = raw[index].as_str();
        if flag == "--help" {
            return Ok(None);
        }

        let value = raw
            .get(index + 1)
            .ok_or_else(|| format!("{flag} 后面缺少值"))?;
        match flag {
            "--num" => config.num = parse_number(flag, value)?,
            "--value-size" => config.value_size = parse_number(flag, value)? as usize,
            "--seed" => config.seed = parse_number(flag, value)?,
            "--workloads" => workloads = parse_workloads(value)?,
            "--target" => target = value.clone(),
            "--threads" => config.threads = parse_number(flag, value)? as usize,
            "--batch-size" => config.batch_size = parse_number(flag, value)? as usize,
            "--scan-length" => config.scan_length = parse_number(flag, value)? as usize,
            "--hot-key-percent" => config.hot_key_percent = parse_number(flag, value)?,
            "--hot-op-percent" => config.hot_op_percent = parse_number(flag, value)?,
            "--idle-secs" => config.idle = Duration::from_secs(parse_number(flag, value)?),
            "--memtable-mb" => memtable_megabytes = parse_number(flag, value)? as usize,
            "--block-cache-mb" => block_cache_megabytes = parse_number(flag, value)? as usize,
            "--max-levels" => max_levels = parse_number(flag, value)? as usize,
            "--compaction" => compaction = value.clone(),
            "--l0-trigger" => l0_trigger = parse_number(flag, value)? as usize,
            "--size-ratio" => size_ratio_percent = parse_number(flag, value)? as usize,
            "--num-tiers" => num_tiers = parse_number(flag, value)? as usize,
            "--max-size-amp" => {
                max_size_amplification_percent = parse_number(flag, value)? as usize
            }
            "--tier-size-ratio" => tier_size_ratio = parse_number(flag, value)? as usize,
            "--min-merge-width" => min_merge_width = parse_number(flag, value)? as usize,
            "--max-merge-width" => max_merge_width = parse_number(flag, value)? as usize,
            "--level-multiplier" => level_multiplier = parse_number(flag, value)?,
            "--base-level-mb" => base_level_mb = parse_number(flag, value)? as usize,
            "--wal" => wal = value.clone(),
            "--regions" => regions = parse_number(flag, value)?,
            "--budget" => {
                budget = Budget::parse(value)
                    .ok_or_else(|| format!("--budget 应当是 per-region 或 split，实际是 {value}"))?
            }
            "--csv" => csv = Some(value.clone()),
            "--label" => label = value.clone(),
            _ => return Err(format!("不认识的选项：{flag}")),
        }
        index += 2;
    }

    if config.num == 0 || config.num > MAX_KEYS {
        return Err(format!("--num 必须在 1 到 {MAX_KEYS} 之间"));
    }
    if config.threads == 0 || config.threads as u64 > config.num {
        return Err("--threads 必须至少为 1，且不超过 --num".to_string());
    }
    if config.batch_size == 0 {
        return Err("--batch-size 必须至少为 1".to_string());
    }
    if !TARGET_NAMES.contains(&target.as_str()) {
        return Err(format!("不认识的被测对象：{target}"));
    }
    if config.value_size == 0 {
        return Err("--value-size 必须至少为 1：空 value 在引擎里表示删除".to_string());
    }
    if config.scan_length == 0 {
        return Err("--scan-length 必须至少为 1".to_string());
    }
    if !(1..=100).contains(&config.hot_key_percent) {
        return Err("--hot-key-percent 必须在 1 到 100 之间".to_string());
    }
    if config.hot_op_percent > 100 {
        return Err("--hot-op-percent 必须在 0 到 100 之间".to_string());
    }
    if config.idle.is_zero() {
        return Err("--idle-secs 必须至少为 1".to_string());
    }
    if memtable_megabytes == 0 {
        return Err("--memtable-mb 必须至少为 1".to_string());
    }
    if max_levels == 0 {
        return Err("--max-levels 必须至少为 1".to_string());
    }
    if !["none", "simple", "tiered", "leveled"].contains(&compaction.as_str()) {
        return Err(format!("不认识的合并策略：{compaction}"));
    }
    if l0_trigger == 0 {
        return Err("--l0-trigger 必须至少为 1".to_string());
    }
    if num_tiers < 2 {
        return Err("--num-tiers 必须至少为 2".to_string());
    }
    if min_merge_width < 2 {
        return Err("--min-merge-width 必须至少为 2".to_string());
    }
    if max_merge_width == 1 {
        return Err("--max-merge-width 必须是 0（不限）或至少为 2".to_string());
    }
    if level_multiplier < 2 {
        return Err("--level-multiplier 必须至少为 2".to_string());
    }
    if !["off", "on", "sync"].contains(&wal.as_str()) {
        return Err(format!("--wal 应当是 off、on 或 sync，实际是 {wal}"));
    }
    if regions == 0 || regions > config.num {
        return Err("--regions 必须至少为 1，且不超过 --num".to_string());
    }
    if target == "store" && workloads.contains(&Workload::Compact) {
        return Err("被测对象 store 不支持 compact 负载".to_string());
    }
    Ok(Some(Args {
        config,
        workloads,
        target,
        memtable_megabytes,
        block_cache_megabytes,
        max_levels,
        compaction,
        l0_trigger,
        size_ratio_percent,
        num_tiers,
        max_size_amplification_percent,
        tier_size_ratio,
        min_merge_width,
        max_merge_width,
        level_multiplier,
        base_level_mb,
        wal,
        regions,
        budget,
        csv,
        label,
    }))
}

fn parse_number(flag: &str, value: &str) -> Result<u64, String> {
    value
        .parse::<u64>()
        .map_err(|_| format!("{flag} 的值不是非负整数：{value}"))
}

fn parse_workloads(list: &str) -> Result<Vec<Workload>, String> {
    let mut workloads = Vec::new();
    for name in list.split(',') {
        let workload = Workload::parse(name).ok_or_else(|| format!("不认识的负载：{name}"))?;
        workloads.push(workload);
    }
    Ok(workloads)
}

fn main() -> ExitCode {
    let raw: Vec<String> = std::env::args().skip(1).collect();
    let args = match parse_args(&raw) {
        Ok(Some(args)) => args,
        Ok(None) => {
            println!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        Err(message) => {
            eprintln!("{message}\n\n{USAGE}");
            return ExitCode::FAILURE;
        }
    };

    // 先确认 CSV 能接着写，免得跑完才发现表头对不上。
    if let Some(path) = &args.csv
        && let Err(message) = csv::check_file(path)
    {
        eprintln!("{message}");
        return ExitCode::FAILURE;
    }
    // 运行开始时的 Unix 秒数，CSV 里同一次运行的各行靠它归到一起。
    let run_id = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs())
        .unwrap_or(0);

    let target = create_target(&args.target, &args.engine_config(), &args.store_layout())
        .expect("名字在解析参数时已经检查过");

    let mut results = Vec::new();
    for workload in &args.workloads {
        eprintln!("运行 {} ...", workload.name());
        results.push(run_workload(target.as_ref(), *workload, &args.config));
    }

    print_report(target.as_ref(), &args, &results);

    if let Some(path) = &args.csv {
        let run_fields = args.csv_run_fields(run_id);
        if let Err(message) = csv::append(path, &run_fields, &results, args.live_bytes()) {
            eprintln!("{message}");
            return ExitCode::FAILURE;
        }
        eprintln!("结果已追加到 {path}");
    }
    ExitCode::SUCCESS
}

fn print_report(target: &dyn KvTarget, args: &Args, results: &[WorkloadResult]) {
    let config = &args.config;
    let workload_names: Vec<&str> = args.workloads.iter().map(|w| w.name()).collect();

    let profile = if cfg!(debug_assertions) {
        "debug（数字不可用于比较，请加 --release）"
    } else {
        "release"
    };
    let toolchain = option_env!("RUSTUP_TOOLCHAIN").unwrap_or("未知");
    let cpus = std::thread::available_parallelism()
        .map(|count| count.get())
        .unwrap_or(0);

    println!("## 运行条件");
    println!();
    println!("- 被测对象：{}", target.name());
    if let Some(details) = target.details() {
        println!("- 被测对象说明：{details}");
    }
    println!(
        "- 参数：`--target {} --regions {} --budget {} --threads {} --batch-size {} --num {} --value-size {} --seed {} --scan-length {} --hot-key-percent {} --hot-op-percent {} --idle-secs {} --memtable-mb {} --block-cache-mb {} --max-levels {} {} --wal {} --workloads {}`",
        args.target,
        args.regions,
        args.budget.name(),
        config.threads,
        config.batch_size,
        config.num,
        config.value_size,
        config.seed,
        config.scan_length,
        config.hot_key_percent,
        config.hot_op_percent,
        config.idle.as_secs(),
        args.memtable_megabytes,
        args.block_cache_megabytes,
        args.max_levels,
        args.compaction_flags(),
        args.wal,
        workload_names.join(",")
    );
    println!(
        "- key {} 字节，value {} 字节，{} 个线程；范围扫描每次读 {} 条；写负载每次调用写 {} 条",
        KEY_SIZE, config.value_size, config.threads, config.scan_length, config.batch_size
    );
    println!("- 编译：{profile}，工具链 {toolchain}");
    println!(
        "- 系统：{} {}，逻辑 CPU {} 个",
        std::env::consts::OS,
        std::env::consts::ARCH,
        cpus
    );
    if let Some(path) = &args.csv {
        println!("- CSV：追加到 `{path}`，label 为 `{}`", args.label);
    }
    println!();

    println!("## 吞吐与延迟");
    println!();
    println!(
        "| 负载 | 操作数 | 耗时 (s) | 吞吐 (ops/s) | 写入 (MB/s) | p50 (µs) | p99 (µs) | p99.9 (µs) | 最大 (µs) | 查到或读到的记录 | 之后等后台 (s) |"
    );
    println!("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
    for result in results {
        // idle 没有操作：吞吐与延迟不适用，只列耗时。
        if result.ops == 0 {
            println!(
                "| {} | 0 | {:.3} | — | — | — | — | — | — | — | {:.3} |",
                result.workload.name(),
                result.elapsed.as_secs_f64(),
                result.drain.as_secs_f64(),
            );
            continue;
        }
        let latency = &result.latency_nanos;
        println!(
            "| {} | {} | {:.3} | {:.0} | {} | {:.2} | {:.2} | {:.2} | {:.2} | {} | {:.3} |",
            result.workload.name(),
            result.ops,
            result.elapsed.as_secs_f64(),
            result.ops_per_second(),
            megabytes_per_second(result),
            micros(latency.value_at_quantile(0.50)),
            micros(latency.value_at_quantile(0.99)),
            micros(latency.value_at_quantile(0.999)),
            micros(latency.max()),
            result.found,
            result.drain.as_secs_f64(),
        );
    }
    println!();

    println!("## CPU 与线程");
    println!();
    println!(
        "CPU 时间是整个进程的（所有线程合计，含基准自己的工作线程），由 `getrusage` 读出；\
         线程数在计时结束、工作线程退出之后读，基本是被测对象的后台线程加主线程。"
    );
    println!();
    println!("| 负载 | 计时期间 CPU (s) | 平均用的核数 | 等后台期间 CPU (s) | 结束时的线程数 |");
    println!("| --- | ---: | ---: | ---: | ---: |");
    for result in results {
        let threads = match result.threads {
            Some(count) => count.to_string(),
            None => "—".to_string(),
        };
        println!(
            "| {} | {:.3} | {:.2} | {:.3} | {} |",
            result.workload.name(),
            result.cpu.as_secs_f64(),
            result.cores_used(),
            result.drain_cpu.as_secs_f64(),
            threads,
        );
    }
    println!();

    println!("## 放大");
    println!();
    if results.iter().all(|result| result.stats.is_none()) {
        println!("不适用：{} 不写磁盘，没有引擎计数器。", target.name());
        return;
    }
    let live_bytes = args.live_bytes();
    println!(
        "| 负载 | 用户写入 (字节) | 磁盘写入 (字节) | 其中 WAL (字节) | WAL fsync 次数 | 写放大 | 每次点查进入的 SST | 每次点查被 Bloom filter 排除的 SST | 每次点查读的数据块 | 结束时 L0 / L1 / … 的 SST | 结束时 SST 的总字节 | 空间放大 |"
    );
    println!(
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    );
    let mut total_user_bytes = 0;
    let mut total_disk_bytes = 0;
    let mut total_wal_bytes = 0;
    let mut total_wal_syncs = 0;
    for result in results {
        let Some(stats) = result.stats else {
            continue;
        };
        total_user_bytes += stats.user_bytes_written;
        total_disk_bytes += stats.disk_bytes_written();
        total_wal_bytes += stats.wal_bytes_written;
        total_wal_syncs += stats.wal_syncs;
        let (layout, total_bytes, space_amplification) = match &result.sst_layout {
            Some(layout) => (
                format!("{} / {}", layout.l0_files, join_counts(&layout.level_files)),
                layout.total_bytes.to_string(),
                ratio(Some(layout.total_bytes as f64 / live_bytes as f64)),
            ),
            None => ("—".to_string(), "—".to_string(), "—".to_string()),
        };
        println!(
            "| {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |",
            result.workload.name(),
            stats.user_bytes_written,
            stats.disk_bytes_written(),
            stats.wal_bytes_written,
            stats.wal_syncs,
            ratio(stats.write_amplification()),
            ratio(stats.tables_probed_per_get()),
            ratio(stats.tables_skipped_by_bloom_per_get()),
            ratio(stats.blocks_read_per_get()),
            layout,
            total_bytes,
            space_amplification,
        );
    }
    // 整次运行的写放大：compaction 自己没有用户写入，它写的字节要摊到前面的写入上。
    let total_write_amplification = if total_user_bytes == 0 {
        None
    } else {
        Some(total_disk_bytes as f64 / total_user_bytes as f64)
    };
    println!(
        "| 合计 | {total_user_bytes} | {total_disk_bytes} | {total_wal_bytes} | {total_wal_syncs} | {} | — | — | — | — | — | — |",
        ratio(total_write_amplification)
    );
    println!();
    println!("空间放大 = 结束时 SST 的总字节 ÷ 全部 key 各一份的大小（{live_bytes} 字节）。");
}

/// 写负载每秒交给被测对象多少 MB（key 加 value）；读负载没有这一项。
fn megabytes_per_second(result: &WorkloadResult) -> String {
    if result.user_bytes == 0 {
        return "—".to_string();
    }
    let megabytes = result.user_bytes as f64 / (1024.0 * 1024.0);
    let rate = megabytes / result.elapsed.as_secs_f64();
    format!("{rate:.1}")
}

fn micros(nanos: u64) -> f64 {
    nanos as f64 / 1000.0
}

fn ratio(value: Option<f64>) -> String {
    match value {
        Some(value) => format!("{value:.2}"),
        None => "—".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strings(items: &[&str]) -> Vec<String> {
        items.iter().map(|item| item.to_string()).collect()
    }

    // 不带参数时的默认规模与 db_bench 相同，并执行全部负载。
    #[test]
    fn defaults_match_db_bench_sizes() {
        let args = parse_args(&[]).unwrap().unwrap();

        assert_eq!(args.config.num, 1_000_000);
        assert_eq!(args.config.value_size, 100);
        assert_eq!(args.config.threads, 1);
        assert_eq!(args.config.batch_size, 1);
        assert_eq!(args.config.scan_length, 100);
        assert_eq!(args.memtable_megabytes, 64);
        assert_eq!(args.block_cache_megabytes, 64);
        assert_eq!(args.max_levels, 4);
        assert_eq!(args.compaction, "none");
        assert!(matches!(
            args.engine_config().compaction,
            CompactionOptions::NoCompaction
        ));
        assert_eq!(args.target, "btreemap");
        assert_eq!(args.workloads, Workload::DEFAULT.to_vec());
        assert_eq!(args.wal, "off");
        assert!(!args.engine_config().enable_wal);
        assert_eq!(args.store_layout(), StoreLayout::single(1_000_000));
        assert_eq!(args.config.hot_key_percent, 10);
        assert_eq!(args.config.hot_op_percent, 90);
        assert_eq!(args.config.idle, Duration::from_secs(10));
        assert_eq!(args.csv, None);
        assert_eq!(args.label, "");
    }

    // --csv 与 --label 照原样读进来；描述运行的字段与 RUN_COLUMNS 一一对应。
    #[test]
    fn csv_flags() {
        let args = parse_args(&strings(&[
            "--csv",
            "out.csv",
            "--label",
            "before",
            "--target",
            "store",
            "--regions",
            "16",
            "--budget",
            "split",
        ]))
        .unwrap()
        .unwrap();

        assert_eq!(args.csv.as_deref(), Some("out.csv"));
        let fields = args.csv_run_fields(42);
        assert_eq!(fields.len(), csv::RUN_COLUMNS.len());
        let column = |name: &str| {
            let index = csv::RUN_COLUMNS.iter().position(|c| *c == name).unwrap();
            fields[index].clone()
        };
        assert_eq!(column("run_id"), "42");
        assert_eq!(column("label"), "before");
        assert_eq!(column("target"), "store");
        assert_eq!(column("regions"), "16");
        assert_eq!(column("budget"), "split");
        assert_eq!(column("block_cache_mb"), "64");
    }

    // 热点的两个百分比与 idle 的秒数照原样读进来；两种新负载可以写进 --workloads。
    #[test]
    fn hot_and_idle_flags() {
        let args = parse_args(&strings(&[
            "--hot-key-percent",
            "5",
            "--hot-op-percent",
            "99",
            "--idle-secs",
            "3",
            "--workloads",
            "fillrandom,readhot,idle",
        ]))
        .unwrap()
        .unwrap();

        assert_eq!(args.config.hot_key_percent, 5);
        assert_eq!(args.config.hot_op_percent, 99);
        assert_eq!(args.config.idle, Duration::from_secs(3));
        let expected = [Workload::FillRandom, Workload::ReadHot, Workload::Idle];
        assert_eq!(args.workloads, expected);
    }

    // 热点占 0% 或超过 100%、请求超过 100%、等 0 秒，都是错误。
    #[test]
    fn bad_hot_and_idle_arguments_are_rejected() {
        assert!(parse_args(&strings(&["--hot-key-percent", "0"])).is_err());
        assert!(parse_args(&strings(&["--hot-key-percent", "101"])).is_err());
        assert!(parse_args(&strings(&["--hot-op-percent", "101"])).is_err());
        assert!(parse_args(&strings(&["--idle-secs", "0"])).is_err());
        assert!(parse_args(&strings(&["--hot-op-percent", "0"])).is_ok());
    }

    // --regions 与 --budget 决定 store 怎样切、资源怎样分；切分按 --num 个 key 算。
    #[test]
    fn store_flags() {
        let args = parse_args(&strings(&[
            "--target",
            "store",
            "--regions",
            "16",
            "--budget",
            "split",
            "--num",
            "5000",
        ]))
        .unwrap()
        .unwrap();

        let expected = StoreLayout {
            regions: 16,
            budget: Budget::Split,
            num_keys: 5000,
        };
        assert_eq!(args.store_layout(), expected);
    }

    // region 数为 0 或比 key 多、不认识的预算、store 配 compact 负载，都是错误。
    #[test]
    fn bad_store_arguments_are_rejected() {
        assert!(parse_args(&strings(&["--regions", "0"])).is_err());
        assert!(parse_args(&strings(&["--num", "10", "--regions", "11"])).is_err());
        assert!(parse_args(&strings(&["--budget", "half"])).is_err());
        let store_compact = strings(&["--target", "store", "--workloads", "fillrandom,compact"]);
        assert!(parse_args(&store_compact).is_err());
    }

    // --wal 的三种取值分别对应不写 WAL、写不同步、写并同步；其他取值是错误。
    #[test]
    fn wal_flag_selects_the_mode() {
        let config_of = |mode: &str| {
            let args = parse_args(&strings(&["--wal", mode])).unwrap().unwrap();
            let config = args.engine_config();
            (config.enable_wal, config.sync_writes)
        };

        assert_eq!(config_of("off"), (false, false));
        assert_eq!(config_of("on"), (true, false));
        assert_eq!(config_of("sync"), (true, true));
        assert!(parse_args(&strings(&["--wal", "always"])).is_err());
    }

    // 命令行选项能覆盖各个默认值。
    #[test]
    fn flags_override_defaults() {
        let raw = strings(&[
            "--num",
            "500",
            "--value-size",
            "32",
            "--seed",
            "9",
            "--workloads",
            "fillrandom,readmissing",
            "--target",
            "memtable",
            "--threads",
            "4",
            "--batch-size",
            "16",
            "--scan-length",
            "10",
            "--memtable-mb",
            "8",
            "--block-cache-mb",
            "0",
            "--max-levels",
            "3",
            "--compaction",
            "simple",
            "--l0-trigger",
            "4",
            "--size-ratio",
            "400",
        ]);
        let args = parse_args(&raw).unwrap().unwrap();

        assert_eq!(args.config.num, 500);
        assert_eq!(args.config.value_size, 32);
        assert_eq!(args.config.seed, 9);
        assert_eq!(args.config.threads, 4);
        assert_eq!(args.config.batch_size, 16);
        assert_eq!(args.config.scan_length, 10);
        assert_eq!(args.memtable_megabytes, 8);
        assert_eq!(args.block_cache_megabytes, 0);
        assert_eq!(args.max_levels, 3);
        let CompactionOptions::SimpleLeveled(compaction) = args.engine_config().compaction else {
            panic!("应当是简单分层");
        };
        assert_eq!(compaction.level0_file_num_compaction_trigger, 4);
        assert_eq!(compaction.size_ratio_percent, 400);
        assert_eq!(args.target, "memtable");
        assert_eq!(
            args.workloads,
            vec![Workload::FillRandom, Workload::ReadMissing]
        );
    }

    // 缺值、非数字、不认识的负载、选项或被测对象，以及各项数值为 0 或线程数多于操作数，都被拒绝。
    #[test]
    fn bad_arguments_are_rejected() {
        assert!(parse_args(&strings(&["--num"])).is_err());
        assert!(parse_args(&strings(&["--num", "abc"])).is_err());
        assert!(parse_args(&strings(&["--num", "0"])).is_err());
        assert!(parse_args(&strings(&["--workloads", "fillrandom,nosuch"])).is_err());
        assert!(parse_args(&strings(&["--frobnicate", "1"])).is_err());
        assert!(parse_args(&strings(&["--target", "nosuch"])).is_err());
        assert!(parse_args(&strings(&["--threads", "0"])).is_err());
        assert!(parse_args(&strings(&["--batch-size", "0"])).is_err());
        assert!(parse_args(&strings(&["--num", "2", "--threads", "3"])).is_err());
        assert!(parse_args(&strings(&["--value-size", "0"])).is_err());
        assert!(parse_args(&strings(&["--scan-length", "0"])).is_err());
        assert!(parse_args(&strings(&["--memtable-mb", "0"])).is_err());
        assert!(parse_args(&strings(&["--max-levels", "0"])).is_err());
        assert!(parse_args(&strings(&["--compaction", "nosuch"])).is_err());
        assert!(parse_args(&strings(&["--level-multiplier", "1"])).is_err());
        assert!(parse_args(&strings(&["--num-tiers", "1"])).is_err());
        assert!(parse_args(&strings(&["--min-merge-width", "1"])).is_err());
        assert!(parse_args(&strings(&["--max-merge-width", "1"])).is_err());
        assert!(parse_args(&strings(&["--l0-trigger", "0"])).is_err());
    }

    // tiered 的选项：默认值是 RocksDB 的，num_tiers 默认 8；max-merge-width 为 0 表示不限。
    #[test]
    fn tiered_flags() {
        let args = parse_args(&strings(&["--compaction", "tiered"]))
            .unwrap()
            .unwrap();
        let CompactionOptions::Tiered(defaults) = args.engine_config().compaction else {
            panic!("应当是 tiered");
        };
        assert_eq!(defaults.num_tiers, 8);
        assert_eq!(defaults.max_size_amplification_percent, 200);
        assert_eq!(defaults.size_ratio, 1);
        assert_eq!(defaults.min_merge_width, 2);
        assert_eq!(defaults.max_merge_width, None);

        let raw = strings(&[
            "--compaction",
            "tiered",
            "--num-tiers",
            "16",
            "--max-size-amp",
            "300",
            "--tier-size-ratio",
            "10",
            "--min-merge-width",
            "3",
            "--max-merge-width",
            "6",
        ]);
        let args = parse_args(&raw).unwrap().unwrap();
        let CompactionOptions::Tiered(options) = args.engine_config().compaction else {
            panic!("应当是 tiered");
        };
        assert_eq!(options.num_tiers, 16);
        assert_eq!(options.max_size_amplification_percent, 300);
        assert_eq!(options.size_ratio, 10);
        assert_eq!(options.min_merge_width, 3);
        assert_eq!(options.max_merge_width, Some(6));
        assert_eq!(
            args.compaction_flags(),
            "--compaction tiered --num-tiers 16 --max-size-amp 300 --tier-size-ratio 10 --min-merge-width 3 --max-merge-width 6"
        );
    }

    // leveled 的选项：比例默认 10；基准大小默认取 memtable 上限 × L0 触发值，也可以直接给出。
    #[test]
    fn leveled_flags() {
        let raw = strings(&["--compaction", "leveled", "--memtable-mb", "4"]);
        let args = parse_args(&raw).unwrap().unwrap();
        let CompactionOptions::Leveled(defaults) = args.engine_config().compaction else {
            panic!("应当是 leveled");
        };
        assert_eq!(defaults.level0_file_num_compaction_trigger, 2);
        assert_eq!(defaults.level_size_multiplier, 10);
        assert_eq!(defaults.base_level_size_bytes, 8 * 1024 * 1024);

        let raw = strings(&[
            "--compaction",
            "leveled",
            "--l0-trigger",
            "4",
            "--level-multiplier",
            "5",
            "--base-level-mb",
            "32",
        ]);
        let args = parse_args(&raw).unwrap().unwrap();
        let CompactionOptions::Leveled(options) = args.engine_config().compaction else {
            panic!("应当是 leveled");
        };
        assert_eq!(options.level0_file_num_compaction_trigger, 4);
        assert_eq!(options.level_size_multiplier, 5);
        assert_eq!(options.base_level_size_bytes, 32 * 1024 * 1024);
        assert_eq!(
            args.compaction_flags(),
            "--compaction leveled --l0-trigger 4 --level-multiplier 5 --base-level-mb 32"
        );
    }

    // --help 不算错误，只是不执行负载。
    #[test]
    fn help_is_not_an_error() {
        assert!(parse_args(&strings(&["--help"])).unwrap().is_none());
    }
}
