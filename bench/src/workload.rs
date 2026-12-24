//! 负载：决定每一步操作哪个 key。
//!
//! 同一组参数加同一个种子，产生完全相同的操作序列，改动前后才能比较。

/// key 固定 16 字节，与 RocksDB `db_bench` 的默认值相同。
pub const KEY_SIZE: usize = 16;

/// 编号最多 15 位十进制数，乘 2 加 1 之后仍能放进 16 位。
pub const MAX_KEYS: u64 = 1_000_000_000_000_000;

/// SplitMix64 伪随机数发生器。
///
/// 自己写而不用 `rand`：算法固定在这里，种子相同序列就相同，
/// 不会因为依赖升级而变化。只用于生成负载。
pub struct Rng {
    state: u64,
}

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// `[0, bound)` 中的一个数。取模带来的偏差在这里可以忽略。
    pub fn below(&mut self, bound: u64) -> u64 {
        self.next_u64() % bound
    }
}

/// 把数字写成 16 位十进制、前面补 0。这样 key 的字节序与数字大小一致。
fn encode_key(number: u64) -> [u8; KEY_SIZE] {
    let mut key = [b'0'; KEY_SIZE];
    let mut rest = number;
    for slot in key.iter_mut().rev() {
        *slot = b'0' + (rest % 10) as u8;
        rest /= 10;
    }
    assert!(rest == 0, "key 编号超出 16 位十进制");
    key
}

/// 第 `index` 个会被写入的 key，占用偶数。
pub fn existing_key(index: u64) -> [u8; KEY_SIZE] {
    encode_key(index * 2)
}

/// 第 `index` 个永远不会被写入的 key，占用奇数。
///
/// 它夹在两个存在的 key 之间，落在数据的 key 范围之内。如果把不存在的
/// key 放在范围之外，引擎只凭每个文件的首末 key 就能排除，测不出
/// Bloom filter 的作用。
pub fn missing_key(index: u64) -> [u8; KEY_SIZE] {
    encode_key(index * 2 + 1)
}

/// 把 `num` 个存在的 key（编号 `0..num`）按编号均匀切成 `regions` 段，返回段与段之间的
/// 切分点：`regions - 1` 个，严格递增。第 i 个切分点是编号 `num * i / regions` 的 key，
/// 每段的 key 数相差不超过 1。`regions` 为 1 时没有切分点。
///
/// # Panics
///
/// `regions` 为 0，或者大于 `num`（有的段一个 key 都分不到，切分点会重复）。
pub fn split_keys(num: u64, regions: u64) -> Vec<Vec<u8>> {
    assert!(
        regions > 0 && regions <= num,
        "region 数必须在 1..=num 之间"
    );
    (1..regions)
        .map(|i| {
            let index = u128::from(num) * u128::from(i) / u128::from(regions);
            existing_key(index as u64).to_vec()
        })
        .collect()
}

/// `0..count` 的一个随机排列（Fisher–Yates）。
pub fn shuffled_indexes(count: u64, rng: &mut Rng) -> Vec<u64> {
    let mut indexes: Vec<u64> = (0..count).collect();
    for i in (1..indexes.len()).rev() {
        let j = rng.below(i as u64 + 1) as usize;
        indexes.swap(i, j);
    }
    indexes
}

/// 长度为 `size` 的 value，内容由种子决定。
pub fn make_value(size: usize, seed: u64) -> Vec<u8> {
    let mut rng = Rng::new(seed);
    let mut value = Vec::with_capacity(size);
    while value.len() < size {
        let word = rng.next_u64().to_le_bytes();
        let remaining = size - value.len();
        let take = remaining.min(word.len());
        value.extend_from_slice(&word[..take]);
    }
    value
}

/// 一种固定的操作序列。名字沿用 `db_bench`。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Workload {
    /// 按 key 从小到大写入 `num` 个不同的 key，每个恰好一次。
    /// 每次 flush 写出的文件 key 范围互不重叠，点查可以按范围排除其余的文件。
    FillSeq,
    /// 乱序写入 `num` 个不同的 key，每个恰好一次。
    FillRandom,
    /// `num` 次写入，每次随机挑一个已有的 key 覆盖。
    Overwrite,
    /// `num` 次点查，每次随机挑一个已有的 key。
    ReadRandom,
    /// `num` 次点查，每次随机挑一个不存在、但落在 key 范围内的 key。
    ReadMissing,
    /// 范围扫描：每次随机挑一个已有的 key 作起点，按顺序读若干条。
    /// 扫描的次数是 `num` 除以每次读的条数，所以读到的记录总数与 `num` 相当。
    SeekRandom,
    /// 把磁盘上的全部 SST 合并成一层，只做一次，在一个线程里做。
    /// 名字沿用 RocksDB 的 `db_bench`。被测对象没有 compaction 时什么也不做。
    Compact,
    /// `num` 次点查，key 按热点集合挑：编号最小的一段 key 是热点，大部分请求落在
    /// 这一段里，见 [`HotSpot`]。热点连续，所以按 key 切分的 region 里只有前几个是热的。
    ReadHot,
    /// `num` 次写入，key 按热点集合挑：大部分写入落在编号最小的一段 key 里，
    /// 集中压向少数热点 region，用来对比静态平分 memtable 与全局额度的写放大差异。
    WriteHot,
    /// 什么也不做，主线程等 `--idle-secs` 秒。用来看没有请求时后台线程花多少 CPU、
    /// 有多少个线程。没有操作，吞吐与延迟不适用。
    Idle,
}

impl Workload {
    /// 全部负载，命令行上的名字从这里查。
    pub const ALL: [Workload; 10] = [
        Workload::FillSeq,
        Workload::FillRandom,
        Workload::Overwrite,
        Workload::ReadRandom,
        Workload::ReadMissing,
        Workload::SeekRandom,
        Workload::Compact,
        Workload::ReadHot,
        Workload::WriteHot,
        Workload::Idle,
    ];

    /// 不指定 `--workloads` 时依次执行的负载。不含 `fillseq`：它与 `fillrandom`
    /// 写的是同一批 key，两个都执行时后一个相当于覆盖写。也不含 `compact`：
    /// 默认的这组负载用来和之前的记录对比，加进 compaction 会改变后面每段的数字。
    /// `readhot` 与 `idle` 是为多 region 的对比加的（R02），同样不在默认列表里。
    pub const DEFAULT: [Workload; 5] = [
        Workload::FillRandom,
        Workload::Overwrite,
        Workload::ReadRandom,
        Workload::ReadMissing,
        Workload::SeekRandom,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Workload::FillSeq => "fillseq",
            Workload::FillRandom => "fillrandom",
            Workload::Overwrite => "overwrite",
            Workload::ReadRandom => "readrandom",
            Workload::ReadMissing => "readmissing",
            Workload::SeekRandom => "seekrandom",
            Workload::Compact => "compact",
            Workload::ReadHot => "readhot",
            Workload::WriteHot => "writehot",
            Workload::Idle => "idle",
        }
    }

    pub fn parse(name: &str) -> Option<Workload> {
        Workload::ALL
            .into_iter()
            .find(|workload| workload.name() == name)
    }

    /// 每种负载用自己的随机序列，结果不随负载的排列顺序变化。
    pub fn seed_offset(self) -> u64 {
        match self {
            Workload::FillRandom => 1,
            Workload::Overwrite => 2,
            Workload::ReadRandom => 3,
            Workload::ReadMissing => 4,
            Workload::SeekRandom => 5,
            Workload::FillSeq => 6,
            Workload::Compact => 7,
            Workload::ReadHot => 8,
            Workload::Idle => 9,
            Workload::WriteHot => 10,
        }
    }
}

/// 热点集合（YCSB 的 hotspot 分布）：编号最小的 `keys` 个 key 是热点，每次挑 key 时
/// 有 `op_percent`% 的概率在热点里均匀地挑，其余时候在剩下的 key 里均匀地挑。
///
/// 热点放在编号的开头、连续一段，是为了让它落进少数几个 region（region 按编号连续切）；
/// 散在各处的热点（如 YCSB 默认的 scrambled Zipfian）会让每个 region 分到的差不多，
/// 看不出共享块缓存的好处。热点内部均匀、边界清楚，热数据有多大可以直接算出来与缓存比。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HotSpot {
    /// 一共有几个存在的 key（`--num`），编号 `0..key_count`。
    pub key_count: u64,
    /// 热点有几个 key：编号 `0..keys`。至少 1 个，至多 `key_count` 个。
    pub keys: u64,
    /// 落在热点里的请求占百分之几，0 到 100。
    pub op_percent: u64,
}

impl HotSpot {
    /// 热点占 `key_percent`% 的 key（向下取整，但至少 1 个），`op_percent`% 的请求落在热点里。
    ///
    /// # Panics
    ///
    /// `key_count` 为 0，`key_percent` 不在 1..=100，或 `op_percent` 大于 100。
    pub fn new(key_count: u64, key_percent: u64, op_percent: u64) -> Self {
        assert!(key_count > 0, "至少要有一个 key");
        assert!(
            (1..=100).contains(&key_percent),
            "热点占的百分比必须在 1..=100 之间"
        );
        assert!(op_percent <= 100, "请求的百分比不能超过 100");
        let keys = u128::from(key_count) * u128::from(key_percent) / 100;
        let keys = (keys as u64).max(1);
        Self {
            key_count,
            keys,
            op_percent,
        }
    }

    /// 按热点集合挑一个存在的 key 的编号，在 `0..key_count` 之内。
    ///
    /// 先用 `rng.below(100)` 决定这次落不落在热点里（小于 `op_percent` 就落在热点里），
    /// 再在对应的那一段里均匀地挑。热点占满全部 key 时（`keys == key_count`），
    /// 剩下的一段是空的，不掷这一次，直接在全部 key 里挑。
    pub fn pick(&self, rng: &mut Rng) -> u64 {
        if self.key_count == self.keys {
            return rng.below(self.key_count);
        }
        if rng.below(100) < self.op_percent {
            return rng.below(self.keys);
        }
        self.keys + rng.below(self.key_count - self.keys)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // 切成一段时没有切分点；切成四段时切在编号 2、5、7，即 num * i / regions 处。
    #[test]
    fn split_keys_cut_at_even_positions() {
        assert!(split_keys(10, 1).is_empty());

        let keys = split_keys(10, 4);

        let expected: Vec<Vec<u8>> = [2, 5, 7]
            .into_iter()
            .map(|index| existing_key(index).to_vec())
            .collect();
        assert_eq!(keys, expected);
    }

    // 每段的 key 数相差不超过 1；region 数等于 key 数时每段恰好一个 key。
    #[test]
    fn split_keys_give_every_region_a_fair_share() {
        for (num, regions) in [(1000, 7), (5, 5), (100_000, 64)] {
            let keys = split_keys(num, regions);
            assert_eq!(keys.len() as u64, regions - 1);

            let mut counts = vec![0u64; regions as usize];
            for index in 0..num {
                let key = existing_key(index);
                // 落在第几段：有几个切分点不大于它。
                let region = keys
                    .iter()
                    .filter(|split| split.as_slice() <= &key[..])
                    .count();
                counts[region] += 1;
            }
            let smallest = counts.iter().min().unwrap();
            let largest = counts.iter().max().unwrap();
            assert!(
                largest - smallest <= 1,
                "num {num}，regions {regions}：{counts:?}"
            );
        }
    }

    // region 数为 0 或者比 key 还多，是调用方的错误。
    #[test]
    #[should_panic]
    fn split_keys_reject_zero_regions() {
        split_keys(10, 0);
    }

    // region 数比 key 还多时，有的段分不到 key。
    #[test]
    #[should_panic]
    fn split_keys_reject_more_regions_than_keys() {
        split_keys(3, 4);
    }

    // 种子相同则序列相同，种子不同则序列不同。
    #[test]
    fn rng_is_reproducible() {
        let mut first = Rng::new(42);
        let mut second = Rng::new(42);
        let mut other_seed = Rng::new(43);

        let from_first: Vec<u64> = (0..5).map(|_| first.next_u64()).collect();
        let from_second: Vec<u64> = (0..5).map(|_| second.next_u64()).collect();
        let from_other: Vec<u64> = (0..5).map(|_| other_seed.next_u64()).collect();

        assert_eq!(from_first, from_second);
        assert_ne!(from_first, from_other);
    }

    // 输出与 SplitMix64 参考实现一致，确认算法没有写错。
    #[test]
    fn rng_matches_splitmix64_reference() {
        // SplitMix64 在种子 0 下的前三个输出，来自算法作者的参考实现。
        let mut rng = Rng::new(0);
        assert_eq!(rng.next_u64(), 0xE220_A839_7B1D_CDAF);
        assert_eq!(rng.next_u64(), 0x6E78_9E6A_A1B9_65F4);
        assert_eq!(rng.next_u64(), 0x06C4_5D18_8009_454F);
    }

    // key 固定 16 字节，字节序与编号的大小顺序一致。
    #[test]
    fn keys_are_fixed_width_and_ordered_like_numbers() {
        assert_eq!(&existing_key(0), b"0000000000000000");
        assert_eq!(&existing_key(5), b"0000000000000010");
        assert_eq!(&missing_key(5), b"0000000000000011");
        assert!(existing_key(9) < existing_key(10));
        assert!(existing_key(99) < existing_key(100));
    }

    // 每个不存在的 key 都夹在两个相邻的存在的 key 之间。
    #[test]
    fn missing_keys_sit_between_existing_keys() {
        for index in 0..100 {
            assert!(existing_key(index) < missing_key(index));
            assert!(missing_key(index) < existing_key(index + 1));
        }
    }

    // 允许的最大编号仍能写进 16 位十进制。
    #[test]
    fn largest_allowed_key_fits() {
        let last = MAX_KEYS - 1;
        assert_eq!(&missing_key(last), b"1999999999999999");
    }

    // 打乱后的序列确实变了顺序，但每个编号仍恰好出现一次。
    #[test]
    fn shuffle_is_a_permutation() {
        let mut rng = Rng::new(7);
        let shuffled = shuffled_indexes(1000, &mut rng);

        let in_order: Vec<u64> = (0..1000).collect();
        assert_ne!(shuffled, in_order);

        let mut sorted = shuffled.clone();
        sorted.sort_unstable();
        assert_eq!(sorted, in_order);
    }

    // value 的长度符合要求，内容只由种子决定。
    #[test]
    fn value_has_requested_size_and_depends_on_seed() {
        assert_eq!(make_value(100, 1).len(), 100);
        assert_eq!(make_value(0, 1).len(), 0);
        assert_eq!(make_value(100, 1), make_value(100, 1));
        assert_ne!(make_value(100, 1), make_value(100, 2));
    }

    // 每种负载的名字都能解析回它自己，不认识的名字解析失败。
    #[test]
    fn workload_names_round_trip() {
        for workload in Workload::ALL {
            assert_eq!(Workload::parse(workload.name()), Some(workload));
        }
        assert_eq!(Workload::parse("nosuch"), None);
    }

    // 默认执行的负载都在全部负载里，只少了 fillseq 与 compact。
    #[test]
    fn default_workloads_are_all_but_fillseq_and_compact() {
        for workload in Workload::DEFAULT {
            assert!(Workload::ALL.contains(&workload));
        }
        assert!(!Workload::DEFAULT.contains(&Workload::FillSeq));
        assert!(!Workload::DEFAULT.contains(&Workload::Compact));
        assert_eq!(Workload::DEFAULT.len() + 5, Workload::ALL.len());
        assert!(!Workload::DEFAULT.contains(&Workload::ReadHot));
        assert!(!Workload::DEFAULT.contains(&Workload::WriteHot));
        assert!(!Workload::DEFAULT.contains(&Workload::Idle));
    }

    // ---- 热点集合 ----

    // 热点的 key 数按百分比向下取整，至少 1 个；百分之百时就是全部 key。
    #[test]
    fn hot_spot_size_follows_percent() {
        assert_eq!(HotSpot::new(1000, 10, 90).keys, 100);
        assert_eq!(HotSpot::new(1005, 10, 90).keys, 100);
        assert_eq!(HotSpot::new(5, 10, 90).keys, 1);
        assert_eq!(HotSpot::new(1000, 100, 90).keys, 1000);
        assert_eq!(HotSpot::new(MAX_KEYS, 50, 90).keys, MAX_KEYS / 2);
    }

    #[test]
    #[should_panic(expected = "1..=100")]
    fn hot_spot_rejects_zero_percent() {
        HotSpot::new(1000, 0, 90);
    }

    #[test]
    #[should_panic(expected = "不能超过 100")]
    fn hot_spot_rejects_op_percent_over_100() {
        HotSpot::new(1000, 10, 101);
    }

    /// 用固定的种子挑 `draws` 次，返回落在热点里的次数；顺带检查每个编号都在范围之内。
    fn count_hot_picks(spot: &HotSpot, draws: u64) -> u64 {
        let mut rng = Rng::new(7);
        let mut hot = 0;
        for _ in 0..draws {
            let index = spot.pick(&mut rng);
            assert!(index < spot.key_count, "编号 {index} 超出了 key 的范围");
            if index < spot.keys {
                hot += 1;
            }
        }
        hot
    }

    // 九成请求落在一成的 key 上：落在热点里的比例接近 90%，其余的落在热点之外。
    #[test]
    fn hot_spot_sends_most_picks_to_hot_keys() {
        let spot = HotSpot::new(10_000, 10, 90);
        let draws = 100_000;

        let hot = count_hot_picks(&spot, draws);

        let hot_percent = hot as f64 * 100.0 / draws as f64;
        assert!(
            (89.0..91.0).contains(&hot_percent),
            "落在热点里的比例是 {hot_percent}%"
        );
    }

    // 热点内外各自是均匀的：把热点与其余的 key 各分成两半，每半分到的次数差不多。
    #[test]
    fn hot_spot_is_uniform_inside_and_outside() {
        let spot = HotSpot::new(10_000, 10, 50);
        let mut rng = Rng::new(11);
        let mut halves = [0u64; 4];
        for _ in 0..100_000 {
            let index = spot.pick(&mut rng);
            let half = if index < spot.keys {
                usize::from(index >= spot.keys / 2)
            } else {
                2 + usize::from(index - spot.keys >= (spot.key_count - spot.keys) / 2)
            };
            halves[half] += 1;
        }
        // 每半约 25000 次。
        for count in halves {
            assert!((24_000..26_000).contains(&count), "各半的次数：{halves:?}");
        }
    }

    // 两个极端：0% 的请求时一次也不落在热点里，100% 时每次都落在热点里。
    #[test]
    fn hot_spot_extremes_of_op_percent() {
        assert_eq!(count_hot_picks(&HotSpot::new(1000, 10, 0), 10_000), 0);
        assert_eq!(
            count_hot_picks(&HotSpot::new(1000, 10, 100), 10_000),
            10_000
        );
    }

    // 热点占满全部 key：剩下的一段是空的，不能去那里挑，每次都落在热点里。
    #[test]
    fn hot_spot_covering_all_keys_always_picks_hot() {
        assert_eq!(count_hot_picks(&HotSpot::new(1000, 100, 0), 10_000), 10_000);
        assert_eq!(count_hot_picks(&HotSpot::new(1, 50, 90), 1000), 1000);
    }

    // 同样的种子挑出同样的序列，结果可以复现。
    #[test]
    fn hot_spot_picks_are_reproducible() {
        let spot = HotSpot::new(1000, 10, 90);
        let mut first = Rng::new(3);
        let mut second = Rng::new(3);
        for _ in 0..1000 {
            assert_eq!(spot.pick(&mut first), spot.pick(&mut second));
        }
    }
}
