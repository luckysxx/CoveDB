//! 多个 region 共用一组固定数量的后台线程。有活时提交一条通知，空闲的 worker
//! 从队首取一条，调用这个 region 的回调。回调根据 region 当时的状态决定要做哪些事。
//!
//! 以 flush 为例，同一个 region 连续冻结三张 memtable，只要第一条通知还在排队，
//! worker 醒来检查一次就可以看到三张表。如果它已经检查过冻结列表，正准备返回，
//! 这时又冻结了一张，就得允许写入线程再提交一条通知，否则这张表会错过这次唤醒。
//!
//! [`WorkQueue`] 的锁保护所有 worker 共用的队列，[`RegionTaskRegistration`] 的锁只保护
//! 一个 region 的一种任务。worker 取走通知就释放队列锁，登记开工后也释放任务锁，
//! 再调用回调。当前用假任务验证调度，真实 flush 回调也用同一条执行路径验证。

use std::collections::VecDeque;
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TaskOutcome {
    Done,
    /// 本次执行已取得进展且还有后续工作，立刻排回就绪队尾让其他 region 先跑。
    Reschedule,
    Retry,
    Stop,
}

/// 回调结束后调度器要做的下一次排队动作。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NextSchedule {
    None,
    Immediate,
    Delayed(Duration),
}

/// 重试延迟的上限是初始间隔的这么多倍。
const MAX_RETRY_MULTIPLIER: u32 = 32;

/// 下一次重试前等多久：第一次失败（`previous` 为零）等 `initial`，之后每次翻倍，
/// 最多等 `initial` 的 [`MAX_RETRY_MULTIPLIER`] 倍。乘法饱和，配置很大时不会 panic。
fn retry_delay(previous: Duration, initial: Duration) -> Duration {
    if previous.is_zero() {
        return initial;
    }
    let cap = initial.saturating_mul(MAX_RETRY_MULTIPLIER);
    previous.saturating_mul(2).min(cap)
}

/// 一个 region 的一种后台任务从接收通知到回调结束的状态。
#[derive(Default)]
struct RegionTaskState {
    /// 关闭方置为 true 后永久生效。已经排队的通知出队时也要检查它。
    stopped: bool,
    /// 从提交方登记一条通知起，到 worker 取走它并调用 `try_start` 为止为 true。
    /// 提交方先登记再推入队列，这段间隙里其他提交者也能看到已经有人负责这次通知。
    queued: bool,
    /// 已登记开工、尚未调用 `finish` 的次数。一个 worker 执行期间，新通知可能
    /// 被另一个 worker 取走，因此同一个任务的在途数可以大于一。
    running: usize,
    last_delay: Duration,
}

impl RegionTaskState {
    /// 在登记锁内处理一次回调的结果，返回下一次如何排队。
    ///
    /// - `Done`：清掉退避，下次失败从初始间隔重新算。
    /// - `Reschedule`：清掉退避；未停止且尚无通知排队时登记 `queued` 并立刻排回队尾。
    /// - `Stop`：永久停止，之后的通知与重试都不再开工。
    /// - `Retry`：已停止或已有通知在排队时不再登记（排队的那条会负责下一次执行）；
    ///   否则算出新的延迟、登记 `queued` 并返回它。
    ///
    /// 这里只改状态，调用方持有登记锁并负责实际入队，因此不用起线程就能测试。
    fn after_run(&mut self, outcome: TaskOutcome, initial: Duration) -> NextSchedule {
        match outcome {
            TaskOutcome::Done => {
                self.last_delay = Duration::ZERO;
                NextSchedule::None
            }
            TaskOutcome::Reschedule => {
                self.last_delay = Duration::ZERO;
                if self.stopped || self.queued {
                    return NextSchedule::None;
                }
                self.queued = true;
                NextSchedule::Immediate
            }
            TaskOutcome::Stop => {
                self.stopped = true;
                NextSchedule::None
            }
            TaskOutcome::Retry => {
                if self.stopped || self.queued {
                    return NextSchedule::None;
                }
                let delay = retry_delay(self.last_delay, initial);
                self.last_delay = delay;
                self.queued = true;
                NextSchedule::Delayed(delay)
            }
        }
    }
}

/// 一个 region 的一种后台任务只登记一次。每条通知都引用同一份登记，以便去重和等待在途回调。
pub(crate) struct RegionTaskRegistration {
    /// 停止检查和登记开工共用这把锁。关闭方看到的在途数包含所有已获准开工的回调。
    state: Mutex<RegionTaskState>,
    /// 关闭方在这里等 `running == 0`，最后一个回调结束时唤醒所有等待者。
    idle: Condvar,
    /// 每次获准开工时调用。多个 worker 可能同时调用它，需要串行的操作由回调自己保护。
    run: Box<dyn Fn() -> TaskOutcome + Send + Sync>,
    retry_interval: Duration,
}

impl RegionTaskRegistration {
    #[cfg(test)]
    pub(crate) fn new(run: impl Fn() + Send + Sync + 'static) -> Self {
        Self::with_retry(Duration::from_millis(50), move || {
            run();
            TaskOutcome::Done
        })
    }

    pub(crate) fn with_retry(
        retry_interval: Duration,
        run: impl Fn() -> TaskOutcome + Send + Sync + 'static,
    ) -> Self {
        Self {
            retry_interval,
            state: Mutex::default(),
            idle: Condvar::new(),
            run: Box::new(run),
        }
    }

    /// 为提交方登记一条通知。返回 true 表示由本次调用负责入队。
    /// 已停止或已有通知待取时返回 false。已有回调在执行时，仍可以登记下一条通知。
    fn mark_queued(&self) -> bool {
        let mut state = self.state.lock().unwrap();
        if state.queued || state.stopped {
            return false;
        }
        state.queued = true;
        true
    }

    /// worker 取走通知后调用，结束这条通知的排队登记。若任务已停止，就丢弃通知。
    /// 返回 true 表示本次开工已计入 `running`，worker 执行回调后须调用 [`Self::finish`]。
    fn try_start(&self) -> bool {
        let mut state = self.state.lock().unwrap();
        state.queued = false;
        if state.stopped {
            return false;
        }
        state.running += 1;
        true
    }

    /// 注销一次已获准的开工。最后一个回调退出时，所有等待此任务停止的线程都可以返回。
    fn finish(&self) {
        let mut state = self.state.lock().unwrap();
        state.running -= 1;
        if state.running == 0 {
            self.idle.notify_all();
        }
    }

    /// 永久停止这个 region 的这一类任务，等所有已获准开工的回调退出后返回。
    /// 队列里可以留着旧通知，worker 取到时会检查停止标记。应由回调之外的线程
    /// 调用，否则这个回调要等自己退出才能返回。
    pub(crate) fn stop_and_wait(&self) {
        let mut state = self.state.lock().unwrap();
        state.stopped = true;

        while state.running > 0 {
            state = self.idle.wait(state).unwrap();
        }
    }
}

#[derive(Default)]
struct QueueState {
    /// 按提交顺序存放已入队的通知。每条通知持有任务的一份引用，直到 worker 取走它。
    ready: VecDeque<Arc<RegionTaskRegistration>>,
    /// 整个线程池正在关闭。worker 仍会取完队列里剩下的通知，队列空了才退出。
    closed: bool,
    delayed: Vec<(Instant, std::sync::Weak<RegionTaskRegistration>)>,
}

#[derive(Default)]
struct WorkQueue {
    state: Mutex<QueueState>,
    /// worker 在队列空且仍开放时睡在这里。入队唤醒一个，关池时唤醒全部。
    work_available: Condvar,
}

impl WorkQueue {
    /// 与普通通知共用 queued 登记；先在任务锁内决定是否排队，再在队列锁内入队。
    fn complete(&self, task: &Arc<RegionTaskRegistration>, outcome: TaskOutcome) {
        let schedule = {
            let mut state = task.state.lock().unwrap();
            state.after_run(outcome, task.retry_interval)
        };
        match schedule {
            NextSchedule::None => {}
            NextSchedule::Immediate => {
                let mut queue = self.state.lock().unwrap();
                if !queue.closed {
                    queue.ready.push_back(Arc::clone(task));
                    self.work_available.notify_one();
                }
            }
            NextSchedule::Delayed(delay) => {
                let mut queue = self.state.lock().unwrap();
                if !queue.closed {
                    queue
                        .delayed
                        .push((Instant::now() + delay, Arc::downgrade(task)));
                    self.work_available.notify_all();
                }
            }
        }
    }

    /// 等到有通知时返回队首任务，队列已关闭且已取空时返回 `None`。
    fn next(&self) -> Option<Arc<RegionTaskRegistration>> {
        let mut state = self.state.lock().unwrap();
        loop {
            // 到期的重试也要能在其他 region 持续提交时得到执行。
            let earliest = state
                .delayed
                .iter()
                .enumerate()
                .min_by_key(|(_, (at, _))| *at)
                .map(|(index, (at, _))| (index, *at));
            if let Some((index, at)) = earliest
                && at <= Instant::now()
                && !state.closed
            {
                if let Some(task) = state.delayed.swap_remove(index).1.upgrade() {
                    return Some(task);
                }
                continue;
            }
            if let Some(task) = state.ready.pop_front() {
                return Some(task);
            }
            if state.closed {
                return None;
            }
            state = if let Some((_, at)) = earliest {
                self.work_available
                    .wait_timeout(state, at.saturating_duration_since(Instant::now()))
                    .unwrap()
                    .0
            } else {
                self.work_available.wait(state).unwrap()
            };
        }
    }
}

// TODO(STO-49): flush 与 compaction 两个池目前都需要 region 登记与去重，先共用 Scheduler；
// 出现不需要 region 登记的后台任务时再抽出通用 WorkerPool。
/// 拥有队列和 worker 的线程池。释放时关闭队列，再逐个等待线程退出。
pub(crate) struct Scheduler {
    queue: Arc<WorkQueue>,
    workers: Vec<JoinHandle<()>>,
}

impl Scheduler {
    /// 启动 `worker_count` 个线程，数量必须大于零；线程命名为 `{name_prefix}-{index}`。
    /// 创建线程失败时回收已启动的线程，返回 I/O 错误。
    pub(crate) fn new(name_prefix: &str, worker_count: usize) -> io::Result<Self> {
        assert!(worker_count > 0, "调度器至少需要一个线程");
        let mut scheduler = Self {
            queue: Arc::default(),
            workers: Vec::with_capacity(worker_count),
        };
        for index in 0..worker_count {
            let queue = Arc::clone(&scheduler.queue);
            // 中途起线程失败时，scheduler 的 Drop 会叫醒并回收已启动的线程。
            let worker = thread::Builder::new()
                .name(format!("{name_prefix}-{index}"))
                .spawn(move || worker_loop(&queue))?;
            scheduler.workers.push(worker);
        }
        Ok(scheduler)
    }

    /// 入队成功返回 true。通知已在队列里或 region 已停时返回 false。
    pub(crate) fn submit(&self, task: &Arc<RegionTaskRegistration>) -> bool {
        if !task.mark_queued() {
            return false;
        }
        // 先登记 region，再推入队列。若中间停止了 region，worker 会丢掉这条通知。
        let mut state = self.queue.state.lock().unwrap();
        state.ready.push_back(Arc::clone(task));
        self.queue.work_available.notify_one();
        true
    }
}

impl Drop for Scheduler {
    fn drop(&mut self) {
        // 不再接活。worker 做完队列里已接下的任务后退出。
        self.queue.state.lock().unwrap().closed = true;
        self.queue.work_available.notify_all();
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}

/// 每个 worker 的入口。依次取通知、登记开工、执行回调和注销在途计数，直到队列关闭并取空。
fn worker_loop(queue: &WorkQueue) {
    while let Some(task) = queue.next() {
        if task.try_start() {
            // 回调在锁外运行。即使 panic，也把在途数减回去，让 worker 继续取活。
            if let Ok(outcome) = catch_unwind(AssertUnwindSafe(|| (task.run)())) {
                queue.complete(&task, outcome);
            }
            task.finish();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::{DEADLINE, run_with_deadline, wait_until};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc::{self, Receiver, Sender};

    // 每份共享资源按自己的配置启动 flush 与 compaction worker，默认各启动一个。
    #[test]
    fn pools_use_configured_worker_counts() {
        use crate::resources::{SharedOptions, SharedResources};
        use std::num::NonZeroUsize;

        let defaults = SharedResources::new(SharedOptions::default());
        assert_eq!(defaults.flush_pool().unwrap().workers.len(), 1);
        assert_eq!(defaults.compaction_pool().unwrap().workers.len(), 1);

        for count in [2, 3] {
            let resources = SharedResources::new(SharedOptions {
                flush_workers: NonZeroUsize::new(count).unwrap(),
                compaction_workers: NonZeroUsize::new(count).unwrap(),
                ..SharedOptions::default()
            });
            assert_eq!(resources.flush_pool().unwrap().workers.len(), count);
            assert_eq!(resources.compaction_pool().unwrap().workers.len(), count);
        }
    }

    // 首次以初始间隔重试，后续延迟逐倍增长并封顶。
    #[test]
    fn r02_retry_delay() {
        let initial = Duration::from_millis(50);
        let mut previous = Duration::ZERO;
        for expected in [50, 100, 200, 400, 800, 1600, 1600] {
            previous = retry_delay(previous, initial);
            assert_eq!(previous, Duration::from_millis(expected));
        }
    }

    // 重复失败只登记一次，成功与重排清除退避，停止后不再重排或重试。
    #[test]
    fn r02_retry_registration() {
        let initial = Duration::from_millis(50);
        let mut state = RegionTaskState::default();
        assert_eq!(
            state.after_run(TaskOutcome::Retry, initial),
            NextSchedule::Delayed(initial)
        );
        assert!(state.queued);
        assert_eq!(
            state.after_run(TaskOutcome::Retry, initial),
            NextSchedule::None
        );
        state.queued = false;
        assert_eq!(
            state.after_run(TaskOutcome::Retry, initial),
            NextSchedule::Delayed(initial * 2)
        );
        state.queued = false;
        assert_eq!(
            state.after_run(TaskOutcome::Reschedule, initial),
            NextSchedule::Immediate
        );
        assert!(state.queued);
        assert_eq!(state.last_delay, Duration::ZERO);
        // 已有通知排队时不再重复排入队尾。
        assert_eq!(
            state.after_run(TaskOutcome::Reschedule, initial),
            NextSchedule::None
        );
        state.queued = false;
        assert_eq!(
            state.after_run(TaskOutcome::Done, initial),
            NextSchedule::None
        );
        assert_eq!(state.last_delay, Duration::ZERO);
        assert_eq!(
            state.after_run(TaskOutcome::Stop, initial),
            NextSchedule::None
        );
        assert!(state.stopped);
        assert_eq!(
            state.after_run(TaskOutcome::Reschedule, initial),
            NextSchedule::None
        );
        assert_eq!(
            state.after_run(TaskOutcome::Retry, initial),
            NextSchedule::None
        );
    }

    // A 返回 Reschedule 时排回队尾，已排队的 B 能在 A 的下一次执行前插队运行。
    #[test]
    fn reschedule_requeues_to_back_for_round_robin() {
        run_with_deadline("时间片轮转排回队尾", || {
            let scheduler = Scheduler::new("test", 1).unwrap();
            let order = Arc::new(Mutex::new(Vec::new()));
            let (first_started_tx, first_started_rx) = mpsc::channel();
            let (release_first_tx, release_first_rx) = mpsc::channel();
            let release_first_rx = Mutex::new(release_first_rx);
            let a_calls = Arc::new(AtomicUsize::new(0));
            let a = Arc::new(RegionTaskRegistration::with_retry(
                Duration::from_millis(50),
                {
                    let order = Arc::clone(&order);
                    let a_calls = Arc::clone(&a_calls);
                    move || {
                        let call = a_calls.fetch_add(1, Ordering::Relaxed);
                        order.lock().unwrap().push("A");
                        if call == 0 {
                            first_started_tx.send(()).unwrap();
                            release_first_rx
                                .lock()
                                .unwrap()
                                .recv_timeout(DEADLINE)
                                .unwrap();
                        }
                        if call < 2 {
                            TaskOutcome::Reschedule
                        } else {
                            TaskOutcome::Done
                        }
                    }
                },
            ));
            let b = Arc::new(RegionTaskRegistration::new({
                let order = Arc::clone(&order);
                move || order.lock().unwrap().push("B")
            }));

            assert!(scheduler.submit(&a));
            first_started_rx.recv_timeout(DEADLINE).unwrap();
            // A 正在执行第 1 步时把 B 放入队列；A 完成后排到 B 后面。
            assert!(scheduler.submit(&b));
            release_first_tx.send(()).unwrap();

            assert!(wait_until(|| order.lock().unwrap().len() == 4));
            assert_eq!(*order.lock().unwrap(), vec!["A", "B", "A", "A"]);
        });
    }

    // A 的重试尚未到期时，单个 worker 就能执行 B；停止 A 后旧通知不能重新开工。
    #[test]
    fn r02_retry_releases_worker() {
        let scheduler = Scheduler::new("test", 1).unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&calls);
        let a = Arc::new(RegionTaskRegistration::with_retry(
            DEADLINE * 2,
            move || {
                counter.fetch_add(1, Ordering::Relaxed);
                TaskOutcome::Retry
            },
        ));
        assert!(scheduler.submit(&a));
        assert!(wait_until(
            || a.state.lock().unwrap().last_delay > Duration::ZERO
        ));
        let (tx, rx) = mpsc::channel();
        let b = Arc::new(RegionTaskRegistration::new(move || tx.send(()).unwrap()));
        assert!(scheduler.submit(&b));
        rx.recv_timeout(DEADLINE).unwrap();
        a.stop_and_wait();
        assert!(!scheduler.submit(&a));
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    /// 假任务先发出已开工信号，再等测试允许它结束。
    fn gated_task() -> (Arc<RegionTaskRegistration>, Receiver<()>, Sender<()>) {
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let release_rx = Mutex::new(release_rx);
        let task = Arc::new(RegionTaskRegistration::new(move || {
            started_tx.send(()).unwrap();
            release_rx.lock().unwrap().recv_timeout(DEADLINE).unwrap();
        }));
        (task, started_rx, release_tx)
    }

    // 空队列里的 worker 收到通知后会取活；关闭时也能被叫醒并退出。
    #[test]
    fn worker_wakes_for_work_and_exits_when_idle() {
        run_with_deadline("唤醒并关闭调度器", || {
            let scheduler = Scheduler::new("test", 1).unwrap();
            let (done_tx, done_rx) = mpsc::channel();
            let task = Arc::new(RegionTaskRegistration::new(move || {
                done_tx.send(()).unwrap()
            }));
            assert!(scheduler.submit(&task));
            done_rx.recv_timeout(DEADLINE).unwrap();
            drop(scheduler);
        });
    }

    // 同一个 region 已在队列里时，多次提交只执行一次。
    #[test]
    fn queued_notifications_are_coalesced() {
        run_with_deadline("合并重复通知", || {
            let scheduler = Scheduler::new("test", 1).unwrap();
            let (blocker, started, release) = gated_task();
            assert!(scheduler.submit(&blocker));
            started.recv_timeout(DEADLINE).unwrap();

            let (done_tx, done_rx) = mpsc::channel();
            let task = Arc::new(RegionTaskRegistration::new(move || {
                done_tx.send(()).unwrap()
            }));
            assert!(scheduler.submit(&task));
            for _ in 0..3 {
                assert!(!scheduler.submit(&task));
            }

            release.send(()).unwrap();
            drop(scheduler);
            assert_eq!(done_rx.try_iter().count(), 1);
        });
    }

    // worker 执行期间可以留下下一条通知，第二条通知之后仍可去重。
    #[test]
    fn running_task_can_be_notified_again() {
        run_with_deadline("执行中再次通知", || {
            let scheduler = Scheduler::new("test", 1).unwrap();
            let (task, started, release) = gated_task();
            assert!(scheduler.submit(&task));
            started.recv_timeout(DEADLINE).unwrap();
            {
                let state = task.state.lock().unwrap();
                assert!(!state.queued);
                assert_eq!(state.running, 1);
            }
            assert!(scheduler.submit(&task));
            assert!(!scheduler.submit(&task));

            release.send(()).unwrap();
            started.recv_timeout(DEADLINE).unwrap();
            release.send(()).unwrap();
        });
    }

    // 停止会拒绝新通知，并让队列里尚未开工的旧通知失效。
    #[test]
    fn stopped_task_skips_a_queued_notification() {
        run_with_deadline("跳过已停止的任务", || {
            let scheduler = Scheduler::new("test", 1).unwrap();
            let (blocker, started, release) = gated_task();
            assert!(scheduler.submit(&blocker));
            started.recv_timeout(DEADLINE).unwrap();

            let (done_tx, done_rx) = mpsc::channel();
            let task = Arc::new(RegionTaskRegistration::new(move || {
                done_tx.send(()).unwrap()
            }));
            assert!(scheduler.submit(&task));
            task.stop_and_wait();
            assert!(!scheduler.submit(&task));

            release.send(()).unwrap();
            drop(scheduler);
            assert_eq!(done_rx.try_iter().count(), 0);
            assert!(!task.state.lock().unwrap().queued);
            assert!(!task.mark_queued());
        });
    }

    // 停止会等在途任务结束，多个等待者都能返回。
    #[test]
    fn stop_waits_for_running_task_and_wakes_all_waiters() {
        run_with_deadline("等待在途任务归零", || {
            let scheduler = Scheduler::new("test", 1).unwrap();
            let (task, started, release) = gated_task();
            assert!(scheduler.submit(&task));
            started.recv_timeout(DEADLINE).unwrap();

            let (stopped_tx, stopped_rx) = mpsc::channel();
            let mut stoppers = Vec::new();
            for _ in 0..2 {
                let task = Arc::clone(&task);
                let stopped_tx = stopped_tx.clone();
                stoppers.push(thread::spawn(move || {
                    task.stop_and_wait();
                    assert_eq!(task.state.lock().unwrap().running, 0);
                    stopped_tx.send(()).unwrap();
                }));
            }
            assert!(wait_until(|| task.state.lock().unwrap().stopped));
            assert!(stopped_rx.try_recv().is_err());
            assert!(!scheduler.submit(&task));
            release.send(()).unwrap();
            for stopper in stoppers {
                stopped_rx.recv_timeout(DEADLINE).unwrap();
                stopper.join().unwrap();
            }
        });
    }

    // 两个 region 可以并行开工，第三个要等池里空出一个线程。
    #[test]
    fn pool_size_limits_parallel_work_across_regions() {
        run_with_deadline("限制整个池的并发", || {
            let scheduler = Scheduler::new("test", 2).unwrap();
            let (first, first_started, first_release) = gated_task();
            let (second, second_started, second_release) = gated_task();
            assert!(scheduler.submit(&first));
            assert!(scheduler.submit(&second));
            first_started.recv_timeout(DEADLINE).unwrap();
            second_started.recv_timeout(DEADLINE).unwrap();

            let (third, third_started, third_release) = gated_task();
            assert!(scheduler.submit(&third));
            assert!(third.state.lock().unwrap().queued);
            first_release.send(()).unwrap();
            third_started.recv_timeout(DEADLINE).unwrap();
            third_release.send(()).unwrap();
            second_release.send(()).unwrap();
        });
    }

    // 假任务 panic 后在途计数会归零，同一个 worker 仍能处理后续通知。
    #[test]
    fn panicking_task_releases_its_running_slot() {
        run_with_deadline("回收失败任务的在途登记", || {
            let scheduler = Scheduler::new("test", 1).unwrap();
            let broken = Arc::new(RegionTaskRegistration::new(|| panic!("假任务失败")));
            let completed = Arc::new(AtomicUsize::new(0));
            let next = Arc::new(RegionTaskRegistration::new({
                let completed = Arc::clone(&completed);
                move || {
                    completed.fetch_add(1, Ordering::Relaxed);
                }
            }));
            assert!(scheduler.submit(&broken));
            assert!(scheduler.submit(&next));
            drop(scheduler);
            assert_eq!(broken.state.lock().unwrap().running, 0);
            assert_eq!(completed.load(Ordering::Relaxed), 1);
        });
    }
}
