use std::net::SocketAddr;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::sleep;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Winner {
    Fast,
    Slow,
}

pub async fn race_branches(fast: Duration, slow: Duration) -> Winner {
    tokio::select! {
        _ = sleep(fast) => Winner::Fast,
        _ = sleep(slow) => Winner::Slow,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadOutcome {
    Completed,
    Failed,
    TimedOut,
}

pub async fn spawn_chunked_writer(
    chunks: Vec<Vec<u8>>,
    inter_chunk_delay: Duration,
) -> std::io::Result<SocketAddr> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move {
        let Ok((mut socket, _)) = listener.accept().await else {
            return;
        };
        for (index, chunk) in chunks.iter().enumerate() {
            if index > 0 {
                sleep(inter_chunk_delay).await;
            }
            if socket.write_all(chunk).await.is_err() {
                return;
            }
            let _ = socket.flush().await;
        }
        let _ = socket.shutdown().await;
    });
    Ok(addr)
}

pub async fn racing_read_exact(
    stream: &mut TcpStream,
    buf: &mut [u8],
    budget: Duration,
) -> ReadOutcome {
    tokio::select! {
        result = stream.read_exact(buf) => match result {
            Ok(_) => ReadOutcome::Completed,
            Err(_) => ReadOutcome::Failed,
        },
        _ = sleep(budget) => ReadOutcome::TimedOut,
    }
}

#[derive(Debug)]
pub struct PersistentReadExact {
    buf: Vec<u8>,
    filled: usize,
}

impl PersistentReadExact {
    pub fn new(target_len: usize) -> Self {
        Self {
            buf: vec![0u8; target_len],
            filled: 0,
        }
    }

    pub fn filled(&self) -> usize {
        self.filled
    }

    pub fn target_len(&self) -> usize {
        self.buf.len()
    }

    pub fn is_complete(&self) -> bool {
        self.filled == self.buf.len()
    }

    pub fn buffer(&self) -> &[u8] {
        &self.buf
    }

    pub fn into_buffer(self) -> Vec<u8> {
        self.buf
    }

    pub async fn progress(&mut self, stream: &mut TcpStream) -> std::io::Result<()> {
        while self.filled < self.buf.len() {
            let n = stream.read(&mut self.buf[self.filled..]).await?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "stream closed before buffer was filled",
                ));
            }
            self.filled += n;
        }
        Ok(())
    }
}

pub async fn racing_buffered_read_exact(
    stream: &mut TcpStream,
    reader: &mut PersistentReadExact,
    budget: Duration,
) -> ReadOutcome {
    tokio::select! {
        biased;
        result = reader.progress(stream) => match result {
            Ok(_) => ReadOutcome::Completed,
            Err(_) => ReadOutcome::Failed,
        },
        _ = sleep(budget) => ReadOutcome::TimedOut,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PriorityOutcome {
    HighPriority,
    LowPriority,
}

pub async fn biased_priority_pick(
    high: &mut tokio::sync::mpsc::Receiver<()>,
    low: &mut tokio::sync::mpsc::Receiver<()>,
) -> PriorityOutcome {
    tokio::select! {
        biased;
        Some(_) = high.recv() => PriorityOutcome::HighPriority,
        Some(_) = low.recv() => PriorityOutcome::LowPriority,
    }
}

pub async fn fair_priority_pick(
    high: &mut tokio::sync::mpsc::Receiver<()>,
    low: &mut tokio::sync::mpsc::Receiver<()>,
) -> PriorityOutcome {
    tokio::select! {
        Some(_) = high.recv() => PriorityOutcome::HighPriority,
        Some(_) = low.recv() => PriorityOutcome::LowPriority,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerExit {
    ShutdownRequested,
    WorkChannelClosed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerReport {
    pub processed: Vec<u64>,
    pub remaining_after_shutdown: usize,
    pub exit_reason: WorkerExit,
}

pub async fn run_biased_worker(
    work: &mut tokio::sync::mpsc::Receiver<u64>,
    shutdown: &mut tokio::sync::watch::Receiver<bool>,
) -> WorkerReport {
    let mut processed = Vec::new();
    loop {
        tokio::select! {
            biased;
            _ = shutdown.changed() => {
                return shutdown_report(processed, drain_pending(work));
            }
            maybe = work.recv() => match maybe {
                Some(item) => processed.push(item),
                None => return closed_report(processed),
            },
        }
    }
}

pub async fn run_fair_worker(
    work: &mut tokio::sync::mpsc::Receiver<u64>,
    shutdown: &mut tokio::sync::watch::Receiver<bool>,
) -> WorkerReport {
    let mut processed = Vec::new();
    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                return shutdown_report(processed, drain_pending(work));
            }
            maybe = work.recv() => match maybe {
                Some(item) => processed.push(item),
                None => return closed_report(processed),
            },
        }
    }
}

fn drain_pending(work: &mut tokio::sync::mpsc::Receiver<u64>) -> usize {
    let mut count = 0;
    while work.try_recv().is_ok() {
        count += 1;
    }
    count
}

fn shutdown_report(processed: Vec<u64>, remaining: usize) -> WorkerReport {
    WorkerReport {
        processed,
        remaining_after_shutdown: remaining,
        exit_reason: WorkerExit::ShutdownRequested,
    }
}

fn closed_report(processed: Vec<u64>) -> WorkerReport {
    WorkerReport {
        processed,
        remaining_after_shutdown: 0,
        exit_reason: WorkerExit::WorkChannelClosed,
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct PriorityLoadBenchmark {
    pub iterations: usize,
    pub elapsed: Duration,
    pub first_branch_wins: usize,
    pub second_branch_wins: usize,
}

impl PriorityLoadBenchmark {
    pub fn iterations_per_sec(&self) -> f64 {
        let secs = self.elapsed.as_secs_f64();
        if secs <= 0.0 {
            return 0.0;
        }
        self.iterations as f64 / secs
    }

    pub fn mean_iter_nanos(&self) -> f64 {
        if self.iterations == 0 {
            return 0.0;
        }
        self.elapsed.as_nanos() as f64 / self.iterations as f64
    }

    pub fn first_branch_share(&self) -> f64 {
        if self.iterations == 0 {
            return 0.0;
        }
        self.first_branch_wins as f64 / self.iterations as f64
    }
}

async fn loaded_priority_channels(
) -> (tokio::sync::mpsc::Sender<()>, tokio::sync::mpsc::Receiver<()>, tokio::sync::mpsc::Sender<()>, tokio::sync::mpsc::Receiver<()>)
{
    let (high_tx, high_rx) = tokio::sync::mpsc::channel::<()>(1);
    let (low_tx, low_rx) = tokio::sync::mpsc::channel::<()>(1);
    high_tx.send(()).await.expect("preload high");
    low_tx.send(()).await.expect("preload low");
    (high_tx, high_rx, low_tx, low_rx)
}

fn record_outcome(
    outcome: PriorityOutcome,
    first_branch_wins: &mut usize,
    second_branch_wins: &mut usize,
) {
    match outcome {
        PriorityOutcome::HighPriority => *first_branch_wins += 1,
        PriorityOutcome::LowPriority => *second_branch_wins += 1,
    }
}

pub async fn run_biased_priority_load(iterations: usize) -> PriorityLoadBenchmark {
    let mut first_branch_wins = 0;
    let mut second_branch_wins = 0;
    let start = Instant::now();
    for _ in 0..iterations {
        let (_h_tx, mut high_rx, _l_tx, mut low_rx) = loaded_priority_channels().await;
        let outcome = biased_priority_pick(&mut high_rx, &mut low_rx).await;
        record_outcome(outcome, &mut first_branch_wins, &mut second_branch_wins);
    }
    let elapsed = start.elapsed();
    PriorityLoadBenchmark {
        iterations,
        elapsed,
        first_branch_wins,
        second_branch_wins,
    }
}

pub async fn run_fair_priority_load(iterations: usize) -> PriorityLoadBenchmark {
    let mut first_branch_wins = 0;
    let mut second_branch_wins = 0;
    let start = Instant::now();
    for _ in 0..iterations {
        let (_h_tx, mut high_rx, _l_tx, mut low_rx) = loaded_priority_channels().await;
        let outcome = fair_priority_pick(&mut high_rx, &mut low_rx).await;
        record_outcome(outcome, &mut first_branch_wins, &mut second_branch_wins);
    }
    let elapsed = start.elapsed();
    PriorityLoadBenchmark {
        iterations,
        elapsed,
        first_branch_wins,
        second_branch_wins,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TradeoffSummary {
    pub biased_first_branch_share_pct: u32,
    pub fair_first_branch_share_pct: u32,
    pub biased_starves_second_branch: bool,
    pub fair_starves_second_branch: bool,
}

pub fn summarize_tradeoff(
    biased: &PriorityLoadBenchmark,
    fair: &PriorityLoadBenchmark,
) -> TradeoffSummary {
    TradeoffSummary {
        biased_first_branch_share_pct: to_percent(biased.first_branch_share()),
        fair_first_branch_share_pct: to_percent(fair.first_branch_share()),
        biased_starves_second_branch: biased.second_branch_wins == 0,
        fair_starves_second_branch: fair.second_branch_wins == 0,
    }
}

fn to_percent(share: f64) -> u32 {
    (share * 100.0).round() as u32
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancellationSafety {
    Safe,
    Unsafe,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FutureKind {
    Sleep,
    MpscRecv,
    OneshotRecv,
    BroadcastRecv,
    WatchChanged,
    NotifyNotified,
    MutexLock,
    SemaphoreAcquire,
    TcpRead,
    TcpReadExact,
    TcpReadToEnd,
    TcpReadLine,
    TcpWriteAll,
}

pub const fn classify(kind: FutureKind) -> CancellationSafety {
    use CancellationSafety::{Safe, Unsafe};
    use FutureKind::*;
    match kind {
        Sleep
        | MpscRecv
        | OneshotRecv
        | BroadcastRecv
        | WatchChanged
        | NotifyNotified
        | MutexLock
        | SemaphoreAcquire
        | TcpRead => Safe,
        TcpReadExact | TcpReadToEnd | TcpReadLine | TcpWriteAll => Unsafe,
    }
}

pub fn cancellation_safety_docs(kind: FutureKind) -> &'static str {
    match kind {
        FutureKind::Sleep => {
            "A timer is registered once; dropping the future deregisters \
             it without altering wall-clock or runtime state."
        }
        FutureKind::MpscRecv => {
            "Cancelling before completion does not consume a queued item: \
             the next recv on the same Receiver still sees the message."
        }
        FutureKind::OneshotRecv => {
            "The Receiver holds the only consumer slot; dropping the \
             recv future leaves the sent value waiting for the next poll."
        }
        FutureKind::BroadcastRecv => {
            "Cursor advancement happens only on Ready; cancellation \
             leaves the per-receiver index untouched."
        }
        FutureKind::WatchChanged => {
            "The version cursor is only bumped on observation; dropping \
             the changed() future does not mark the value as seen."
        }
        FutureKind::NotifyNotified => {
            "Permits are claimed only when the future resolves to Ready, \
             so dropping a pending notified() does not consume a notification."
        }
        FutureKind::MutexLock => {
            "The MutexGuard is constructed only on Ready; cancelling \
             before that releases the wait without ever holding the lock."
        }
        FutureKind::SemaphoreAcquire => {
            "A SemaphorePermit is materialised on Ready; cancellation \
             returns the slot to the semaphore without leaking permits."
        }
        FutureKind::TcpRead => {
            "A single read poll either copies bytes into the caller \
             buffer or returns Pending — no partial state is held inside the future."
        }
        FutureKind::TcpReadExact => {
            "Multi-poll loop that may have already pulled bytes from the \
             kernel into the caller buffer; dropping mid-loop strands those bytes."
        }
        FutureKind::TcpReadToEnd => {
            "Accumulates into the caller Vec across many polls; dropping \
             mid-stream leaves an incomplete buffer and discards the rest of the stream position."
        }
        FutureKind::TcpReadLine => {
            "Scans for a newline across many polls; cancellation can \
             leave the line buffer partially filled with no terminator."
        }
        FutureKind::TcpWriteAll => {
            "Writes a slice across many polls; cancellation can leave \
             half a message on the wire with no rollback signal to the peer."
        }
    }
}

#[tokio::main]
async fn main() {
    let fast = Duration::from_millis(25);
    let slow = Duration::from_millis(100);

    let winner = race_branches(fast, slow).await;
    println!(
        "race finished — winner = {winner:?} (fast = {fast:?}, slow = {slow:?})"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::{mpsc, watch, Notify};

    #[tokio::test(start_paused = true)]
    async fn fast_branch_wins_when_its_sleep_is_shorter() {
        let winner = race_branches(
            Duration::from_millis(10),
            Duration::from_millis(500),
        )
        .await;
        assert_eq!(winner, Winner::Fast);
    }

    #[tokio::test(start_paused = true)]
    async fn slow_branch_wins_when_fast_is_longer() {
        let winner = race_branches(
            Duration::from_secs(60),
            Duration::from_millis(5),
        )
        .await;
        assert_eq!(winner, Winner::Slow);
    }

    #[tokio::test]
    async fn racing_read_exact_strands_bytes_when_timeout_wins() {
        let addr = spawn_chunked_writer(
            vec![vec![0xAA; 8], vec![0xBB; 8]],
            Duration::from_millis(300),
        )
        .await
        .expect("listener bind failed");

        let mut stream = TcpStream::connect(addr)
            .await
            .expect("client connect failed");

        let mut buf = [0u8; 16];
        let outcome = racing_read_exact(
            &mut stream,
            &mut buf,
            Duration::from_millis(120),
        )
        .await;
        assert_eq!(outcome, ReadOutcome::TimedOut);

        // The cancelled read_exact future dropped its progress counter, so
        // the partial bytes already pulled from the kernel into `buf` have
        // no usable length and a real caller has to discard them.
        let leftover = drain_with_budget(&mut stream, Duration::from_secs(2)).await;
        assert_eq!(
            leftover.len(),
            8,
            "expected exactly 8 leftover bytes (only chunk 2 survives the cancellation), got {}",
            leftover.len()
        );
        assert_eq!(leftover, vec![0xBB; 8]);
    }

    #[tokio::test]
    async fn racing_read_exact_completes_when_budget_outlasts_both_chunks() {
        let addr = spawn_chunked_writer(
            vec![vec![0xAA; 8], vec![0xBB; 8]],
            Duration::from_millis(20),
        )
        .await
        .expect("listener bind failed");

        let mut stream = TcpStream::connect(addr)
            .await
            .expect("client connect failed");

        let mut buf = [0u8; 16];
        let outcome = racing_read_exact(
            &mut stream,
            &mut buf,
            Duration::from_secs(2),
        )
        .await;
        assert_eq!(outcome, ReadOutcome::Completed);
        assert_eq!(&buf[..8], &[0xAA; 8]);
        assert_eq!(&buf[8..], &[0xBB; 8]);
    }

    #[test]
    fn fresh_persistent_reader_reports_zero_progress() {
        let reader = PersistentReadExact::new(32);
        assert_eq!(reader.filled(), 0);
        assert_eq!(reader.target_len(), 32);
        assert!(!reader.is_complete());
        assert_eq!(reader.buffer().len(), 32);
    }

    #[tokio::test]
    async fn buffered_read_preserves_progress_across_cancellation() {
        let addr = spawn_chunked_writer(
            vec![vec![0xAA; 8], vec![0xBB; 8]],
            Duration::from_millis(300),
        )
        .await
        .expect("listener bind failed");

        let mut stream = TcpStream::connect(addr)
            .await
            .expect("client connect failed");

        let mut reader = PersistentReadExact::new(16);

        let outcome = racing_buffered_read_exact(
            &mut stream,
            &mut reader,
            Duration::from_millis(120),
        )
        .await;
        assert_eq!(outcome, ReadOutcome::TimedOut);
        assert_eq!(
            reader.filled(),
            8,
            "chunk 1 should be retained inside the persistent buffer",
        );
        assert_eq!(&reader.buffer()[..8], &[0xAA; 8]);
        assert!(!reader.is_complete());

        let outcome = racing_buffered_read_exact(
            &mut stream,
            &mut reader,
            Duration::from_secs(2),
        )
        .await;
        assert_eq!(outcome, ReadOutcome::Completed);
        assert!(reader.is_complete());
        let expected: Vec<u8> = [vec![0xAA; 8], vec![0xBB; 8]].concat();
        assert_eq!(reader.buffer(), expected.as_slice());
    }

    #[tokio::test]
    async fn buffered_read_completes_in_one_pass_when_budget_is_generous() {
        let addr = spawn_chunked_writer(
            vec![vec![0xAA; 8], vec![0xBB; 8]],
            Duration::from_millis(20),
        )
        .await
        .expect("listener bind failed");

        let mut stream = TcpStream::connect(addr)
            .await
            .expect("client connect failed");

        let mut reader = PersistentReadExact::new(16);
        let outcome = racing_buffered_read_exact(
            &mut stream,
            &mut reader,
            Duration::from_secs(2),
        )
        .await;
        assert_eq!(outcome, ReadOutcome::Completed);
        let expected: Vec<u8> = [vec![0xAA; 8], vec![0xBB; 8]].concat();
        assert_eq!(reader.buffer(), expected.as_slice());
    }

    #[tokio::test]
    async fn buffered_read_reports_eof_when_writer_closes_short() {
        let addr = spawn_chunked_writer(
            vec![vec![0xAA; 4]],
            Duration::from_millis(10),
        )
        .await
        .expect("listener bind failed");

        let mut stream = TcpStream::connect(addr)
            .await
            .expect("client connect failed");

        let mut reader = PersistentReadExact::new(16);
        let outcome = racing_buffered_read_exact(
            &mut stream,
            &mut reader,
            Duration::from_secs(2),
        )
        .await;
        assert_eq!(outcome, ReadOutcome::Failed);
        assert_eq!(reader.filled(), 4);
        assert_eq!(&reader.buffer()[..4], &[0xAA; 4]);
    }

    async fn drain_with_budget(stream: &mut TcpStream, budget: Duration) -> Vec<u8> {
        tokio::time::timeout(budget, async {
            let mut sink = Vec::new();
            let mut tmp = [0u8; 64];
            loop {
                match stream.read(&mut tmp).await {
                    Ok(0) => break,
                    Ok(n) => sink.extend_from_slice(&tmp[..n]),
                    Err(_) => break,
                }
            }
            sink
        })
        .await
        .unwrap_or_default()
    }

    const SAFE_KINDS: &[FutureKind] = &[
        FutureKind::Sleep,
        FutureKind::MpscRecv,
        FutureKind::OneshotRecv,
        FutureKind::BroadcastRecv,
        FutureKind::WatchChanged,
        FutureKind::NotifyNotified,
        FutureKind::MutexLock,
        FutureKind::SemaphoreAcquire,
        FutureKind::TcpRead,
    ];

    const UNSAFE_KINDS: &[FutureKind] = &[
        FutureKind::TcpReadExact,
        FutureKind::TcpReadToEnd,
        FutureKind::TcpReadLine,
        FutureKind::TcpWriteAll,
    ];

    #[test]
    fn classify_marks_documented_safe_futures_as_safe() {
        for kind in SAFE_KINDS {
            assert_eq!(
                classify(*kind),
                CancellationSafety::Safe,
                "{kind:?} should be classified Safe",
            );
        }
    }

    #[test]
    fn classify_marks_documented_unsafe_futures_as_unsafe() {
        for kind in UNSAFE_KINDS {
            assert_eq!(
                classify(*kind),
                CancellationSafety::Unsafe,
                "{kind:?} should be classified Unsafe",
            );
        }
    }

    #[test]
    fn every_kind_has_a_documentation_note() {
        for kind in SAFE_KINDS.iter().chain(UNSAFE_KINDS.iter()) {
            let note = cancellation_safety_docs(*kind);
            assert!(
                !note.trim().is_empty(),
                "{kind:?} is missing a cancellation-safety note",
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn mpsc_recv_does_not_consume_message_when_select_cancels_it() {
        let (tx, mut rx) = mpsc::channel::<u32>(8);

        tokio::select! {
            v = rx.recv() => panic!("no message was sent yet, recv resolved to {v:?}"),
            _ = sleep(Duration::from_millis(50)) => {}
        }

        tx.send(7).await.expect("send into open channel");
        assert_eq!(rx.recv().await, Some(7));
    }

    #[tokio::test(start_paused = true)]
    async fn notify_notified_does_not_burn_a_permit_when_select_cancels_it() {
        let notify = Notify::new();

        tokio::select! {
            _ = notify.notified() => panic!("no notification was sent yet"),
            _ = sleep(Duration::from_millis(50)) => {}
        }

        notify.notify_one();
        tokio::time::timeout(Duration::from_millis(100), notify.notified())
            .await
            .expect("notified() should observe the permit issued after cancellation");
    }

    const PRIORITY_ITERATIONS: usize = 200;

    async fn preload_both_channels() -> (mpsc::Receiver<()>, mpsc::Receiver<()>) {
        let (high_tx, high_rx) = mpsc::channel::<()>(1);
        let (low_tx, low_rx) = mpsc::channel::<()>(1);
        high_tx.send(()).await.expect("high preload");
        low_tx.send(()).await.expect("low preload");
        (high_rx, low_rx)
    }

    #[tokio::test]
    async fn biased_select_always_picks_high_priority_when_both_are_ready() {
        for iteration in 0..PRIORITY_ITERATIONS {
            let (mut high_rx, mut low_rx) = preload_both_channels().await;
            let outcome = biased_priority_pick(&mut high_rx, &mut low_rx).await;
            assert_eq!(
                outcome,
                PriorityOutcome::HighPriority,
                "biased select! must pick the first listed branch every time \
                 (iteration {iteration} picked {outcome:?})",
            );
        }
    }

    #[tokio::test]
    async fn fair_select_eventually_picks_low_priority_when_both_are_ready() {
        let mut high_wins = 0usize;
        let mut low_wins = 0usize;
        for _ in 0..PRIORITY_ITERATIONS {
            let (mut high_rx, mut low_rx) = preload_both_channels().await;
            match fair_priority_pick(&mut high_rx, &mut low_rx).await {
                PriorityOutcome::HighPriority => high_wins += 1,
                PriorityOutcome::LowPriority => low_wins += 1,
            }
        }
        assert!(
            high_wins > 0 && low_wins > 0,
            "default select! must distribute wins across branches when both are ready \
             (high={high_wins}, low={low_wins})",
        );
    }

    #[tokio::test]
    async fn biased_buffered_read_still_completes_when_only_read_is_ready() {
        let addr = spawn_chunked_writer(
            vec![vec![0xAA; 8], vec![0xBB; 8]],
            Duration::from_millis(20),
        )
        .await
        .expect("listener bind failed");

        let mut stream = TcpStream::connect(addr)
            .await
            .expect("client connect failed");

        let mut reader = PersistentReadExact::new(16);
        let outcome = racing_buffered_read_exact(
            &mut stream,
            &mut reader,
            Duration::from_secs(2),
        )
        .await;
        assert_eq!(outcome, ReadOutcome::Completed);
        let expected: Vec<u8> = [vec![0xAA; 8], vec![0xBB; 8]].concat();
        assert_eq!(reader.buffer(), expected.as_slice());
    }

    const WORKER_TRIALS: usize = 200;
    const PRELOADED_WORK: u64 = 10;

    async fn preload_and_signal_shutdown(
        items: u64,
    ) -> (mpsc::Receiver<u64>, watch::Receiver<bool>) {
        let (work_tx, work_rx) = mpsc::channel::<u64>(64);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        for i in 0..items {
            work_tx.send(i).await.expect("preload work item");
        }
        shutdown_tx.send(true).expect("publish shutdown signal");
        (work_rx, shutdown_rx)
    }

    #[tokio::test]
    async fn biased_worker_exits_on_shutdown_without_consuming_buffered_work() {
        let (mut work_rx, mut shutdown_rx) =
            preload_and_signal_shutdown(PRELOADED_WORK).await;

        let report = run_biased_worker(&mut work_rx, &mut shutdown_rx).await;

        assert_eq!(report.exit_reason, WorkerExit::ShutdownRequested);
        assert!(
            report.processed.is_empty(),
            "biased worker must observe shutdown before any item is dequeued, \
             processed instead: {:?}",
            report.processed,
        );
        assert_eq!(
            report.remaining_after_shutdown,
            PRELOADED_WORK as usize,
            "all preloaded items must still be drainable after the biased exit",
        );
    }

    #[tokio::test]
    async fn biased_worker_is_deterministic_across_many_preempted_runs() {
        for trial in 0..WORKER_TRIALS {
            let (mut work_rx, mut shutdown_rx) =
                preload_and_signal_shutdown(PRELOADED_WORK).await;
            let report = run_biased_worker(&mut work_rx, &mut shutdown_rx).await;
            assert_eq!(
                report.exit_reason,
                WorkerExit::ShutdownRequested,
                "trial {trial} exited with the wrong reason: {:?}",
                report.exit_reason,
            );
            assert!(
                report.processed.is_empty(),
                "trial {trial} processed items before shutdown: {:?}",
                report.processed,
            );
        }
    }

    #[tokio::test]
    async fn biased_worker_drains_buffered_work_to_completion_when_no_shutdown_arrives() {
        let (work_tx, mut work_rx) = mpsc::channel::<u64>(64);
        let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
        for i in 0..5u64 {
            work_tx.send(i).await.expect("send work item");
        }
        drop(work_tx);

        let report = run_biased_worker(&mut work_rx, &mut shutdown_rx).await;

        assert_eq!(report.exit_reason, WorkerExit::WorkChannelClosed);
        assert_eq!(report.processed, vec![0, 1, 2, 3, 4]);
        assert_eq!(report.remaining_after_shutdown, 0);
    }

    #[tokio::test]
    async fn fair_worker_distributes_wins_so_some_runs_process_items_before_shutdown() {
        let mut zero_processed = 0usize;
        let mut some_processed = 0usize;
        for _ in 0..WORKER_TRIALS {
            let (mut work_rx, mut shutdown_rx) =
                preload_and_signal_shutdown(PRELOADED_WORK).await;
            let report = run_fair_worker(&mut work_rx, &mut shutdown_rx).await;
            assert_eq!(report.exit_reason, WorkerExit::ShutdownRequested);
            if report.processed.is_empty() {
                zero_processed += 1;
            } else {
                some_processed += 1;
            }
            assert_eq!(
                report.processed.len() + report.remaining_after_shutdown,
                PRELOADED_WORK as usize,
                "every item should be accounted for either as processed or drained",
            );
        }
        assert!(
            zero_processed > 0 && some_processed > 0,
            "default select! must distribute wins across branches \
             (zero={zero_processed}, some={some_processed} out of {WORKER_TRIALS})",
        );
    }

    const BENCHMARK_ITERATIONS: usize = 500;
    const BENCHMARK_BUDGET: Duration = Duration::from_secs(10);

    #[tokio::test]
    async fn biased_load_benchmark_always_picks_first_branch_within_budget() {
        let result = run_biased_priority_load(BENCHMARK_ITERATIONS).await;

        assert_eq!(result.iterations, BENCHMARK_ITERATIONS);
        assert_eq!(
            result.first_branch_wins, BENCHMARK_ITERATIONS,
            "biased select! must pick the first branch on every iteration"
        );
        assert_eq!(result.second_branch_wins, 0);
        assert!(
            result.elapsed < BENCHMARK_BUDGET,
            "biased load should complete in well under the budget \
             (elapsed={:?}, budget={:?})",
            result.elapsed,
            BENCHMARK_BUDGET,
        );
        assert!(
            result.iterations_per_sec() > 0.0,
            "iterations_per_sec must be a positive rate, got {}",
            result.iterations_per_sec(),
        );
        assert!(
            result.mean_iter_nanos() > 0.0,
            "mean_iter_nanos must be positive, got {}",
            result.mean_iter_nanos(),
        );
    }

    #[tokio::test]
    async fn fair_load_benchmark_distributes_wins_across_both_branches() {
        let result = run_fair_priority_load(BENCHMARK_ITERATIONS).await;

        assert_eq!(result.iterations, BENCHMARK_ITERATIONS);
        assert_eq!(
            result.first_branch_wins + result.second_branch_wins,
            BENCHMARK_ITERATIONS,
            "every iteration must produce exactly one outcome",
        );
        assert!(
            result.first_branch_wins > 0,
            "fair select! must win the first branch at least once across \
             {BENCHMARK_ITERATIONS} iterations (got 0)",
        );
        assert!(
            result.second_branch_wins > 0,
            "fair select! must win the second branch at least once across \
             {BENCHMARK_ITERATIONS} iterations (got 0) — the whole point of \
             the fair control is that low priority is reachable",
        );
        assert!(
            result.elapsed < BENCHMARK_BUDGET,
            "fair load should complete in well under the budget \
             (elapsed={:?}, budget={:?})",
            result.elapsed,
            BENCHMARK_BUDGET,
        );
    }

    #[tokio::test]
    async fn tradeoff_summary_captures_priority_vs_distribution_contrast() {
        let biased = run_biased_priority_load(BENCHMARK_ITERATIONS).await;
        let fair = run_fair_priority_load(BENCHMARK_ITERATIONS).await;
        let summary = summarize_tradeoff(&biased, &fair);

        assert_eq!(
            summary.biased_first_branch_share_pct, 100,
            "biased select! has 100% first-branch share, summary instead reported {}%",
            summary.biased_first_branch_share_pct,
        );
        assert!(
            summary.biased_starves_second_branch,
            "biased select! must starve the second branch when both are ready",
        );
        assert!(
            !summary.fair_starves_second_branch,
            "fair select! must NOT starve the second branch \
             (got fair_first_branch_share_pct={})",
            summary.fair_first_branch_share_pct,
        );
        assert!(
            summary.fair_first_branch_share_pct < 100,
            "fair select! must not behave like a biased select! \
             (got first-branch share = {}%)",
            summary.fair_first_branch_share_pct,
        );
        assert!(
            summary.fair_first_branch_share_pct > 0,
            "fair select! must let the first branch win at least sometimes \
             (got first-branch share = 0%)",
        );
    }

    #[test]
    fn empty_benchmark_returns_zero_metrics_instead_of_dividing_by_zero() {
        let empty = PriorityLoadBenchmark {
            iterations: 0,
            elapsed: Duration::from_secs(0),
            first_branch_wins: 0,
            second_branch_wins: 0,
        };
        assert_eq!(empty.iterations_per_sec(), 0.0);
        assert_eq!(empty.mean_iter_nanos(), 0.0);
        assert_eq!(empty.first_branch_share(), 0.0);
    }
}
