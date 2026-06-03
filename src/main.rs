use std::net::SocketAddr;
use std::time::Duration;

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
}
