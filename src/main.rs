use std::time::Duration;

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
}
