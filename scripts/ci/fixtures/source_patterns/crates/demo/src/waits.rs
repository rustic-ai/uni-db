// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

fn until(timeout: Duration) -> Instant {
    Instant::now() + timeout
}

async fn tick(every: Duration) {
    tokio::time::interval(every).tick().await;
}

fn bounded(timeout: Duration) -> Instant {
    Instant::now()
        + uni_common::deadline::bounded_wait(timeout)
}

fn constant() -> [Instant; 2] {
    [Instant::now() + Duration::from_secs(5), Instant::now() + JOIN_TIMEOUT]
}

// `Instant::now() + timeout` in prose is not a sum.

#[cfg(test)]
mod tests {
    fn helper(timeout: Duration) {
        let _ = Instant::now() + timeout;
    }
}
