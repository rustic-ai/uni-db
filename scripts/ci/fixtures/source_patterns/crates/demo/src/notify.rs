//! notify-order violations and exemptions.

fn wake(n: &Notify) {
    n.notify_waiters();
}

async fn late(n: &Notify) {
    let notified = n.notified();
    if ready() {
        return;
    }
    notified.await;
}

async fn registered(n: &Notify) {
    let notified = n.notified();
    tokio::pin!(notified);
    // Registered before the check.
    notified.as_mut().enable();
    if ready() {
        return;
    }
    notified.await;
}

// n.notified() in prose

#[cfg(test)]
mod tests {
    async fn t(n: &Notify) {
        n.notified().await;
    }
}
