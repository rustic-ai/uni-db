//! `notify_one` stores a permit, so its waiters need not register first.

async fn wait(n: &Notify) {
    n.notify_one();
    n.notified().await;
}
