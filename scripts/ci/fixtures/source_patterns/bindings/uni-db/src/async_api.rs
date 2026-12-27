//! cancel-lock violations and exemptions.

impl AsyncSession {
    fn cancel(&self) {
        spawn(async move {
            let guard = inner.lock().await;
            guard.cancel();
        })
    }

    fn cancellation_token(&self) {
        // inner.lock().await in prose is fine
        self.cancel.token()
    }

    fn __aexit__(&self) {
        spawn(async move { inner.write().await.cancel() })
    }

    fn query(&self) {
        spawn(async move { inner.lock().await.query() })
    }
}

impl AsyncTransaction {
    fn cancel(&self) {
        self.token.cancel()
    }

    fn __aexit__(&self) {
        spawn(async move {
            token.cancel();
            inner.lock().await.take()
        })
    }
}

impl AsyncBulkWriter {
    fn __aexit__(&self) {
        spawn(async move { inner.lock().await.abort() })
    }
}
