//! Lookups whose failure reads as "nothing there", and ones whose does not.

async fn probe(b: &B) -> bool {
    b.table_exists("t").await.unwrap_or(false)
}

async fn wrapped(b: &B) -> Vec<Row> {
    b.scan("t")
        .await
        .unwrap_or_default()
}

async fn conditional(b: &B) {
    if let Ok(rows) = b.scan("t").await {
        use_rows(rows);
    }
}

async fn chained(b: &B, on: bool) {
    if on && let Ok(Some(row)) = b.find("t").await {
        use_row(row);
    }
}

async fn or_else(b: &B) -> usize {
    let Ok(n) = b.count("t").await else {
        return 0;
    };
    n
}

async fn dropped(b: &B) {
    let _ = b.reload().await;
}

fn arm(r: Result<Option<Schema>, E>) -> Result<Option<Schema>, E> {
    match r {
        Ok(s) => Ok(s),
        Err(_) => Ok(None),
    }
}

fn logged_arm(r: Result<Value, E>) -> Value {
    match r {
        Ok(v) => v,
        Err(e) => {
            tracing::error!(error = %e, "failed; reads NULL");
            Value::Null
        }
    }
}

async fn logged_load(b: &B) {
    if let Err(e) = b.rebuild_labels().await {
        warn!("no labels: {e}");
    }
}

fn undecodable(bytes: &[u8]) -> Value {
    if let Ok(v) = uni_common::cypher_value_codec::decode(bytes) {
        return v;
    }
    Value::Null
}

async fn propagates(b: &B) -> Result<bool, E> {
    // Not `b.table_exists("t").await.unwrap_or(false)`.
    let n = b.count("t").await?.unwrap_or(0);
    let _ = b.reload().await?;
    let answer = rx.await.unwrap_or_else(|_| Err(gone()));
    if let Some(row) = b.find("t").await? {
        use_row(row);
    }
    match b.schema("t").await {
        Ok(s) => Ok(s.is_some()),
        Err(e) if is_not_found(&e) => Ok(false),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    async fn in_unit_test(b: &B) -> bool {
        b.table_exists("t").await.unwrap_or(false)
    }
}
