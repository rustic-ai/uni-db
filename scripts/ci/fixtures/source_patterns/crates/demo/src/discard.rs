//! `discarded-field`: a field mentioned so that nothing notices it is unused.

pub async fn select(entry: Entry) {
    // let _ = &entry.commented;
    let _ = &entry.filter;
    let _ = entry.task.await;
    let _ = entry.close();
}
