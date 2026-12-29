// An index manager put together by hand, as the bulk load's was: nothing tells
// it that its storage is a fork's.
fn rebuild(storage: &StorageManager) -> IndexManager {
    uni_store::storage::IndexManager::new(storage.base_path(), storage.schema_manager_arc())
}
