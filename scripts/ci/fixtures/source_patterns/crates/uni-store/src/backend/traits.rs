//! A trait with a silent default beside defaults that refuse.

pub trait StorageBackend {
    fn required(&self) -> Result<()>;

    fn check_write_fence(&self) -> Result<()> {
        Ok(())
    }

    /// In prose, `fn commented(&self) {}` is not a method.
    fn notify(&self, _name: &str) {}

    fn refuses(&self) -> Result<()> {
        anyhow::bail!("not supported")
    }

    fn branching(&self) -> Option<()> {
        None
    }
}
