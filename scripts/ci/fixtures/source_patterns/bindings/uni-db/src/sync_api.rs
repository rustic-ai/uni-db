//! pyclass-borrow, and a binding-lock allowlist entry without its field.

impl Transaction {
    fn commit(&mut self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| self.inner.commit())
    }

    fn run(mut slf: PyRefMut<'_, Self>, py: Python<'_>) -> PyResult<()> {
        py.detach(|| slf.inner.run())
    }

    fn build(&self, py: Python<'_>) -> PyResult<()> {
        let tx = self.tx.borrow(py);
        let mut facts = self.facts.borrow_mut(py);
        Ok(())
    }

    // `self.tx.borrow(py)` panics.
    fn fetch(&self, py: Python<'_>) -> PyResult<()> {
        let tx = self.tx.try_borrow(py)?;
        py.detach(|| tx.inner.fetch())
    }

    fn set(&mut self, on: bool) {
        self.on = on;
    }
}
