// Fixture for the text-classifier rule: line numbers are asserted.

impl DemoError {
    /// Re-parses a typed error from its display text.
    pub fn constraint_from_message(msg: &str) -> Option<Self> {
        None
    }
}
// fn prose_from_message(msg: &str) is only mentioned here.
pub fn from_tagged_message(msg: &str) -> Option<Detail> {
    None
}

#[cfg(test)]
mod tests {
    fn helper_from_message(msg: &str) {}
}
