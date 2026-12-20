// Fixture for check_source_patterns.py's metered-operator rule. Not compiled.

struct NoMetrics;

impl ExecutionPlan for NoMetrics {
    fn name(&self) -> &str {
        "NoMetrics"
    }
}

struct Metered;

impl ExecutionPlan for Metered {
    fn execute(&self, partition: usize) {
        let meter = OperatorMeter::new(&self.metrics, partition);
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

// impl ExecutionPlan for InComment {}

#[cfg(test)]
mod tests {
    struct InUnitTest;
    impl ExecutionPlan for InUnitTest {}
}
