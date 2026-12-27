// Fixture: an operator with metrics() whose file builds no OperatorMeter.
// A comment naming OperatorMeter::new( does not count.

struct HandTimed;

impl ExecutionPlan for HandTimed {
    fn execute(&self, partition: usize) {
        let baseline = BaselineMetrics::new(&self.metrics, partition);
        let _timer = baseline.elapsed_compute().timer();
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}
