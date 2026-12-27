//! The one place that converts seconds.

pub(crate) fn duration_from_seconds(secs: f64) -> Option<Duration> {
    Duration::try_from_secs_f64(secs).ok()
}

fn unchecked(secs: f64) -> Duration {
    Duration::from_secs_f64(secs)
}
