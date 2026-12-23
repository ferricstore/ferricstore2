//! Prometheus' text format 0.0.4 (ADR-051): each family of samples after its
//! `HELP` and `TYPE` lines.

use std::fmt::{self, Display, Write};
use std::time::{Duration, SystemTime};

/// The media type the format is read by.
pub const MEDIA_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// A page as it is written.
#[derive(Default)]
pub(super) struct Page(String);

/// The samples of one family; dropped once they are all given.
pub(super) struct Family<'a> {
    page: &'a mut String,
    name: &'static str,
}

/// A length of time as the format has it; without one it never ended.
pub(super) struct Seconds(pub(super) Option<Duration>);

impl Display for Seconds {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            // A float is written in full, never with an exponent.
            Some(time) => write!(out, "{}", time.as_secs_f64()),
            None => out.write_str("+Inf"),
        }
    }
}

/// A moment as the format has it: seconds since 1970.
pub(super) fn moment(time: SystemTime) -> Seconds {
    let since = time.duration_since(SystemTime::UNIX_EPOCH);
    Seconds(Some(since.unwrap_or_default()))
}

impl Page {
    /// A family of numbers that go up and down.
    pub(super) fn gauge(&mut self, name: &'static str, help: &str) -> Family<'_> {
        self.family(name, "gauge", help)
    }

    /// A family of numbers that only go up, from zero when the node starts.
    pub(super) fn counter(&mut self, name: &'static str, help: &str) -> Family<'_> {
        self.family(name, "counter", help)
    }

    /// A histogram: how many times were at most each bound of `bounds`, how
    /// many there were, and their sum. `counts` has those between two
    /// bounds, then those over the last.
    pub(super) fn histogram(
        &mut self,
        (name, help): (&'static str, &str),
        bounds: impl Iterator<Item = Duration>,
        counts: &[u64],
        sum: Duration,
    ) {
        let family = self.family(name, "histogram", help);
        let bounds = bounds.map(Some).chain([None]).map(Seconds);
        let mut all = 0_u64;
        for (most, count) in bounds.zip(counts) {
            all = all.saturating_add(*count);
            line(family.page, name, "_bucket", Some(("le", &most)), &all);
        }
        line(family.page, name, "_sum", None, &Seconds(Some(sum)));
        line(family.page, name, "_count", None, &all);
    }

    /// The page, whole.
    pub(super) fn text(self) -> String {
        self.0
    }

    fn family(&mut self, name: &'static str, kind: &str, help: &str) -> Family<'_> {
        let page = &mut self.0;
        // A string takes everything.
        let _written = write!(page, "# HELP {name} {help}\n# TYPE {name} {kind}");
        page.push('\n');
        Family { page, name }
    }
}

impl Family<'_> {
    /// The family's only sample.
    pub(super) fn is(self, value: impl Display) {
        line(self.page, self.name, "", None, &value);
    }

    /// One sample for each of `samples`: the value of `label`, and the
    /// sample's. A label's value is a number or a fixed word, so it is
    /// written as it is.
    pub(super) fn by<L: Display, V: Display>(
        self,
        label: &str,
        samples: impl IntoIterator<Item = (L, V)>,
    ) {
        for (of, value) in samples {
            line(self.page, self.name, "", Some((label, &of)), &value);
        }
    }
}

/// Writes one sample.
fn line(
    page: &mut String,
    name: &str,
    suffix: &str,
    label: Option<(&str, &dyn Display)>,
    value: &dyn Display,
) {
    // A string takes everything.
    let _written = match label {
        Some((label, of)) => write!(page, "{name}{suffix}{{{label}=\"{of}\"}} {value}"),
        None => write!(page, "{name}{suffix} {value}"),
    };
    page.push('\n');
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{Page, Seconds};

    #[test]
    fn a_family_is_its_help_its_kind_and_its_samples() {
        let mut page = Page::default();
        page.gauge("up", "Whether it is up.").is(1);
        page.counter("done_total", "What it did.")
            .by("kind", [("old", 3), ("new", 0)]);
        assert_eq!(
            page.text(),
            "# HELP up Whether it is up.\n# TYPE up gauge\nup 1\n\
             # HELP done_total What it did.\n# TYPE done_total counter\n\
             done_total{kind=\"old\"} 3\ndone_total{kind=\"new\"} 0\n"
        );
    }

    #[test]
    fn a_histogram_s_buckets_hold_those_before_them() {
        let mut page = Page::default();
        let bounds = [100, 2_500].map(Duration::from_micros);
        page.histogram(
            ("took_seconds", "How long it took."),
            bounds.into_iter(),
            &[4, 0, 2],
            Duration::from_millis(1_250),
        );
        assert_eq!(
            page.text(),
            "# HELP took_seconds How long it took.\n# TYPE took_seconds histogram\n\
             took_seconds_bucket{le=\"0.0001\"} 4\ntook_seconds_bucket{le=\"0.0025\"} 4\n\
             took_seconds_bucket{le=\"+Inf\"} 6\ntook_seconds_sum 1.25\ntook_seconds_count 6\n"
        );
    }

    #[test]
    fn seconds_are_written_in_full() {
        for (time, text) in [
            (Some(Duration::ZERO), "0"),
            (Some(Duration::from_nanos(20)), "0.00000002"),
            (Some(Duration::from_secs(1_766_520_001)), "1766520001"),
            (None, "+Inf"),
        ] {
            assert_eq!(Seconds(time).to_string(), text);
        }
    }
}
