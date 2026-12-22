//! What counts as wrong in the cluster, as kubbot's own checks see it.

use std::collections::BTreeMap;

use jiff::Timestamp;

use crate::firing::{Alert, Labels};
use crate::markdown::{MAX_LIST_BYTES, bullets};

/// Something wrong, as one of the bot's own checks finds it.
pub struct Problem {
    /// Its identity: the check as `alertname`, and what it's about.
    pub labels: Labels,
    /// For people: the alert's text, under its `alertname` as rule alerts read.
    pub summary: String,
}

impl Problem {
    /// It holds until the check no longer finds it. A warning, like the rules' that need a look
    /// but aren't an outage.
    pub fn alert(self, now: Timestamp) -> Alert {
        let mut labels = self.labels;
        labels.insert("severity".to_owned(), "warning".to_owned());
        Alert {
            labels,
            annotations: BTreeMap::from([("summary".to_owned(), self.summary)]),
            starts_at: now,
        }
    }
}

/// `alertname` and the pairs with a value.
pub fn labels(alertname: &str, pairs: &[(&str, Option<&str>)]) -> Labels {
    let pairs = pairs
        .iter()
        .filter_map(|(name, value)| Some(((*name).to_owned(), (*value)?.to_owned())));
    [("alertname".to_owned(), alertname.to_owned())]
        .into_iter()
        .chain(pairs)
        .collect()
}

/// One message listing `lines` under `title`.
pub fn summary(title: &str, lines: &[String]) -> String {
    format!(
        "**{title}:** {}\n\n{}",
        lines.len(),
        bullets(lines, MAX_LIST_BYTES)
    )
}
