use std::fmt::Display;

/// Filter determines whether a value should be included in results.
pub trait StringFilter: Send + Sync {
    /// Returns (accepted, score) where score is used for relevance ranking.
    /// Score should be in range [0.0, 1.0] where 1.0 is perfect match.
    fn accept(&self, value: &str) -> (bool, f64);
}

impl<T: StringFilter + ?Sized> StringFilter for Box<T> {
    fn accept(&self, value: &str) -> (bool, f64) {
        (**self).accept(value)
    }
}

#[derive(Default)]
pub struct NoOpSearchMatcher;

impl StringFilter for NoOpSearchMatcher {
    fn accept(&self, _value: &str) -> (bool, f64) {
        (true, 1.0)
    }
}

/// How a label search matches its terms: `ALGORITHM` of the label search commands. The first
/// two are fuzzy and honour `FUZZY_THRESHOLD`; the substring algorithms are not and ignore it.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum SearchAlgorithm {
    JaroWinkler,
    /// The default, as in the Prometheus search API.
    #[default]
    Subsequence,
    /// Values that contain the term, each scoring 1.0.
    Substring,
    /// Values that contain the term, scoring 1.0 for a prefix and less the further right the
    /// term starts.
    SubstringLeft,
    NoOp,
}

impl TryFrom<&str> for SearchAlgorithm {
    type Error = String;
    fn try_from(value: &str) -> Result<Self, Self::Error> {
        let algo = hashify::map_ignore_case!(
            value.as_bytes(),
            SearchAlgorithm,
            "jarowinkler" => SearchAlgorithm::JaroWinkler,
            "jaro-winkler" => SearchAlgorithm::JaroWinkler,
            "subsequence" => SearchAlgorithm::Subsequence,
            "substring" => SearchAlgorithm::Substring,
            "substring_left" => SearchAlgorithm::SubstringLeft,
            "noop" => SearchAlgorithm::NoOp,
        )
        .copied();
        if let Some(algo) = algo {
            Ok(algo)
        } else {
            Err(format!("Unknown search algorithm: {}", value))
        }
    }
}

impl Display for SearchAlgorithm {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SearchAlgorithm::JaroWinkler => write!(f, "jarowinkler"),
            SearchAlgorithm::Subsequence => write!(f, "subsequence"),
            SearchAlgorithm::Substring => write!(f, "substring"),
            SearchAlgorithm::SubstringLeft => write!(f, "substring_left"),
            SearchAlgorithm::NoOp => write!(f, "noop"),
        }
    }
}
