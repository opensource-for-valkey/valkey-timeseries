use super::generated::{
    LabelSearchRequest, LabelTotalsRequest, MDelRequest,
    MetaDateRangeFilter as FanoutMetaDateRangeFilter, MetaQueryRequest, MultiGetRequest,
    MultiRangeRequest, QueryLabelsRequest, StatsRequest,
};
use crate::commands::command_parser::validate_selector_list;
use crate::error_consts;
use crate::fanout::serialization::{Deserialized, Serialized};
use crate::labels::filters::SelectorList;
use crate::series::DateRange;
use crate::series::request_types::MetaDateRangeFilter;
use prost::Message;
use valkey_module::{ValkeyError, ValkeyResult};

/// A fan-out request message that carries the client's `FILTER`.
pub trait FilterMessage: Message + Default {
    /// The selectors as the client wrote them.
    fn filter_texts(&self) -> &[String];
}

macro_rules! filter_messages {
    ($($message:ty),+ $(,)?) => {
        $(impl FilterMessage for $message {
            fn filter_texts(&self) -> &[String] {
                &self.filters
            }
        })+
    };
}

filter_messages!(
    LabelSearchRequest,
    LabelTotalsRequest,
    MDelRequest,
    MetaQueryRequest,
    MultiGetRequest,
    MultiRangeRequest,
    QueryLabelsRequest,
    StatsRequest,
);

/// A fan-out request and its filter, parsed. Only the message is sent: the coordinator's own
/// share uses the filter parsed from the client's command, and a peer parses the message's
/// texts as it decodes the request, before it takes the module lock.
///
/// `REQUIRED` refuses a request with no filter. Commands choose it by name, with
/// [`RequiredFilter`] or [`OptionalFilter`].
#[derive(Debug)]
pub struct WithFilter<M, const REQUIRED: bool> {
    pub message: M,
    pub filter: SelectorList,
}

pub type RequiredFilter<M> = WithFilter<M, true>;
pub type OptionalFilter<M> = WithFilter<M, false>;

impl<M: FilterMessage, const REQUIRED: bool> Serialized for WithFilter<M, REQUIRED> {
    fn serialize(&self, dest: &mut Vec<u8>) {
        self.message.serialize(dest)
    }
}

impl<M: FilterMessage, const REQUIRED: bool> Deserialized for WithFilter<M, REQUIRED> {
    fn deserialize(buf: &[u8]) -> ValkeyResult<Self> {
        let message = M::deserialize(buf)?;
        let texts = message.filter_texts();
        let filter = if REQUIRED {
            parse_required_selectors(texts)?
        } else {
            parse_selectors(texts)?
        };
        Ok(Self { message, filter })
    }
}

/// The selectors of a fan-out request, parsed from the text the client sent, by the parser the
/// coordinator ran, and refused as the coordinator would if they bound nothing. No texts is no
/// `FILTER`: a command that requires one uses [`parse_required_selectors`].
fn parse_selectors(texts: &[String]) -> ValkeyResult<SelectorList> {
    let mut selectors = SelectorList::default();
    for text in texts {
        selectors.push(text)?;
    }
    if !selectors.is_empty() {
        validate_selector_list(&selectors)?;
    }
    Ok(selectors)
}

/// [`parse_selectors`] for a command that requires a `FILTER`. An empty list is an error and
/// never "every series": `TS.MDEL` deletes what this selects.
fn parse_required_selectors(texts: &[String]) -> ValkeyResult<SelectorList> {
    if texts.is_empty() {
        return Err(ValkeyError::Str(error_consts::MISSING_FILTER));
    }
    parse_selectors(texts)
}

impl From<MetaDateRangeFilter> for FanoutMetaDateRangeFilter {
    fn from(value: MetaDateRangeFilter) -> Self {
        match value {
            MetaDateRangeFilter::Includes(r) => FanoutMetaDateRangeFilter {
                start: r.start,
                end: r.end,
                exclude: false,
            },
            MetaDateRangeFilter::Excludes(r) => FanoutMetaDateRangeFilter {
                start: r.start,
                end: r.end,
                exclude: true,
            },
        }
    }
}

impl From<FanoutMetaDateRangeFilter> for MetaDateRangeFilter {
    fn from(value: FanoutMetaDateRangeFilter) -> Self {
        let range = DateRange {
            start: value.start,
            end: value.end,
        };
        if value.exclude {
            MetaDateRangeFilter::Excludes(range)
        } else {
            MetaDateRangeFilter::Includes(range)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::command_parser::{LabelStatsOptions, QueryLabelsOptions};
    use crate::commands::label_search_utils::LabelNameSearchArgs;
    use crate::commands::ts_card_fanout_command::CardFanoutCommand;
    use crate::commands::ts_label_search_fanout_command::LabelSearchFanoutCommand;
    use crate::commands::ts_labelstats_fanout_command::LabelStatsFanoutCommand;
    use crate::commands::ts_labelstats_totals_fanout_command::LabelTotalsFanoutCommand;
    use crate::commands::ts_mdel_fanout_command::MDelFanoutCommand;
    use crate::commands::ts_mget_fanout_command::MGetFanoutCommand;
    use crate::commands::ts_mrange_fanout_command::MRangeFanoutCommand;
    use crate::commands::ts_queryindex_fanout_command::QueryIndexFanoutCommand;
    use crate::commands::ts_querylabels_fanout_command::QueryLabelsFanoutCommand;
    use crate::fanout::{FANOUT_OPERATIONS, FanoutClientCommand};
    use crate::parser::series_selector::parse_series_selector;
    use crate::series::request_types::{MGetRequest, MRangeOptions, MatchFilterOptions};
    use proptest::prelude::*;

    fn texts(texts: &[&str]) -> Vec<String> {
        texts.iter().map(ToString::to_string).collect()
    }

    #[test]
    fn selectors_parse_as_written() {
        let sent = texts(&[r#"cpu{host=~"a(?:b+)?" or env!="prod", job="x"}"#, "l!=a"]);
        let parsed = parse_required_selectors(&sent).unwrap();
        assert_eq!(parsed.texts(), sent);
        let direct: Vec<_> = sent
            .iter()
            .map(|t| parse_series_selector(t).unwrap())
            .collect();
        assert_eq!(*parsed, *direct);

        // `append` keeps each text beside its selector too.
        let mut appended = parse_selectors(&sent[..1]).unwrap();
        appended.append(parsed);
        assert_eq!(appended.texts(), [&sent[..1], &sent].concat());
        assert_eq!(*appended, [&direct[..1], &direct].concat());
    }

    /// A shard must not read a missing or broken filter list as "no filter".
    #[test]
    fn a_required_filter_is_never_dropped() {
        for sent in [
            &[][..],
            &[""],
            &["   "],
            &["{"],
            &["a=b", "{"],
            &["{}"],
            &["l!=a"],
            &[r#"{l=~".*"}"#],
        ] {
            assert!(parse_required_selectors(&texts(sent)).is_err(), "{sent:?}");
        }
    }

    /// Each command that requires a `FILTER` refuses a request without a valid one, so
    /// `TS.MDEL` never deletes without a filter.
    #[test]
    fn a_shard_refuses_a_required_filter_that_is_absent_or_broken() {
        fn check<OP: FanoutClientCommand, M: FilterMessage>(message: impl Fn(Vec<String>) -> M) {
            for sent in [&[][..], &[""], &["{"], &["{}"], &["l!=a"], &["a=b", "{"]] {
                let sent = texts(sent);
                let expected = parse_required_selectors(&sent).unwrap_err().to_string();
                let mut bytes = Vec::new();
                message(sent).serialize(&mut bytes);
                let refused = OP::Request::deserialize(&bytes).err().unwrap();
                assert_eq!(refused.to_string(), expected, "{}", OP::name());
            }
        }
        check::<MDelFanoutCommand, _>(|filters| MDelRequest {
            filters,
            ..Default::default()
        });
        check::<MGetFanoutCommand, _>(|filters| MultiGetRequest {
            filters,
            ..Default::default()
        });
        check::<MRangeFanoutCommand, _>(|filters| MultiRangeRequest {
            filters,
            ..Default::default()
        });
        check::<QueryIndexFanoutCommand, _>(|filters| MetaQueryRequest {
            filters,
            ..Default::default()
        });
    }

    /// The coordinator's own share keeps the filter it parsed and each shard parses the text it
    /// is sent. Both must select the same series, so each command has to send all of its filter.
    #[test]
    fn a_shard_parses_the_filter_the_coordinator_uses() {
        fn check<OP, M, const REQUIRED: bool>(command: OP, parsed: &SelectorList) -> &'static str
        where
            OP: FanoutClientCommand<Request = WithFilter<M, REQUIRED>>,
            M: FilterMessage,
        {
            let request = command.generate_request();
            let kept = &request.filter;
            assert!(std::ptr::eq(&**kept, &**parsed), "{}: a copy", OP::name());

            let mut bytes = Vec::new();
            request.serialize(&mut bytes);
            let sent = OP::Request::deserialize(&bytes).unwrap().filter;
            assert_eq!(*sent, **parsed, "{}", OP::name());
            assert_eq!(sent.texts(), parsed.texts(), "{}", OP::name());
            OP::name()
        }
        let parsed = parse_selectors(&texts(&[
            r#"cpu{host=~"a(?:b+)?" or env!="prod", job="x"}"#,
            "l=(a,b)",
        ]))
        .unwrap();
        let filters = || parsed.clone();
        let matching = || MatchFilterOptions {
            matchers: filters(),
            ..Default::default()
        };
        let stats = || LabelStatsOptions {
            filters: filters(),
            ..Default::default()
        };
        let search = LabelNameSearchArgs {
            series_filter: matching(),
            ..Default::default()
        };
        let mget = MGetRequest {
            filters: filters(),
            ..Default::default()
        };
        let mrange = MRangeOptions {
            filters: filters(),
            ..Default::default()
        };
        let labels = QueryLabelsOptions {
            matchers: filters(),
            ..Default::default()
        };
        let mut listed = vec![
            check(CardFanoutCommand::new(matching(), vec![]), &parsed),
            check(QueryIndexFanoutCommand::new(matching(), vec![]), &parsed),
            check(MDelFanoutCommand::new(filters(), None, vec![]), &parsed),
            check(LabelStatsFanoutCommand::new(stats()), &parsed),
            check(LabelTotalsFanoutCommand::new(stats(), false), &parsed),
            check(MGetFanoutCommand::new(mget), &parsed),
            check(MRangeFanoutCommand::new(mrange), &parsed),
            check(QueryLabelsFanoutCommand::new(labels), &parsed),
            check(LabelSearchFanoutCommand::new(search).unwrap(), &parsed),
            // These have no filter.
            "cmd:string_pool_stats",
            "cmd:index_memory",
            "cmd:debug_metrics",
        ];
        let mut declared: Vec<_> = FANOUT_OPERATIONS.iter().map(|op| op().name()).collect();
        listed.sort_unstable();
        declared.sort_unstable();
        assert_eq!(listed, declared, "add each new operation to this test");
    }

    #[test]
    fn an_optional_filter_may_be_absent_but_not_broken() {
        assert!(parse_selectors(&[]).unwrap().is_empty());
        for sent in [&["a=b", ""][..], &["{}"], &["l!=a"]] {
            assert!(parse_selectors(&texts(sent)).is_err(), "{sent:?}");
        }
    }

    proptest! {
        /// A panic aborts the server, and both the client and a peer choose this text.
        #[test]
        fn no_selector_text_panics(
            text in any::<String>(),
            pattern in r"([\[\]:^\\{},QEpPx1a<>é()?*|&-]|\[:|:\]|\\[pPxQ]){0,12}",
        ) {
            let quoted = pattern.replace('\\', r"\\");
            let _ = parse_selectors(&[text]);
            let _ = parse_selectors(&[format!(r#"{{l=~"{quoted}"}}"#)]);
        }
    }
}
