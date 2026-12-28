use crate::commands::fanout_codec::EnvelopeError;
use crate::common::forkless::SAVE_IN_PROGRESS;
use crate::error_consts;
use crate::fanout::cluster_map::{NodeHealth, NodeInfo};
use prost::Message;
use std::time::Duration;
use valkey_module::{ValkeyError, ValkeyResult};

/// Fanout error. Designed mostly for compactness since it's sent over the wire.
#[derive(Clone, PartialEq, Eq)]
pub struct FanoutError {
    pub kind: ErrorKind,

    /// Extra context about error
    pub message: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
#[repr(u8)]
pub enum ErrorKind {
    /// Invalid cluster message
    InvalidMessage = 0,

    /// A cluster node was unreachable.
    NodeUnreachable = 1,

    /// One or more of the nodes in the cluster did not respond to the request in time.
    Timeout = 2,

    /// Unknown message type.
    UnknownMessageType = 3,

    Permissions = 4,

    /// The user does not have access to one or more keys required to fulfill the request.
    KeyPermissions = 5,

    /// Error during serialization or deserialization of the request or response.
    Serialization = 6,

    BadRequestId = 7,

    Internal = 8,

    /// The cluster topology changed between the sending of a request and its
    /// receipt: the requester's cluster-map fingerprint did not match the
    /// receiver's. The aggregate result would be inconsistent, so the fanout
    /// fails fast, and the requester invalidates its cluster map.
    ClusterMapMismatch = 9,

    /// The message header demanded envelope features (required_features bits)
    /// this node does not support. Rejecting explicitly lets a newer peer fail
    /// fast (or degrade) instead of this node silently mis-processing the
    /// message.
    UnsupportedFeatures = 10,

    /// The request selected a database that is not available on this node.
    InvalidDb = 11,

    /// A node rejected its share because its fan-out work queue was full. Retryable.
    /// A peer too old to know this kind reports it as an invalid message.
    Busy = 12,

    /// A node's database was exchanged by `SWAPDB` while its share was being read, on every
    /// attempt the read makes. Retryable. A peer too old to know this kind reports it as an
    /// invalid message.
    DatabaseSwapped = 13,

    /// A node answered a liveness probe by saying it no longer tracks the request, and its
    /// share's answer never arrived. The share is gone, so waiting for it any longer is
    /// pointless. A peer too old to know this kind reports it as an invalid message.
    AnswerLost = 14,

    /// A node refused a write share because a forkless save running there hasn't captured the
    /// series it would write (`common::forkless::SAVE_IN_PROGRESS`). Retryable, and replied to
    /// the client as it is, a `TRYAGAIN` error, which cluster clients retry. A peer too old to
    /// know this kind reports it as an invalid message.
    ForklessSave = 15,

    Custom = 255,
}

impl ErrorKind {
    /// Every kind, in the order `TS._DEBUG METRICS fanout` reports `fanout_errors_<kind>_total`.
    pub(crate) const ALL: [ErrorKind; 17] = [
        ErrorKind::InvalidMessage,
        ErrorKind::NodeUnreachable,
        ErrorKind::Timeout,
        ErrorKind::UnknownMessageType,
        ErrorKind::Permissions,
        ErrorKind::KeyPermissions,
        ErrorKind::Serialization,
        ErrorKind::BadRequestId,
        ErrorKind::Internal,
        ErrorKind::ClusterMapMismatch,
        ErrorKind::UnsupportedFeatures,
        ErrorKind::InvalidDb,
        ErrorKind::Busy,
        ErrorKind::DatabaseSwapped,
        ErrorKind::AnswerLost,
        ErrorKind::ForklessSave,
        ErrorKind::Custom,
    ];

    /// This kind's position in [`Self::ALL`]: the index of its error counter. Exhaustive, so a
    /// new kind cannot compile without a counter.
    pub(crate) const fn metric_index(self) -> usize {
        match self {
            ErrorKind::InvalidMessage => 0,
            ErrorKind::NodeUnreachable => 1,
            ErrorKind::Timeout => 2,
            ErrorKind::UnknownMessageType => 3,
            ErrorKind::Permissions => 4,
            ErrorKind::KeyPermissions => 5,
            ErrorKind::Serialization => 6,
            ErrorKind::BadRequestId => 7,
            ErrorKind::Internal => 8,
            ErrorKind::ClusterMapMismatch => 9,
            ErrorKind::UnsupportedFeatures => 10,
            ErrorKind::InvalidDb => 11,
            ErrorKind::Busy => 12,
            ErrorKind::DatabaseSwapped => 13,
            ErrorKind::AnswerLost => 14,
            ErrorKind::ForklessSave => 15,
            ErrorKind::Custom => 16,
        }
    }

    /// This kind's name in its metric, `fanout_errors_<name>_total`.
    pub(crate) const fn metric_name(self) -> &'static str {
        match self {
            ErrorKind::InvalidMessage => "invalid_message",
            ErrorKind::NodeUnreachable => "node_unreachable",
            ErrorKind::Timeout => "timeout",
            ErrorKind::UnknownMessageType => "unknown_message_type",
            ErrorKind::Permissions => "permissions",
            ErrorKind::KeyPermissions => "key_permissions",
            ErrorKind::Serialization => "serialization",
            ErrorKind::BadRequestId => "bad_request_id",
            ErrorKind::Internal => "internal",
            ErrorKind::ClusterMapMismatch => "cluster_map_mismatch",
            ErrorKind::UnsupportedFeatures => "unsupported_features",
            ErrorKind::InvalidDb => "invalid_db",
            ErrorKind::Busy => "busy",
            ErrorKind::DatabaseSwapped => "database_swapped",
            ErrorKind::AnswerLost => "answer_lost",
            ErrorKind::ForklessSave => "forkless_save",
            ErrorKind::Custom => "custom",
        }
    }
}

pub(super) const PERMISSIONS_ERROR: &str = "Permission denied";
pub(super) const KEY_PERMISSIONS_ERROR: &str = "User does not have access to one or more keys";
pub(super) const UNKNOWN_MESSAGE_TYPE_ERROR: &str = "Unknown message type.";
pub(super) const SERIALIZATION_ERROR: &str = "Serialization error";
pub(super) const BAD_REQUEST_ID_ERROR: &str = "Bad request id";
pub(super) const TIMEOUT_ERROR: &str = "A multi-shard command failed because at least one shard did not reply within the given timeframe.";
pub(super) const NODE_UNREACHABLE_ERROR: &str = "Cluster node unreachable";
/// How many unanswered shards a timeout reply names.
const MAX_NAMED_SILENT_NODES: usize = 3;
/// Refusal to fan out from inside MULTI or a script: the command would have to block.
pub(super) const FANOUT_BLOCKING_DENIED: &str = "Cannot execute in MULTI or Lua context";
pub(super) const INTERNAL_ERROR: &str = "Internal error";
pub(super) const INVALID_MESSAGE_ERROR: &str = "Invalid cluster message";
pub(super) const CLUSTER_MAP_MISMATCH_ERROR: &str =
    "A multi-shard command failed because the cluster topology has changed";
pub(super) const UNSUPPORTED_FEATURES_ERROR: &str = "A multi-shard command failed because a peer requires fanout features this node does not support";
pub(super) const INVALID_DB_ERROR: &str = "Invalid database";
pub(super) const BUSY_ERROR: &str =
    "A multi-shard command failed because a node has too many fanout requests queued; retry later";

impl ErrorKind {
    /// An outcome the client sees and can act on (a denial, a busy or swapped
    /// shard, a deadline), as opposed to a fault. A client can cause one per
    /// shard on every command it issues, so these log at debug. A cluster-map
    /// mismatch is not one: it reports a topology change an operator should see.
    pub fn is_client_visible(self) -> bool {
        matches!(
            self,
            Self::KeyPermissions
                | Self::Permissions
                | Self::Busy
                | Self::DatabaseSwapped
                | Self::ForklessSave
                | Self::Timeout
        )
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::InvalidMessage => INVALID_MESSAGE_ERROR,
            Self::Permissions => PERMISSIONS_ERROR,
            Self::KeyPermissions => KEY_PERMISSIONS_ERROR,
            Self::UnknownMessageType => UNKNOWN_MESSAGE_TYPE_ERROR,
            Self::Serialization => SERIALIZATION_ERROR,
            Self::BadRequestId => BAD_REQUEST_ID_ERROR,
            Self::Timeout => TIMEOUT_ERROR,
            Self::NodeUnreachable => NODE_UNREACHABLE_ERROR,
            Self::Internal => INTERNAL_ERROR,
            Self::ClusterMapMismatch => CLUSTER_MAP_MISMATCH_ERROR,
            Self::UnsupportedFeatures => UNSUPPORTED_FEATURES_ERROR,
            Self::InvalidDb => INVALID_DB_ERROR,
            Self::Busy => BUSY_ERROR,
            Self::DatabaseSwapped => error_consts::DATABASE_SWAPPED_DURING_READ,
            Self::AnswerLost => error_consts::FANOUT_ANSWER_LOST,
            Self::ForklessSave => SAVE_IN_PROGRESS,
            Self::Custom => "Custom error",
        }
    }
}

pub type FanoutResult<T = ()> = Result<T, FanoutError>;

impl FanoutError {
    pub fn timeout() -> FanoutError {
        ErrorKind::Timeout.into()
    }

    /// The deadline passed with the remote shares at `silent` (addresses) still unanswered.
    /// At most [`MAX_NAMED_SILENT_NODES`] are named, so a reply stays short on a large cluster.
    pub fn timeout_waiting_for(silent: &[String]) -> FanoutError {
        if silent.is_empty() {
            return Self::timeout();
        }
        let named = silent[..silent.len().min(MAX_NAMED_SILENT_NODES)].join(", ");
        let more = silent.len().saturating_sub(MAX_NAMED_SILENT_NODES);
        let message = if more > 0 {
            format!("{TIMEOUT_ERROR} No reply from {named} and {more} more")
        } else {
            format!("{TIMEOUT_ERROR} No reply from {named}")
        };
        Self {
            kind: ErrorKind::Timeout,
            message,
        }
    }

    pub fn serialization<S: Into<String>>(description: S) -> Self {
        Self {
            message: description.into(),
            kind: ErrorKind::Serialization,
        }
    }

    pub fn key_permissions(description: String) -> Self {
        Self {
            message: description,
            kind: ErrorKind::KeyPermissions,
        }
    }

    pub fn invalid_message() -> Self {
        ErrorKind::InvalidMessage.into()
    }

    pub fn cluster_map_mismatch() -> Self {
        ErrorKind::ClusterMapMismatch.into()
    }

    pub fn unsupported_features() -> Self {
        ErrorKind::UnsupportedFeatures.into()
    }

    #[cfg(test)]
    pub fn invalid_db() -> Self {
        ErrorKind::InvalidDb.into()
    }

    pub fn busy() -> Self {
        ErrorKind::Busy.into()
    }

    /// `node` cannot be reached, because of `health` (which may be worse than the cluster
    /// map's view of it: a send that failed means the link is down, whatever the map says).
    pub fn node_unreachable(node: &NodeInfo, health: NodeHealth) -> Self {
        Self {
            kind: ErrorKind::NodeUnreachable,
            message: format!(
                "{}: node {} {}",
                error_consts::FANOUT_SHARD_UNREACHABLE,
                node.socket_address,
                health.reason()
            ),
        }
    }

    /// `node` is flagged healthy by the cluster map but did not answer a liveness probe within
    /// `timeout`: it is as good as unreachable, so this has that kind and its prefix.
    pub fn node_silent(node: &NodeInfo, timeout: Duration) -> Self {
        Self {
            kind: ErrorKind::NodeUnreachable,
            message: format!(
                "{}: node {} did not answer a liveness probe within {} ms",
                error_consts::FANOUT_SHARD_UNREACHABLE,
                node.socket_address,
                timeout.as_millis()
            ),
        }
    }

    /// `node` answered a liveness probe saying it no longer tracks the request, and the answer
    /// to its share never arrived.
    pub fn answer_lost(node: &NodeInfo) -> Self {
        Self {
            kind: ErrorKind::AnswerLost,
            message: format!(
                "{}: node {} no longer tracks the request and its answer never arrived",
                error_consts::FANOUT_ANSWER_LOST,
                node.socket_address
            ),
        }
    }

    pub fn custom<S: Into<String>>(description: S) -> Self {
        Self {
            message: description.into(),
            kind: ErrorKind::Custom,
        }
    }

    pub fn serialize(&self, buf: &mut Vec<u8>) {
        let wire = EnvelopeError {
            kind: u64::from(self.kind as u8),
            message: self.message.clone(),
        };
        buf.reserve(wire.encoded_len());
        wire.encode_raw(buf);
    }

    /// Decodes an error reply. A kind this node does not know, from a newer peer,
    /// is reported as an invalid message and keeps its text.
    ///
    /// An empty buffer is valid: it is what `InvalidMessage` with no text encodes to.
    pub fn deserialize(buf: &[u8]) -> ValkeyResult<Self> {
        let wire = EnvelopeError::decode(buf)
            .map_err(|_| ValkeyError::Str("Failed to decode fanout error"))?;
        let kind = u8::try_from(wire.kind)
            .ok()
            .and_then(|kind| ErrorKind::try_from(kind).ok())
            .unwrap_or(ErrorKind::InvalidMessage);
        Ok(Self {
            kind,
            message: wire.message,
        })
    }
}

impl TryFrom<u8> for ErrorKind {
    type Error = ValkeyError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(ErrorKind::InvalidMessage),
            1 => Ok(ErrorKind::NodeUnreachable),
            2 => Ok(ErrorKind::Timeout),
            3 => Ok(ErrorKind::UnknownMessageType),
            4 => Ok(ErrorKind::Permissions),
            5 => Ok(ErrorKind::KeyPermissions),
            6 => Ok(ErrorKind::Serialization),
            7 => Ok(ErrorKind::BadRequestId),
            8 => Ok(ErrorKind::Internal),
            9 => Ok(ErrorKind::ClusterMapMismatch),
            10 => Ok(ErrorKind::UnsupportedFeatures),
            11 => Ok(ErrorKind::InvalidDb),
            12 => Ok(ErrorKind::Busy),
            13 => Ok(ErrorKind::DatabaseSwapped),
            14 => Ok(ErrorKind::AnswerLost),
            15 => Ok(ErrorKind::ForklessSave),
            255 => Ok(ErrorKind::Custom),
            _ => {
                let msg = format!("Invalid error kind: {value}");
                Err(ValkeyError::String(msg))
            }
        }
    }
}

impl From<ErrorKind> for FanoutError {
    fn from(kind: ErrorKind) -> Self {
        Self {
            kind,
            message: String::new(),
        }
    }
}

impl core::fmt::Display for ErrorKind {
    fn fmt(&self, fmt: &mut core::fmt::Formatter) -> Result<(), core::fmt::Error> {
        write!(fmt, "{}", self.as_str())
    }
}

impl core::fmt::Debug for FanoutError {
    fn fmt(&self, fmt: &mut core::fmt::Formatter) -> Result<(), core::fmt::Error> {
        fmt.debug_struct("FanoutError")
            .field("kind", &self.kind)
            .field(
                "message",
                &if self.message.is_empty() {
                    self.kind.as_str()
                } else {
                    self.message.as_str()
                },
            )
            .finish()
    }
}

impl core::fmt::Display for FanoutError {
    fn fmt(&self, fmt: &mut core::fmt::Formatter) -> Result<(), core::fmt::Error> {
        if self.message.is_empty() {
            write!(fmt, "{}", self.kind.as_str())
        } else {
            write!(fmt, "{}", self.message)
        }
    }
}

impl core::error::Error for FanoutError {
    fn description(&self) -> &str {
        if self.message.is_empty() {
            return self.kind.as_str();
        }
        &self.message
    }
    fn cause(&self) -> Option<&dyn core::error::Error> {
        None
    }
}

/// Converts an error string into a structured Error object.
/// Maps known error strings to specific ErrorKind variants,
/// or falls back to a general Failed error with the original message.
fn convert_from_string(err: &str) -> FanoutError {
    if err.is_empty() {
        return ErrorKind::Internal.into();
    }

    // `valkey_module`'s blanket `From<E: Error> for ValkeyError` prefixes "ERR ".
    // A shard-side error round-trips FanoutError -> ValkeyError -> FanoutError, so
    // strip that prefix before classifying; otherwise a known error string (e.g. a
    // key-permission denial) would be misclassified as a generic `Custom` error.
    let err = err.strip_prefix("ERR ").unwrap_or(err);

    match err {
        INVALID_MESSAGE_ERROR => ErrorKind::InvalidMessage.into(),
        KEY_PERMISSIONS_ERROR => ErrorKind::KeyPermissions.into(),
        PERMISSIONS_ERROR => ErrorKind::Permissions.into(),
        INTERNAL_ERROR => ErrorKind::Internal.into(),
        CLUSTER_MAP_MISMATCH_ERROR => ErrorKind::ClusterMapMismatch.into(),
        UNSUPPORTED_FEATURES_ERROR => ErrorKind::UnsupportedFeatures.into(),
        INVALID_DB_ERROR => ErrorKind::InvalidDb.into(),
        BUSY_ERROR => ErrorKind::Busy.into(),
        SAVE_IN_PROGRESS => ErrorKind::ForklessSave.into(),
        error_consts::DATABASE_SWAPPED_DURING_READ => ErrorKind::DatabaseSwapped.into(),
        NODE_UNREACHABLE_ERROR => ErrorKind::NodeUnreachable.into(),
        UNKNOWN_MESSAGE_TYPE_ERROR => ErrorKind::UnknownMessageType.into(),
        SERIALIZATION_ERROR => FanoutError::serialization(String::new()),
        BAD_REQUEST_ID_ERROR => ErrorKind::BadRequestId.into(),
        TIMEOUT_ERROR => ErrorKind::Timeout.into(),
        // A share that stopped between batches at its deadline. The client gets the canonical
        // timeout reply either way; the text only says why in this node's log.
        error_consts::FANOUT_REQUESTER_GAVE_UP => FanoutError {
            kind: ErrorKind::Timeout,
            message: err.to_string(),
        },
        error_consts::COMMAND_DESERIALIZATION_ERROR => ErrorKind::Serialization.into(),
        error_consts::NO_CLUSTER_NODES_AVAILABLE => ErrorKind::NodeUnreachable.into(),
        // Names the node, so matched by prefix; the text is kept.
        _ if err.starts_with(error_consts::FANOUT_SHARD_UNREACHABLE) => FanoutError {
            kind: ErrorKind::NodeUnreachable,
            message: err.to_string(),
        },
        // Names the node too: matched by prefix, text kept.
        _ if err.starts_with(error_consts::FANOUT_ANSWER_LOST) => FanoutError {
            kind: ErrorKind::AnswerLost,
            message: err.to_string(),
        },
        error_consts::KEY_READ_PERMISSION_ERROR => ErrorKind::KeyPermissions.into(),
        // A read-permission denial for one of the matched keys. Keep the detailed
        // message so the client sees *why* the multi-shard command failed closed
        // instead of a generic aggregate error.
        error_consts::PERMISSION_DENIED => FanoutError::key_permissions(err.to_string()),
        error_consts::ACL_USER_UNAVAILABLE
        | error_consts::ACL_USER_NAME_NOT_UTF8
        | error_consts::DB_PERMISSION_ERROR => FanoutError {
            kind: ErrorKind::Permissions,
            message: err.to_string(),
        },
        _ => FanoutError::custom(err.to_string()),
    }
}

impl From<&str> for FanoutError {
    fn from(value: &str) -> Self {
        convert_from_string(value)
    }
}

impl From<String> for FanoutError {
    fn from(value: String) -> Self {
        convert_from_string(&value)
    }
}

impl From<ValkeyError> for FanoutError {
    fn from(value: ValkeyError) -> Self {
        match value {
            ValkeyError::Str(msg) => convert_from_string(msg),
            ValkeyError::String(err) => convert_from_string(&err),
            _ => FanoutError {
                kind: ErrorKind::Internal,
                message: value.to_string(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error_consts;

    /// Every per-kind table agrees with `ALL`, so a new kind cannot be registered in some of
    /// them and not others: its wire code, counter slot, metric name and text all line up.
    #[test]
    fn every_kind_is_registered_in_every_table() {
        let mut names = std::collections::HashSet::new();
        for (index, kind) in ErrorKind::ALL.iter().copied().enumerate() {
            assert_eq!(kind.metric_index(), index, "{kind:?}");
            assert_eq!(ErrorKind::try_from(kind as u8).unwrap(), kind);
            assert!(
                names.insert(kind.metric_name()),
                "duplicate metric name for {kind:?}"
            );
            assert!(!kind.as_str().is_empty(), "{kind:?}");
        }
        // Every wire code that decodes is in `ALL`.
        for code in 0..=u8::MAX {
            if let Ok(kind) = ErrorKind::try_from(code) {
                assert!(ErrorKind::ALL.contains(&kind), "{kind:?}");
            }
        }
    }

    #[test]
    fn shard_side_setup_failures_are_classified() {
        let user = FanoutError::from(ValkeyError::Str(error_consts::ACL_USER_UNAVAILABLE));
        assert_eq!(user.kind, ErrorKind::Permissions);
        assert!(user.to_string().contains("does not exist or is disabled"));
        let db = FanoutError::from(ValkeyError::Str(INVALID_DB_ERROR));
        assert_eq!(db.kind, ErrorKind::InvalidDb);
        let denied = FanoutError::from(ValkeyError::Str(error_consts::DB_PERMISSION_ERROR));
        assert_eq!(denied.kind, ErrorKind::Permissions);
        assert_eq!(denied.to_string(), error_consts::DB_PERMISSION_ERROR);
        let nodes = FanoutError::from(ValkeyError::Str(error_consts::NO_CLUSTER_NODES_AVAILABLE));
        assert_eq!(nodes.kind, ErrorKind::NodeUnreachable);
    }
    use prost::encoding::{WireType, encode_key, encode_varint};
    use valkey_module::ValkeyError;

    #[test]
    fn metric_index_is_the_position_in_all() {
        for (i, kind) in ErrorKind::ALL.into_iter().enumerate() {
            assert_eq!(kind.metric_index(), i, "{kind:?}");
        }
        let mut names: Vec<_> = ErrorKind::ALL.iter().map(|k| k.metric_name()).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(
            names.len(),
            ErrorKind::ALL.len(),
            "metric names must be unique"
        );
    }

    #[test]
    fn test_fanout_error_constructors() {
        let error = FanoutError::custom("test failure".to_string());
        assert_eq!(error.kind, ErrorKind::Custom);
        assert_eq!(error.message, "test failure");

        let error = FanoutError::serialization("serialization issue".to_string());
        assert_eq!(error.kind, ErrorKind::Serialization);
        assert_eq!(error.message, "serialization issue");

        let error = FanoutError::key_permissions("key access denied".to_string());
        assert_eq!(error.kind, ErrorKind::KeyPermissions);
        assert_eq!(error.message, "key access denied");

        let error = FanoutError::invalid_db();
        assert_eq!(error.kind, ErrorKind::InvalidDb);
        assert!(error.message.is_empty());
    }

    #[test]
    fn test_fanout_error_display() {
        // Error with a message
        let error = FanoutError::custom("custom message".to_string());
        assert_eq!(format!("{error}"), "custom message");

        // Error without a message
        let error = FanoutError {
            kind: ErrorKind::Internal,
            message: String::new(),
        };
        assert_eq!(format!("{error}"), "Internal error");
    }

    #[test]
    fn test_fanout_error_error_trait() {
        // Test with an empty message
        let error = FanoutError::timeout();
        assert_eq!(error.to_string(), TIMEOUT_ERROR);
    }

    #[test]
    fn test_serialize_deserialize_with_message() {
        let original = FanoutError::custom("test error message".to_string());
        let mut buf = Vec::new();
        original.serialize(&mut buf);

        assert_eq!(original, FanoutError::deserialize(&buf).unwrap());
    }

    #[test]
    fn test_serialize_deserialize_empty_message() {
        let original = FanoutError {
            kind: ErrorKind::Timeout,
            message: String::new(),
        };
        let mut buf = Vec::new();
        original.serialize(&mut buf);

        assert_eq!(original, FanoutError::deserialize(&buf).unwrap());
    }

    #[test]
    fn test_serialize_deserialize_all_error_kinds() {
        let error_kinds = [
            ErrorKind::InvalidMessage,
            ErrorKind::NodeUnreachable,
            ErrorKind::Timeout,
            ErrorKind::UnknownMessageType,
            ErrorKind::Permissions,
            ErrorKind::KeyPermissions,
            ErrorKind::Serialization,
            ErrorKind::BadRequestId,
            ErrorKind::Internal,
            ErrorKind::ClusterMapMismatch,
            ErrorKind::UnsupportedFeatures,
            ErrorKind::InvalidDb,
            ErrorKind::Busy,
            ErrorKind::DatabaseSwapped,
            ErrorKind::AnswerLost,
            ErrorKind::ForklessSave,
            ErrorKind::Custom,
        ];

        for kind in &error_kinds {
            let original = FanoutError {
                kind: *kind,
                message: format!("test message for {kind:?}"),
            };
            let mut buf = Vec::new();
            original.serialize(&mut buf);

            assert_eq!(original, FanoutError::deserialize(&buf).unwrap());
        }
    }

    /// The kind with no text encodes to nothing, so an empty buffer is that error.
    #[test]
    fn test_deserialize_empty_buffer() {
        let original = FanoutError::invalid_message();
        let mut buf = Vec::new();
        original.serialize(&mut buf);
        assert!(buf.is_empty());
        assert_eq!(FanoutError::deserialize(&buf).unwrap(), original);
    }

    fn encode_raw_error(kind: u64, message: &[u8]) -> Vec<u8> {
        let mut buf = Vec::new();
        encode_key(1, WireType::Varint, &mut buf);
        encode_varint(kind, &mut buf);
        encode_key(2, WireType::LengthDelimited, &mut buf);
        encode_varint(message.len() as u64, &mut buf);
        buf.extend_from_slice(message);
        buf
    }

    /// A kind added by a newer peer reaches us as an invalid message with its text
    /// intact. Values past a u8 must not truncate onto a known kind: 2^32 + 4 is
    /// not `Permissions`.
    #[test]
    fn test_unknown_kind_keeps_message() {
        for kind in [16, 151, 254, 256, (1 << 32) + 4, u64::MAX] {
            let error = FanoutError::deserialize(&encode_raw_error(kind, b"text")).unwrap();
            assert_eq!(error.kind, ErrorKind::InvalidMessage, "kind {kind}");
            assert_eq!(error.message, "text");
        }
    }

    /// A newer peer's extra fields are skipped.
    #[test]
    fn test_unknown_error_fields_are_ignored() {
        let mut buf = encode_raw_error(ErrorKind::Busy as u64, b"text");
        encode_key(50, WireType::Varint, &mut buf);
        encode_varint(1, &mut buf);

        let error = FanoutError::deserialize(&buf).unwrap();
        assert_eq!(error.kind, ErrorKind::Busy);
        assert_eq!(error.message, "text");
    }

    #[test]
    fn test_deserialize_rejects_invalid_utf8_message() {
        let buf = encode_raw_error(0, &[0xFF, 0xFE, 0xFD]);
        assert!(FanoutError::deserialize(&buf).is_err());
    }

    #[test]
    fn test_deserialize_rejects_truncated_message() {
        let mut buf = encode_raw_error(0, b"short");
        buf.truncate(buf.len() - 1);
        assert!(FanoutError::deserialize(&buf).is_err());
    }

    #[test]
    fn test_from_str() {
        // Test known error constants
        let error = FanoutError::from(error_consts::COMMAND_DESERIALIZATION_ERROR);
        assert_eq!(error.kind, ErrorKind::Serialization);
        assert_eq!(error.message, "");

        let error = FanoutError::from(error_consts::NO_CLUSTER_NODES_AVAILABLE);
        assert_eq!(error.kind, ErrorKind::NodeUnreachable);
        assert_eq!(error.message, "");

        let error = FanoutError::from(error_consts::KEY_READ_PERMISSION_ERROR);
        assert_eq!(error.kind, ErrorKind::KeyPermissions);
        assert_eq!(error.message, "");

        // Test unknown error
        let error = FanoutError::from("unknown error message");
        assert_eq!(error.kind, ErrorKind::Custom);
        assert_eq!(error.message, "unknown error message");

        // Test empty string
        let error = FanoutError::from("");
        assert_eq!(error.kind, ErrorKind::Internal);
        assert_eq!(error.message, "");
    }

    #[test]
    fn test_from_valkey_error() {
        let valkey_error = ValkeyError::Str("test error");
        let fanout_error = FanoutError::from(valkey_error);
        assert_eq!(fanout_error.kind, ErrorKind::Custom);
        assert_eq!(fanout_error.message, "test error");

        let valkey_error = ValkeyError::String("another test".to_string());
        let fanout_error = FanoutError::from(valkey_error);
        assert_eq!(fanout_error.kind, ErrorKind::Custom);
        assert_eq!(fanout_error.message, "another test");

        // Test with a known error constant
        let valkey_error = ValkeyError::Str(error_consts::COMMAND_DESERIALIZATION_ERROR);
        let fanout_error: FanoutError = valkey_error.into();
        assert_eq!(fanout_error.kind, ErrorKind::Serialization);
        assert_eq!(fanout_error.message, "");
    }

    #[test]
    fn test_convert_from_string_edge_cases() {
        // Test specific error constants
        assert_eq!(
            convert_from_string(PERMISSIONS_ERROR).kind,
            ErrorKind::Permissions
        );
        assert_eq!(
            convert_from_string(UNKNOWN_MESSAGE_TYPE_ERROR).kind,
            ErrorKind::UnknownMessageType
        );
        assert_eq!(
            convert_from_string(SERIALIZATION_ERROR).kind,
            ErrorKind::Serialization
        );
        assert_eq!(
            convert_from_string(BAD_REQUEST_ID_ERROR).kind,
            ErrorKind::BadRequestId
        );
        assert_eq!(convert_from_string(TIMEOUT_ERROR).kind, ErrorKind::Timeout);
        assert_eq!(
            convert_from_string(NODE_UNREACHABLE_ERROR).kind,
            ErrorKind::NodeUnreachable
        );
        assert_eq!(
            convert_from_string(INTERNAL_ERROR).kind,
            ErrorKind::Internal
        );
        assert_eq!(
            convert_from_string(INVALID_DB_ERROR).kind,
            ErrorKind::InvalidDb
        );
    }

    /// A shard whose read kept seeing `SWAPDB` fails the fan-out with a retryable kind and its
    /// own message, not the generic aggregate error. The shard's `ValkeyError` reaches here
    /// directly for the local share and with an "ERR " prefix after the RPC round trip.
    #[test]
    fn a_swapped_database_is_classified_as_retryable() {
        let message = error_consts::DATABASE_SWAPPED_DURING_READ;
        for error in [
            FanoutError::from(ValkeyError::Str(message)),
            convert_from_string(&format!("ERR {message}")),
        ] {
            assert_eq!(error.kind, ErrorKind::DatabaseSwapped);
            assert_eq!(error.to_string(), message);
        }
    }

    /// A shard whose forkless save refused its share fails the fan-out with its own `TRYAGAIN`,
    /// which cluster clients retry, not the generic aggregate error, which none do. The share's
    /// `ValkeyError` reaches here directly for the local share and with an "ERR " prefix after
    /// the RPC round trip.
    #[test]
    fn a_forkless_save_refusal_stays_a_tryagain() {
        for error in [
            FanoutError::from(ValkeyError::Str(SAVE_IN_PROGRESS)),
            convert_from_string(&format!("ERR {SAVE_IN_PROGRESS}")),
        ] {
            assert_eq!(error.kind, ErrorKind::ForklessSave);
            assert!(error.kind.is_client_visible());
            assert_eq!(error.to_string(), SAVE_IN_PROGRESS);
            assert!(error.to_string().starts_with("TRYAGAIN "));
        }
    }

    /// A share abandoned between batches at its deadline is a timeout, not a shard failure, so
    /// the fan-out answers with the timeout error and counts it as one. The text stays for the
    /// logs, which would otherwise claim a shard did not reply.
    #[test]
    fn an_abandoned_share_is_classified_as_a_timeout() {
        let message = error_consts::FANOUT_REQUESTER_GAVE_UP;
        for error in [
            FanoutError::from(ValkeyError::Str(message)),
            convert_from_string(&format!("ERR {message}")),
        ] {
            assert_eq!(error.kind, ErrorKind::Timeout);
            assert_eq!(error.to_string(), message);
        }
    }

    fn remote(port: u16, health: NodeHealth) -> NodeInfo {
        use crate::fanout::cluster_map::{NodeLocation, NodeRole, SocketAddress};
        use std::net::{IpAddr, Ipv4Addr};
        NodeInfo {
            id: Default::default(),
            shard_id: Default::default(),
            socket_address: SocketAddress {
                primary_endpoint: IpAddr::V4(Ipv4Addr::new(10, 0, 0, 7)),
                port,
            },
            role: NodeRole::Primary,
            location: NodeLocation::Remote,
            health,
        }
    }

    /// The reply names the node and why it cannot be reached, and keeps its kind if it is
    /// ever turned into a string and back (it is matched by prefix, since it names the node).
    #[test]
    fn an_unreachable_shard_names_its_node() {
        let node = remote(7002, NodeHealth::PossiblyFailed);
        let error = FanoutError::node_unreachable(&node, node.health);
        assert_eq!(error.kind, ErrorKind::NodeUnreachable);
        assert_eq!(
            error.to_string(),
            "TSDB: a multi-shard command failed because a shard has no reachable node: \
             node 10.0.0.7:7002 is not answering (flagged fail?)"
        );
        for text in [error.to_string(), format!("ERR {error}")] {
            let parsed = convert_from_string(&text);
            assert_eq!(parsed.kind, ErrorKind::NodeUnreachable);
            assert_eq!(parsed.to_string(), error.to_string());
        }
        let failed = FanoutError::node_unreachable(&node, NodeHealth::Failed);
        assert!(
            failed
                .to_string()
                .ends_with("node 10.0.0.7:7002 has failed (flagged fail)")
        );
    }

    fn node_at(port: u16) -> NodeInfo {
        remote(port, NodeHealth::Healthy)
    }

    /// A node that stopped answering probes is unreachable, whatever the cluster map says of
    /// it, and the reply says how long it was given.
    #[test]
    fn silent_node_text() {
        let e = FanoutError::node_silent(&node_at(7002), Duration::from_millis(1000));
        assert_eq!(e.kind, ErrorKind::NodeUnreachable);
        assert!(
            e.message
                .starts_with(error_consts::FANOUT_SHARD_UNREACHABLE)
        );
        assert!(
            e.message
                .ends_with(":7002 did not answer a liveness probe within 1000 ms")
        );
        // It keeps its kind and text if it goes through a string and back.
        for text in [e.to_string(), format!("ERR {e}")] {
            let parsed = convert_from_string(&text);
            assert_eq!(parsed.kind, ErrorKind::NodeUnreachable);
            assert_eq!(parsed.message, e.message);
        }
    }

    /// A node that lost track of its share says so, and the text is kept when it comes back
    /// from a shard as a string, since it names the node.
    #[test]
    fn answer_lost_text_and_round_trip() {
        let e = FanoutError::answer_lost(&node_at(7002));
        assert_eq!(e.kind, ErrorKind::AnswerLost);
        assert!(e.message.starts_with(error_consts::FANOUT_ANSWER_LOST));
        assert!(
            e.message
                .ends_with(":7002 no longer tracks the request and its answer never arrived")
        );
        assert_eq!(
            e.message,
            "TSDB: a multi-shard command failed because a node lost track of its share: \
             node 10.0.0.7:7002 no longer tracks the request and its answer never arrived"
        );
        let parsed = FanoutError::from(e.message.as_str());
        assert_eq!(parsed.kind, ErrorKind::AnswerLost);
        assert_eq!(parsed.message, e.message); // prefix parse keeps text
        assert_eq!(FanoutError::from(format!("ERR {e}")), e);
        assert_eq!(ErrorKind::try_from(14u8).unwrap(), ErrorKind::AnswerLost);
        assert!(!ErrorKind::AnswerLost.is_client_visible());
        assert_eq!(ErrorKind::AnswerLost.metric_name(), "answer_lost");
        assert_eq!(ErrorKind::AnswerLost.metric_index(), 14);
        assert_eq!(ErrorKind::Custom.metric_index(), 16);
        assert_eq!(ErrorKind::ALL.len(), 17);
    }

    #[test]
    fn a_timeout_names_at_most_three_silent_shards() {
        assert_eq!(
            FanoutError::timeout_waiting_for(&[]),
            FanoutError::timeout()
        );
        let silent: Vec<String> = (1..=5).map(|i| format!("10.0.0.{i}:7000")).collect();
        let one = FanoutError::timeout_waiting_for(&silent[..1]);
        assert_eq!(one.kind, ErrorKind::Timeout);
        assert_eq!(
            one.to_string(),
            format!("{TIMEOUT_ERROR} No reply from 10.0.0.1:7000")
        );
        let five = FanoutError::timeout_waiting_for(&silent);
        assert_eq!(
            five.to_string(),
            format!(
                "{TIMEOUT_ERROR} No reply from 10.0.0.1:7000, 10.0.0.2:7000, 10.0.0.3:7000 and 2 more"
            )
        );
    }

    #[test]
    fn test_error_kind_repr_u8() {
        // Test that the repr(u8) values match what we expect
        assert_eq!(ErrorKind::InvalidMessage as u8, 0);
        assert_eq!(ErrorKind::NodeUnreachable as u8, 1);
        assert_eq!(ErrorKind::Timeout as u8, 2);
        assert_eq!(ErrorKind::UnknownMessageType as u8, 3);
        assert_eq!(ErrorKind::Permissions as u8, 4);
        assert_eq!(ErrorKind::KeyPermissions as u8, 5);
        assert_eq!(ErrorKind::Serialization as u8, 6);
        assert_eq!(ErrorKind::BadRequestId as u8, 7);
        assert_eq!(ErrorKind::Internal as u8, 8);
        assert_eq!(ErrorKind::ClusterMapMismatch as u8, 9);
        assert_eq!(ErrorKind::UnsupportedFeatures as u8, 10);
        assert_eq!(ErrorKind::InvalidDb as u8, 11);
        assert_eq!(ErrorKind::Busy as u8, 12);
        assert_eq!(ErrorKind::DatabaseSwapped as u8, 13);
        assert_eq!(ErrorKind::AnswerLost as u8, 14);
        assert_eq!(ErrorKind::ForklessSave as u8, 15);
        assert_eq!(ErrorKind::Custom as u8, 255);
    }
}
