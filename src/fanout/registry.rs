use super::fanout_command::FanoutCommand;
use super::fanout_context::FanoutContext;
use super::serialization::{Deserialized, Serializable, Serialized};
use crate::fanout::{FanoutError, FanoutResult};
use ahash::AHashMap;
use std::sync::LazyLock;
use valkey_module::{ValkeyError, ValkeyResult};

/// Type-erased function pointer for executing a fanout operation.
/// This allows us to store different fanout operations with different
/// Request/Response types in the same registry.
///
/// Called with the GIL *not* held; request decoding and response encoding run
/// outside it, and the operation takes it only for its keyspace/index work.
pub(super) type RequestHandlerCallback = fn(&FanoutContext, &[u8], &mut Vec<u8>) -> FanoutResult;

/// A registered operation, as a receiving node runs it.
#[derive(Clone, Copy)]
pub(crate) struct RegisteredOperation {
    /// [`FanoutCommand::name`], the key it is registered under.
    pub(super) name: &'static str,
    pub(super) run: RequestHandlerCallback,
    /// [`FanoutCommand::cancellable`]: whether a request past its time budget may be
    /// dropped unrun, or stopped between read batches.
    pub(super) cancellable: bool,
}

#[cfg(test)]
impl RegisteredOperation {
    pub(crate) fn name(&self) -> &'static str {
        self.name
    }
}

/// Every operation a node answers, each declared next to its command with
/// [`fanout_operation!`]. An entry is a constructor rather than the [`RegisteredOperation`]
/// itself: [`FanoutCommand::name`] and [`FanoutCommand::cancellable`] are trait methods, which
/// a `static` initializer cannot call.
#[linkme::distributed_slice]
pub(crate) static FANOUT_OPERATIONS: [fn() -> RegisteredOperation] = [..];

/// Declares a [`FanoutCommand`] as an operation this node answers; see [`FANOUT_OPERATIONS`].
/// Place it next to the command's `impl`:
///
/// ```ignore
/// fanout_operation!(MGET_FANOUT, MGetFanoutCommand);
/// ```
///
/// The first argument names the generated `static`. A command without a declaration is still
/// sent, and its remote peers reject it as having no handler. The local share does not look
/// the operation up, so it still runs: a local-only fan-out can succeed where a cluster-wide
/// one fails. `exec_command` asserts the declaration in debug builds.
macro_rules! fanout_operation {
    ($ident:ident, $ty:ty) => {
        #[linkme::distributed_slice(crate::fanout::FANOUT_OPERATIONS)]
        static $ident: fn() -> crate::fanout::RegisteredOperation =
            crate::fanout::registered_operation::<$ty>;
    };
}
pub(crate) use fanout_operation;

/// The [`FANOUT_OPERATIONS`] entry of `OP`; see [`fanout_operation!`].
pub(crate) fn registered_operation<OP>() -> RegisteredOperation
where
    OP: FanoutCommand,
    OP::Request: Serializable,
    OP::Response: Serializable,
{
    RegisteredOperation {
        name: OP::name(),
        run: request_handler::<OP>,
        cancellable: OP::cancellable(),
    }
}

fn request_handler<OP>(ctx: &FanoutContext, req_buf: &[u8], dest: &mut Vec<u8>) -> FanoutResult
where
    OP: FanoutCommand,
    OP::Request: Serializable,
    OP::Response: Serializable,
{
    match OP::Request::deserialize(req_buf) {
        Ok(request) => {
            let response = answer_peer::<OP>(ctx, request)?;
            response.serialize(dest);
        }
        Err(e) => {
            let msg = format!("Failed to deserialize {} fanout request: {e}", OP::name());
            return Err(FanoutError::serialization(&msg));
        }
    }
    Ok(())
}

/// Answer a request another node sent: its filter is parsed here, from the text it carries.
pub(crate) fn answer_peer<OP: FanoutCommand>(
    ctx: &FanoutContext,
    request: OP::Request,
) -> ValkeyResult<OP::Response> {
    let filter = OP::parse_filter(&request)?;
    OP::get_local_response(ctx, request, filter)
}

type Registry = AHashMap<&'static str, RegisteredOperation>;

/// [`FANOUT_OPERATIONS`] by name, built on first use and never changed after: the error
/// names an operation declared twice.
static FANOUT_REGISTRY: LazyLock<Result<Registry, String>> =
    LazyLock::new(|| build_registry(&FANOUT_OPERATIONS));

fn build_registry(operations: &[fn() -> RegisteredOperation]) -> Result<Registry, String> {
    let mut registry = Registry::with_capacity(operations.len());
    for make in operations {
        let op = make();
        if registry.insert(op.name, op).is_some() {
            return Err(format!("Operation '{}' is already registered", op.name));
        }
    }
    Ok(registry)
}

/// Builds the registry, failing if an operation is declared twice. Called at module load,
/// so that a duplicate fails the load rather than the first request.
pub(crate) fn validate_fanout_operations() -> ValkeyResult<()> {
    match &*FANOUT_REGISTRY {
        Ok(_) => Ok(()),
        Err(msg) => Err(ValkeyError::String(msg.clone())),
    }
}

pub(super) fn get_fanout_request_handler(name: &str) -> Option<RegisteredOperation> {
    FANOUT_REGISTRY.as_ref().ok()?.get(name).copied()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn op(name: &'static str) -> RegisteredOperation {
        RegisteredOperation {
            name,
            run: |_, _, _| Ok(()),
            cancellable: true,
        }
    }

    /// Every operation the module sends, by wire name: a peer answers only the names it has
    /// registered. Kept apart from the declarations, so that one left out or dropped fails here
    /// rather than on a peer; a renamed one also fails, as it would against an older peer.
    const EXPECTED_OPERATIONS: [&str; 12] = [
        "cmd:card",
        "cmd:debug_metrics",
        "cmd:index_memory",
        "cmd:index_query",
        "cmd:label_search",
        "cmd:label_stats",
        "cmd:label_totals",
        "cmd:mdel",
        "cmd:mget",
        "cmd:mrange",
        "cmd:query_labels",
        "cmd:string_pool_stats",
    ];

    #[test]
    fn declared_operations_register() {
        validate_fanout_operations().unwrap();
        let mut declared: Vec<&str> = FANOUT_OPERATIONS.iter().map(|make| make().name).collect();
        declared.sort_unstable();
        assert_eq!(declared, EXPECTED_OPERATIONS);
        for name in EXPECTED_OPERATIONS {
            assert!(get_fanout_request_handler(name).is_some(), "{name}");
        }
        assert!(get_fanout_request_handler("no such operation").is_none());
    }

    #[test]
    fn an_operation_declared_twice_is_refused() {
        let Err(err) = build_registry(&[|| op("a"), || op("b"), || op("a")]) else {
            panic!("a duplicate name was accepted");
        };
        assert!(err.contains("'a'"), "{err}");
    }
}
