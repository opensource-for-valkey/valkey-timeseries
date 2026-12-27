use super::ensure_debug_enabled;
use super::index_memory::reply_with_index_memory;
use crate::commands::fanout_codec::generated::{IndexMemoryRequest, IndexMemoryResponse};
use crate::common::replies::ReplyContext;
use crate::fanout::{
    FanoutClientCommand, FanoutCommandResult, FanoutContext, FanoutTarget, NodeInfo,
};
use crate::series::index::{IndexMemory, db_index_memory_usage, index_memory_by_db};
use std::collections::BTreeSet;
use valkey_module::{Context, Status, ValkeyResult};

/// A node's footprint and the databases it covers: those measured that hold an index.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(super) struct LocalIndexMemory {
    pub memory: IndexMemory,
    pub dbs: Vec<i32>,
}

impl From<LocalIndexMemory> for IndexMemoryResponse {
    fn from(LocalIndexMemory { memory, dbs }: LocalIndexMemory) -> Self {
        Self {
            db_count: memory.db_count as u64,
            term_count: memory.term_count as u64,
            series_count: memory.series_count as u64,
            terms_bytes: memory.terms_bytes as u64,
            postings_bytes: memory.postings_bytes as u64,
            id_to_key_bytes: memory.id_to_key_bytes as u64,
            bookkeeping_bytes: memory.bookkeeping_bytes as u64,
            dbs,
        }
    }
}

impl From<&IndexMemoryResponse> for IndexMemory {
    fn from(resp: &IndexMemoryResponse) -> Self {
        Self {
            db_count: resp.db_count as usize,
            term_count: resp.term_count as usize,
            series_count: resp.series_count as usize,
            terms_bytes: resp.terms_bytes as usize,
            postings_bytes: resp.postings_bytes as usize,
            id_to_key_bytes: resp.id_to_key_bytes as usize,
            bookkeeping_bytes: resp.bookkeeping_bytes as usize,
        }
    }
}

/// This node's label index footprint: `db`'s alone, or every database's summed if `all_dbs`.
pub(super) fn local_index_memory(db: i32, all_dbs: bool) -> LocalIndexMemory {
    if all_dbs {
        let mut local = LocalIndexMemory::default();
        for (db, memory) in index_memory_by_db() {
            local.memory.merge(memory);
            local.dbs.push(db);
        }
        local.dbs.sort_unstable();
        local
    } else {
        let memory = db_index_memory_usage(db);
        let dbs = if memory.db_count > 0 {
            vec![db]
        } else {
            vec![]
        };
        LocalIndexMemory { memory, dbs }
    }
}

/// `TS._DEBUG INDEXMEMORY` across the cluster: one node per shard reports its label index's
/// footprint, and the coordinator sums them. Each node measures the caller's database, which
/// travels in the request header, unless `all_dbs` asks for every database.
///
/// A replica builds its own index from the replication stream, so it holds the same terms and
/// series as its primary and either one answers for the shard. A replica is preferred: walking
/// the term dictionary holds each database's postings read lock for the length of the walk,
/// which stalls that node's index writers, and a replica takes no client writes. The figures
/// can trail the primary by the replication lag, and the stale-id tombstones each node sweeps
/// on its own schedule, so `bookkeeping_bytes` may differ slightly from the primary's.
///
/// Bytes and series are summed over shards, which is exact: each series lives on one shard.
/// `term_count` is summed too, so a term stored on several shards counts once per shard; the
/// reply names it `shardTerms` (see [`reply_with_index_memory`]). Databases are counted as the
/// union of the shards' database numbers, so each counts once however many shards hold it.
#[derive(Default)]
pub struct IndexMemoryFanoutCommand {
    all_dbs: bool,
    memory: IndexMemory,
    dbs: BTreeSet<i32>,
    nodes: usize,
    target: FanoutTarget,
}

impl IndexMemoryFanoutCommand {
    pub fn new(all_dbs: bool, target: FanoutTarget) -> Self {
        Self {
            all_dbs,
            target,
            ..Default::default()
        }
    }
}

crate::fanout::fanout_operation!(INDEX_MEMORY_FANOUT, IndexMemoryFanoutCommand);

impl FanoutClientCommand for IndexMemoryFanoutCommand {
    type Request = IndexMemoryRequest;
    type Response = IndexMemoryResponse;
    type Filter = ();

    fn name() -> &'static str {
        "cmd:index_memory"
    }

    fn filter(&self) {}

    fn parse_filter(_: &IndexMemoryRequest) -> ValkeyResult<()> {
        Ok(())
    }

    /// Walks the index without the GIL: it takes only the postings read locks, which rank
    /// below the GIL, and holds no keys.
    fn get_local_response(
        ctx: &FanoutContext,
        req: IndexMemoryRequest,
        (): (),
    ) -> ValkeyResult<IndexMemoryResponse> {
        // Each node gates its own internals, as it would for a direct TS._DEBUG call.
        ensure_debug_enabled()?;
        Ok(local_index_memory(ctx.db(), req.all_dbs).into())
    }

    fn generate_request(&self) -> IndexMemoryRequest {
        IndexMemoryRequest {
            all_dbs: self.all_dbs,
        }
    }

    fn get_targets(&self, _ctx: &Context) -> FanoutTarget {
        self.target.clone()
    }

    fn on_response(&mut self, resp: Self::Response, _target: &NodeInfo) -> FanoutCommandResult {
        self.merge(&resp);
        Ok(())
    }

    fn reply(&mut self, ctx: &ReplyContext) -> Status {
        reply_with_index_memory(ctx.context(), &self.merged(), self.nodes, true);
        Status::Ok
    }
}

impl IndexMemoryFanoutCommand {
    fn merge(&mut self, resp: &IndexMemoryResponse) {
        self.memory.merge(resp.into());
        self.dbs.extend(resp.dbs.iter().copied());
        self.nodes += 1;
    }

    /// The summed footprint, with `db_count` the number of distinct databases.
    fn merged(&self) -> IndexMemory {
        IndexMemory {
            db_count: self.dbs.len(),
            ..self.memory
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(db_count: usize, terms_bytes: usize, postings_bytes: usize) -> IndexMemory {
        IndexMemory {
            db_count,
            term_count: 10,
            series_count: 4,
            terms_bytes,
            postings_bytes,
            id_to_key_bytes: 100,
            bookkeeping_bytes: 32,
        }
    }

    fn response(memory: IndexMemory, dbs: &[i32]) -> IndexMemoryResponse {
        LocalIndexMemory {
            memory,
            dbs: dbs.to_vec(),
        }
        .into()
    }

    #[test]
    fn response_round_trips() {
        let memory = node(2, 300, 400);
        let resp = response(memory, &[0, 3]);
        assert_eq!(IndexMemory::from(&resp), memory);
        assert_eq!(resp.dbs, [0, 3]);
    }

    #[test]
    fn sizes_and_series_sum_and_databases_count_once() {
        let mut command = IndexMemoryFanoutCommand::default();
        command.merge(&response(node(1, 300, 400), &[0]));
        command.merge(&response(node(2, 50, 60), &[0, 1]));

        assert_eq!(command.nodes, 2);
        assert_eq!(
            command.merged(),
            IndexMemory {
                db_count: 2,
                term_count: 20,
                series_count: 8,
                terms_bytes: 350,
                postings_bytes: 460,
                id_to_key_bytes: 200,
                bookkeeping_bytes: 64,
            }
        );
        assert_eq!(command.merged().total_bytes(), 350 + 460 + 200 + 64);
    }

    #[test]
    fn a_db_without_an_index_is_not_listed() {
        // A database number no other test touches: the index map is process-global.
        const DB: i32 = 0x1d_e4;
        assert_eq!(local_index_memory(DB, false), LocalIndexMemory::default());
    }
}
