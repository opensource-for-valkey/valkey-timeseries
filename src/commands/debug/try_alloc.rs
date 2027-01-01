//! `TS._DEBUG TRY_ALLOC`: asks the module's allocator for one block, to show what it does when
//! memory runs out.

use crate::commands::CommandArgIterator;
use crate::common::replies::reply_with_str;
use std::alloc::{Layout, alloc, alloc_zeroed, dealloc};
use valkey_module::{Context, NextArg, ValkeyError, ValkeyResult};

/// The largest request meant to succeed.
const MAX_GRANTED: usize = 1 << 20;
/// The smallest request meant to be refused: more than the allocator grants on any platform we
/// test. A size in between could be granted, and zeroing it would touch every page on the main
/// thread.
const MIN_REFUSED: usize = 1 << 50;

const DEFAULT_ALIGN: usize = 8;
/// The largest alignment: the server is asked for the size plus the alignment, so an unbounded
/// one would get around [`MAX_GRANTED`].
const MAX_ALIGN: usize = 4096;

/// Allocates `bytes` through the global allocator and frees them, replying `OK`, or an error
/// naming the size when the allocator refused. `ZEROED` asks for zeroed memory, which takes a
/// separate path through the server.
///
/// TS._DEBUG TRY_ALLOC <bytes> [ALIGN <n>] [ZEROED]
pub(super) fn try_alloc(ctx: &Context, args: &mut CommandArgIterator) -> ValkeyResult<()> {
    let bytes = next_usize(args)?;
    let mut align = DEFAULT_ALIGN;
    if args
        .next_if(|arg| arg.eq_ignore_ascii_case(b"align"))
        .is_some()
    {
        align = next_usize(args)?;
    }
    let zeroed = args
        .next_if(|arg| arg.eq_ignore_ascii_case(b"zeroed"))
        .is_some();
    args.done()?;

    if bytes == 0 {
        return Err(ValkeyError::Str("TSDB: TRY_ALLOC needs at least one byte"));
    }
    let layout = Layout::from_size_align(bytes, align)
        .map_err(|_| ValkeyError::Str("TSDB: TRY_ALLOC got an invalid size or alignment"))?;
    if align > MAX_ALIGN {
        return Err(ValkeyError::String(format!(
            "TSDB: TRY_ALLOC takes an alignment of at most {MAX_ALIGN}"
        )));
    }
    if bytes > MAX_GRANTED && bytes < MIN_REFUSED {
        return Err(ValkeyError::String(format!(
            "TSDB: TRY_ALLOC takes at most {MAX_GRANTED} bytes, or at least {MIN_REFUSED} to test a refusal"
        )));
    }

    // SAFETY: the layout's size is not zero.
    let block = unsafe {
        if zeroed {
            alloc_zeroed(layout)
        } else {
            alloc(layout)
        }
    };
    // Without `black_box` the optimizer removes an allocation that is only compared with null,
    // and the probe would always succeed.
    let block = std::hint::black_box(block);
    if block.is_null() {
        return Err(ValkeyError::String(format!(
            "TSDB: TRY_ALLOC cannot allocate {bytes} bytes"
        )));
    }
    // SAFETY: allocated above with the same layout.
    unsafe { dealloc(block, layout) };
    reply_with_str(ctx, "OK");
    Ok(())
}

fn next_usize(args: &mut CommandArgIterator) -> ValkeyResult<usize> {
    usize::try_from(args.next_u64()?)
        .map_err(|_| ValkeyError::Str("TSDB: TRY_ALLOC got a number out of range"))
}
