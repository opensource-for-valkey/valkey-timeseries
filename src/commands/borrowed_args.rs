//! Command arguments lent to a handler instead of retained for it.
//!
//! The entry point `#[valkey_module_macros::command]` generates calls
//! `valkey_module::decode_args`, which retains every argument into a `Vec<ValkeyString>` and
//! frees each one when the handler returns: two server calls per argument, 770 for a `TS.MADD`
//! of 128 samples. The server keeps the arguments alive for the whole call, so a handler that
//! only reads them needs neither.
//!
//! The generated code names `valkey_module` by path, and the path resolves in the handler's own
//! file. A handler opts in by importing this module under that name and taking [`BorrowedArgs`]:
//!
//! ```ignore
//! use crate::commands::borrowed_args::{self as valkey_module, BorrowedArgs};
//!
//! #[valkey_module_macros::command({ name: "ts.madd", ... })]
//! pub fn ts_madd_cmd(ctx: &Context, args: BorrowedArgs<'_>) -> ValkeyResult { ... }
//! ```
//!
//! The attribute and everything it registers stay as they are. Should the macro come to reach
//! `decode_args` some other way, the handler stops compiling rather than going back to
//! retaining its arguments.

pub use ::valkey_module::*;

use std::marker::PhantomData;
use std::mem::ManuallyDrop;
use std::ops::Deref;
use std::os::raw::c_int;

/// A command's arguments, neither retained nor freed: they belong to the server, which keeps
/// them until the handler returns.
///
/// It reads as a `[ValkeyString]`, so nothing can be moved out of it. A handler that needs an
/// argument after it returns (to block a client, or on another thread) must clone it.
pub struct BorrowedArgs<'a> {
    args: Vec<ManuallyDrop<ValkeyString>>,
    _argv: PhantomData<&'a [*mut raw::RedisModuleString]>,
}

impl Deref for BorrowedArgs<'_> {
    type Target = [ValkeyString];

    fn deref(&self) -> &[ValkeyString] {
        // SAFETY: `ManuallyDrop<T>` is `repr(transparent)` over `T`, so the two slices have the
        // same layout, and a shared slice cannot drop its elements.
        unsafe { std::slice::from_raw_parts(self.args.as_ptr().cast(), self.args.len()) }
    }
}

/// Takes the place of `valkey_module::decode_args` in a file that imports this module as
/// `valkey_module`: an item declared here wins over one the glob above brings in.
///
/// Only for the entry point the attribute generates, which passes the server's own `argv` and
/// drops the result before it returns.
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub fn decode_args<'a>(
    ctx: *mut raw::RedisModuleCtx,
    argv: *mut *mut raw::RedisModuleString,
    argc: c_int,
) -> BorrowedArgs<'a> {
    let args = if argv.is_null() {
        Vec::new()
    } else {
        // SAFETY: the server passes `argc` valid pointers, live for the whole call.
        unsafe { std::slice::from_raw_parts(argv, argc as usize) }
            .iter()
            .map(|&arg| ManuallyDrop::new(ValkeyString::from_redis_module_string(ctx, arg)))
            .collect()
    };
    BorrowedArgs {
        args,
        _argv: PhantomData,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ptr;

    /// No server is loaded here, so a retain or a free would panic on the missing API pointer.
    #[test]
    fn arguments_are_neither_retained_nor_freed() {
        let mut strings = [0u8; 3];
        let mut argv: Vec<*mut raw::RedisModuleString> = strings
            .iter_mut()
            .map(|s| ptr::from_mut(s).cast())
            .collect();

        let args = decode_args(ptr::null_mut(), argv.as_mut_ptr(), argv.len() as c_int);

        let lent: Vec<_> = args.iter().map(|arg| arg.inner).collect();
        assert_eq!(lent, argv);
        drop(args);
    }

    #[test]
    fn a_null_argv_is_no_arguments() {
        assert!(decode_args(ptr::null_mut(), ptr::null_mut(), 0).is_empty());
    }
}
