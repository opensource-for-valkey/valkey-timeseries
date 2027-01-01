use std::alloc::{GlobalAlloc, Layout, System};
use std::ptr;
use valkey_module::raw;

/// The alignment the server's allocator actually guarantees. It has plain `malloc`
/// semantics: 16 bytes on 64-bit platforms (libc malloc on macOS, jemalloc on
/// Linux), regardless of allocation size.
const MALLOC_GUARANTEED_ALIGN: usize = 16;

/// The module's [`GlobalAlloc`]: the server's allocator, so the server accounts for the
/// module's memory, with null on failure and every alignment honored.
///
/// It calls the server's `TryAlloc` and `TryCalloc`. `Alloc` and `Calloc`, which
/// `valkey_module::alloc::ValkeyAlloc` uses, stop the server when memory runs out, so
/// `try_reserve` could never report a failure. With null, fallible callers get an error, and
/// infallible ones (`Vec::push`, `Box::new`) still abort, through Rust's `handle_alloc_error`.
///
/// The server aligns blocks to 16 bytes at most, which is too little for a layout such as
/// crossbeam's `CachePadded` (128-byte aligned on aarch64, used inside rayon's scheduler). For
/// those we over-allocate by `align` bytes, round the pointer up, and stash the original
/// pointer in the word just below the returned block so `dealloc` can recover it.
///
/// Growth is `GlobalAlloc`'s default: allocate, copy, free. A failed one leaves the old block
/// as it was.
pub struct AlignedValkeyAlloc;

/// What [`AlignedValkeyAlloc`] allocates through, so tests can make it fail. Layouts have
/// `align <= MALLOC_GUARANTEED_ALIGN`, and both allocating functions return null on failure.
trait Backend {
    unsafe fn alloc(layout: Layout) -> *mut u8;
    unsafe fn alloc_zeroed(layout: Layout) -> *mut u8;
    unsafe fn dealloc(ptr: *mut u8, layout: Layout);
}

/// The server's allocator, or the system's in `enable-system-alloc` builds, which run without
/// a server.
struct ServerBackend;

impl Backend for ServerBackend {
    #[inline]
    unsafe fn alloc(layout: Layout) -> *mut u8 {
        if cfg!(feature = "enable-system-alloc") {
            return unsafe { System.alloc(layout) };
        }
        match unsafe { raw::ValkeyModule_TryAlloc } {
            Some(try_alloc) => {
                let size = rounded_size(layout);
                let block = unsafe { try_alloc(size) };
                if block.is_null() {
                    log_failed_allocation(size);
                }
                block.cast()
            }
            None => allocator_unavailable(),
        }
    }

    #[inline]
    unsafe fn alloc_zeroed(layout: Layout) -> *mut u8 {
        if cfg!(feature = "enable-system-alloc") {
            return unsafe { System.alloc_zeroed(layout) };
        }
        match unsafe { raw::ValkeyModule_TryCalloc } {
            Some(try_calloc) => {
                let size = rounded_size(layout);
                let block = unsafe { try_calloc(1, size) };
                if block.is_null() {
                    log_failed_allocation(size);
                }
                block.cast()
            }
            None => allocator_unavailable(),
        }
    }

    #[inline]
    unsafe fn dealloc(ptr: *mut u8, layout: Layout) {
        if cfg!(feature = "enable-system-alloc") {
            return unsafe { System.dealloc(ptr, layout) };
        }
        match unsafe { raw::ValkeyModule_Free } {
            Some(free) => unsafe { free(ptr.cast()) },
            None => allocator_unavailable(),
        }
    }
}

/// The size rounded up to the alignment, which is how malloc is made to honor it: a block
/// smaller than 16 bytes may be aligned only to its own size.
#[inline]
fn rounded_size(layout: Layout) -> usize {
    layout.pad_to_align().size()
}

/// Names a refused allocation in the server log. When the caller is infallible an abort follows,
/// and Rust reports its size only on stderr, which a server with a `logfile` may not keep.
///
/// Must not allocate through the module. `ValkeyModule_Log` formats into a stack buffer, and takes
/// a null context from any thread; only with `log-format json` does the server itself allocate a
/// little to write the line.
#[cold]
#[inline(never)]
fn log_failed_allocation(size: usize) {
    if let Some(log) = unsafe { raw::ValkeyModule_Log } {
        // SAFETY: static strings, and `size` is the one argument the format names.
        unsafe {
            log(
                ptr::null_mut(),
                c"warning".as_ptr(),
                c"valkey-timeseries: failed to allocate %zu bytes".as_ptr(),
                size,
            )
        };
    }
}

/// Aborts without allocating: the module was called before the server handed over its API, so
/// there is nothing to allocate with. Argument decoding allocates before any load-time check
/// could run, which is why this is found out here.
#[cold]
fn allocator_unavailable() -> ! {
    const MESSAGE: &[u8] = b"Critical error: the Valkey Allocator isn't available.\n";
    // SAFETY: writes a static buffer of the given length to stderr.
    let _ = unsafe { libc::write(libc::STDERR_FILENO, MESSAGE.as_ptr().cast(), MESSAGE.len()) };
    std::process::abort();
}

/// The block to ask the backend for when `layout` is over-aligned, or `None` when it is larger
/// than any layout may be.
///
/// Size + align always leaves room to round up to `align` from a 16-byte-aligned base while
/// keeping one pointer-sized slot below the aligned address.
#[inline]
fn padded_layout(layout: Layout) -> Option<Layout> {
    let size = layout.size().checked_add(layout.align())?;
    Layout::from_size_align(size, MALLOC_GUARANTEED_ALIGN).ok()
}

#[inline]
unsafe fn alloc_with<B: Backend>(layout: Layout) -> *mut u8 {
    if layout.align() <= MALLOC_GUARANTEED_ALIGN {
        return unsafe { B::alloc(layout) };
    }

    let Some(padded) = padded_layout(layout) else {
        return ptr::null_mut();
    };
    let base = unsafe { B::alloc(padded) };
    if base.is_null() {
        return base;
    }

    // `base` is >= 16-byte aligned, so rounding `base + ptr_size` up to `align`
    // ends at most `align` bytes past `base` and the block of `size` bytes stays inside the
    // `size + align` allocation.
    let addr = base as usize + size_of::<*mut u8>();
    let aligned = (addr + layout.align() - 1) & !(layout.align() - 1);
    unsafe { (aligned as *mut *mut u8).sub(1).write(base) };
    aligned as *mut u8
}

#[inline]
unsafe fn alloc_zeroed_with<B: Backend>(layout: Layout) -> *mut u8 {
    if layout.align() <= MALLOC_GUARANTEED_ALIGN {
        return unsafe { B::alloc_zeroed(layout) };
    }
    let block = unsafe { alloc_with::<B>(layout) };
    if !block.is_null() {
        unsafe { block.write_bytes(0, layout.size()) };
    }
    block
}

#[inline]
unsafe fn dealloc_with<B: Backend>(ptr: *mut u8, layout: Layout) {
    if layout.align() <= MALLOC_GUARANTEED_ALIGN {
        return unsafe { B::dealloc(ptr, layout) };
    }
    let Some(padded) = padded_layout(layout) else {
        // Never allocated, so there is nothing to free. An allocator must not panic.
        std::process::abort();
    };
    let base = unsafe { (ptr as *mut *mut u8).sub(1).read() };
    unsafe { B::dealloc(base, padded) };
}

unsafe impl GlobalAlloc for AlignedValkeyAlloc {
    #[inline]
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        unsafe { alloc_with::<ServerBackend>(layout) }
    }

    #[inline]
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        unsafe { alloc_zeroed_with::<ServerBackend>(layout) }
    }

    #[inline]
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { dealloc_with::<ServerBackend>(ptr, layout) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::alloc::System;
    use std::cell::Cell;
    use std::ptr;

    fn layout(size: usize, align: usize) -> Layout {
        Layout::from_size_align(size, align).unwrap()
    }

    /// An allocator with no memory left.
    struct Refusing;

    impl Backend for Refusing {
        unsafe fn alloc(_: Layout) -> *mut u8 {
            ptr::null_mut()
        }

        unsafe fn alloc_zeroed(_: Layout) -> *mut u8 {
            ptr::null_mut()
        }

        unsafe fn dealloc(_: *mut u8, _: Layout) {
            panic!("nothing was allocated");
        }
    }

    thread_local! {
        /// The last block `Recording` handed out, and the last one it was given back.
        static ALLOCATED: Cell<*mut u8> = const { Cell::new(ptr::null_mut()) };
        static FREED: Cell<*mut u8> = const { Cell::new(ptr::null_mut()) };
    }

    /// The system allocator, with plain blocks filled with garbage.
    struct Recording;

    impl Backend for Recording {
        unsafe fn alloc(layout: Layout) -> *mut u8 {
            let block = unsafe { System.alloc(layout) };
            if !block.is_null() {
                unsafe { block.write_bytes(0xAA, layout.size()) };
            }
            ALLOCATED.set(block);
            block
        }

        unsafe fn alloc_zeroed(layout: Layout) -> *mut u8 {
            let block = unsafe { System.alloc_zeroed(layout) };
            ALLOCATED.set(block);
            block
        }

        unsafe fn dealloc(ptr: *mut u8, layout: Layout) {
            FREED.set(ptr);
            unsafe { System.dealloc(ptr, layout) };
        }
    }

    #[test]
    fn a_refused_allocation_is_null() {
        for align in [8, 16, 64, 128, 4096] {
            let layout = layout(100, align);
            assert!(unsafe { alloc_with::<Refusing>(layout) }.is_null());
            assert!(unsafe { alloc_zeroed_with::<Refusing>(layout) }.is_null());
        }
    }

    #[test]
    fn a_padded_size_too_large_is_null() {
        let layout = layout(isize::MAX as usize - 127, 128);
        // A marker `Recording` would overwrite, even with null, if it were called.
        let marker = ptr::dangling_mut();
        ALLOCATED.set(marker);
        assert!(unsafe { alloc_with::<Recording>(layout) }.is_null());
        assert!(unsafe { alloc_zeroed_with::<Recording>(layout) }.is_null());
        assert_eq!(ALLOCATED.get(), marker, "the backend was asked");
    }

    #[test]
    fn over_aligned_blocks_are_aligned_and_freed_by_their_base() {
        for align in [32, 64, 128, 256, 512, 1024, 2048, 4096] {
            for size in [1, 100, 5000] {
                let layout = layout(size, align);
                unsafe {
                    let block = alloc_with::<Recording>(layout);
                    assert_eq!(block as usize % align, 0, "{layout:?}");
                    block.add(size - 1).write(7);
                    dealloc_with::<Recording>(block, layout);
                }
                assert_eq!(FREED.get(), ALLOCATED.get(), "{layout:?}");
            }
        }
    }

    #[test]
    fn zeroed_blocks_are_zero() {
        for align in [8, 128] {
            let layout = layout(1000, align);
            unsafe {
                let block = alloc_zeroed_with::<Recording>(layout);
                let bytes = std::slice::from_raw_parts(block, layout.size());
                assert!(bytes.iter().all(|&b| b == 0), "{layout:?}");
                dealloc_with::<Recording>(block, layout);
            }
        }
    }

    /// A block holding `0..100`.
    unsafe fn filled_block(layout: Layout) -> *mut u8 {
        unsafe {
            let block = AlignedValkeyAlloc.alloc(layout);
            assert!(!block.is_null());
            for i in 0..100 {
                block.add(i).write(i as u8);
            }
            block
        }
    }

    unsafe fn assert_filled(block: *const u8) {
        let bytes = unsafe { std::slice::from_raw_parts(block, 100) };
        assert!(bytes.iter().copied().eq(0..100));
    }

    #[test]
    fn growth_keeps_the_contents() {
        for align in [8, 128] {
            unsafe {
                let block = filled_block(layout(100, align));
                let grown = AlignedValkeyAlloc.realloc(block, layout(100, align), 5000);
                assert_filled(grown);
                AlignedValkeyAlloc.dealloc(grown, layout(5000, align));
            }
        }
    }

    #[test]
    fn a_failed_growth_keeps_the_buffer() {
        let mut buffer: Vec<u8> = (0..100).collect();
        assert!(buffer.try_reserve_exact(1 << 54).is_err());
        assert!(buffer.iter().copied().eq(0..100));

        let old = layout(100, 128);
        unsafe {
            let block = filled_block(old);
            assert!(AlignedValkeyAlloc.realloc(block, old, 1 << 54).is_null());
            assert_filled(block);
            AlignedValkeyAlloc.dealloc(block, old);
        }
    }
}
