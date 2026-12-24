use std::{
    alloc::{GlobalAlloc, Layout},
    mem::ManuallyDrop,
    process, ptr,
    sync::Arc,
};

use crate::memory::TaskMemory;

/// Kept with each block because another tenant may be the one to free it.
type Tag = Option<Arc<TaskMemory>>;

/// Counts memory per tenant, on top of another allocator.
///
/// Must be the `#[global_allocator]` for memory limits to work. Every allocation takes at least 8
/// extra bytes, even outside a tenant.
#[derive(Debug)]
pub struct TenantAlloc<A> {
    inner: A,
}

impl<A> TenantAlloc<A> {
    pub const fn new(inner: A) -> Self {
        Self { inner }
    }
}

// SAFETY: blocks come from `inner`, always with the layout given by `with_tag`.
unsafe impl<A: GlobalAlloc> GlobalAlloc for TenantAlloc<A> {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the tag makes the size non-zero.
        allocate_with(layout, |full| unsafe { self.inner.alloc(full) })
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the tag makes the size non-zero.
        allocate_with(layout, |full| unsafe { self.inner.alloc_zeroed(full) })
    }

    unsafe fn dealloc(&self, block: *mut u8, layout: Layout) {
        let Some((full, offset)) = with_tag(layout) else {
            process::abort();
        };

        // SAFETY: `allocate_with` wrote the tag at `offset`, and the block is not used again.
        let tag = unsafe {
            let tag = tag_slot(block, offset).read();
            self.inner.dealloc(block, full);
            tag
        };

        if let Some(task) = tag {
            task.credit(full.size());
        }
    }

    unsafe fn realloc(&self, block: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let Some((full, offset)) = with_tag(layout) else {
            process::abort();
        };
        let Some((new_full, new_offset)) = Layout::from_size_align(new_size, layout.align())
            .ok()
            .and_then(with_tag)
        else {
            return ptr::null_mut();
        };

        // SAFETY: `allocate_with` wrote the tag at `offset`, and `new_full` has room for it at
        // `new_offset`.
        unsafe {
            // Shrinking would cut the tag off, so it has to be read first.
            let tag = ManuallyDrop::new(tag_slot(block, offset).read());
            let block = self.inner.realloc(block, full, new_full.size());
            if block.is_null() {
                return block;
            }

            if let Some(task) = &*tag {
                task.resize(full.size(), new_full.size());
            }
            tag_slot(block, new_offset).write(ManuallyDrop::into_inner(tag));
            block
        }
    }
}

/// The tag goes last so that blocks keep the address the inner allocator gave them.
#[inline]
fn with_tag(layout: Layout) -> Option<(Layout, usize)> {
    layout.extend(Layout::new::<Tag>()).ok()
}

fn allocate_with(layout: Layout, allocate: impl FnOnce(Layout) -> *mut u8) -> *mut u8 {
    let Some((full, offset)) = with_tag(layout) else {
        return ptr::null_mut();
    };
    let block = allocate(full);
    if block.is_null() {
        return block;
    }

    let tag = TaskMemory::current();
    if let Some(task) = &tag {
        task.charge(full.size());
    }
    // SAFETY: `with_tag` reserved room for an aligned tag at `offset`.
    unsafe { tag_slot(block, offset).write(tag) };
    block
}

#[inline]
fn tag_slot(block: *mut u8, offset: usize) -> *mut Tag {
    block.wrapping_add(offset).cast()
}
