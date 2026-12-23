use std::{
    alloc::{GlobalAlloc, Layout},
    ptr,
    sync::Arc,
};

use crate::tenant::Account;

/// Kept with each block because another tenant may be the one to free it.
type Owner = Option<Arc<Account>>;

/// Must be the `#[global_allocator]` for memory limits to work.
#[derive(Debug)]
pub struct TenantAlloc<A> {
    inner: A,
}

impl<A> TenantAlloc<A> {
    pub const fn new(inner: A) -> Self {
        Self { inner }
    }
}

// SAFETY: blocks come from `inner`, always with the layout given by `with_owner`.
unsafe impl<A: GlobalAlloc> GlobalAlloc for TenantAlloc<A> {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the owner makes the size non-zero.
        allocate_with(layout, |full| unsafe { self.inner.alloc(full) })
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the owner makes the size non-zero.
        allocate_with(layout, |full| unsafe { self.inner.alloc_zeroed(full) })
    }

    unsafe fn dealloc(&self, block: *mut u8, layout: Layout) {
        let (full, offset) = with_owner(layout).expect("layout was valid when allocated");
        // SAFETY: `allocate_with` placed the owner and the offset, and the block is not used again.
        let owner = unsafe {
            let owner = owner_slot(block).read();
            self.inner.dealloc(block.sub(offset), full);
            owner
        };
        if let Some(account) = owner {
            account.credit(layout.size());
        }
    }

    unsafe fn realloc(&self, block: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let (full, offset) = with_owner(layout).expect("layout was valid when allocated");
        let Some((new_full, _)) = Layout::from_size_align(new_size, layout.align())
            .ok()
            .and_then(with_owner)
        else {
            return ptr::null_mut();
        };
        // SAFETY: the alignment is unchanged, so the owner and offset are still where
        // `allocate_with` placed them.
        unsafe {
            let base = self.inner.realloc(block.sub(offset), full, new_full.size());
            if base.is_null() {
                return base;
            }
            let block = base.add(offset);
            if let Some(account) = &*owner_slot(block) {
                account.charge(new_size);
                account.credit(layout.size());
            }
            block
        }
    }
}

fn with_owner(layout: Layout) -> Option<(Layout, usize)> {
    Layout::new::<Owner>().extend(layout).ok()
}

fn allocate_with(layout: Layout, allocate: impl FnOnce(Layout) -> *mut u8) -> *mut u8 {
    let Some((full, offset)) = with_owner(layout) else {
        return ptr::null_mut();
    };
    let base = allocate(full);
    if base.is_null() {
        return base;
    }
    let owner = Account::current();
    if let Some(account) = &owner {
        account.charge(layout.size());
    }
    // SAFETY: `with_owner` reserved `offset` bytes, enough for an aligned owner.
    unsafe {
        let block = base.add(offset);
        owner_slot(block).write(owner);
        block
    }
}

fn owner_slot(block: *mut u8) -> *mut Owner {
    block.cast::<Owner>().wrapping_sub(1)
}
