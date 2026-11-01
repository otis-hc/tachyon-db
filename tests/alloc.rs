//! Reads in place allocate nothing, measured by counting every allocation
//! this thread makes. Not run under Miri: it needs the system allocator.

#![cfg(not(miri))]
#![allow(
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    reason = "tests report failure by panicking"
)]

use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
};

use tachyon_db::{Db, Options, TableDef, record};

struct Counting;

thread_local! {
    static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
}

#[expect(
    unsafe_code,
    reason = "a global allocator is only safe to call, not define"
)]
// SAFETY: defers to `System`, with the same arguments.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.with(|n| n.set(n.get() + 1));
        // SAFETY: as the caller promised us.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: as the caller promised us.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

fn allocations(f: impl FnOnce()) -> usize {
    let before = ALLOCATIONS.with(Cell::get);
    f();
    ALLOCATIONS.with(Cell::get) - before
}

record! {
    struct Post => PostRef { id: u64, title: String, tags: Vec<String> }
}

const POSTS: TableDef<u64, Post> = TableDef::new("posts");
const ENTRIES: u64 = 2000;

#[test]
fn reads_in_place_do_not_allocate() {
    let db = Db::in_memory(Options::default()).unwrap();
    db.write(|tx| {
        let mut table = tx.open(POSTS)?;
        for id in 0..ENTRIES {
            let post = Post {
                id,
                title: rand::random::<u64>().to_string(),
                tags: vec![id.to_string(); 3],
            };
            table.insert(id, post)?;
        }
        Ok(())
    })
    .unwrap();
    let key = rand::random_range(0..ENTRIES);
    let key_text = key.to_string();
    let lookup = || {
        let rx = db.begin_read();
        let table = rx.open(POSTS).unwrap();
        let entry = table.get_ref(key).unwrap().unwrap();
        let post = entry.value().unwrap();
        assert_eq!(post.id(), key);
        assert_eq!(post.tags().unwrap().get(2).unwrap().unwrap(), key_text);
    };
    // The first lookup on a thread sizes its key buffer.
    lookup();
    assert_eq!(allocations(lookup), 0);

    // A scan seeks once, then steps through pages without allocating.
    let scan = |n: u64| {
        let rx = db.begin_read();
        let table = rx.open(POSTS).unwrap();
        let sum: u64 = table
            .iter()
            .refs()
            .take(usize::try_from(n).unwrap())
            .map(|entry| entry.unwrap().value().unwrap().id())
            .sum();
        assert_eq!(2 * sum, n * (n - 1));
    };
    scan(1);
    assert_eq!(allocations(|| scan(10)), allocations(|| scan(ENTRIES)));
}
