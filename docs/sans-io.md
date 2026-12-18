# Sans-I/O integration boundary

`BulkState` is the pure controller. `BulkLoader` is its synchronous LMDB adapter.
The controller owns batching, operation sequencing, transaction ownership state,
and counts. It performs no allocation, I/O, timing, locking, or callback invocation,
and stores no database handles or key/value slices.

Use `lmdb.BulkState` through the usual module, or import the standalone module:

```zig
const dependency = b.dependency("lmdb", .{ .target = target, .optimize = optimize });
app.root_module.addImport("bulk_state", dependency.module("lmdb_bulk_state"));
```

The standalone module has no LMDB C/libc link dependency. The Zig package still
contains the normal LMDB dependency for the synchronous adapter.

## Driving the controller

```zig
const State = @import("bulk_state");
var state = State.init(.{ .batch_size = 100 });
var action = try state.start(.put);
while (true) {
    switch (action) {
        .done => break,
        .failed => |err| return err,
        // execute is supplied by the application; it returns anyerror!void.
        else => action = try state.complete(execute(action, key, value)),
    }
}
```

An event-loop integration can retain the action, dispatch work, and call
`complete(result)` on completion instead of executing it inline. The controller
never runs the action itself. Keep the put's key/value alive until its `put` action
completes; the controller neither stores nor copies them.

There is one outstanding action at a time. `start` returns `error.Busy` while an
action is pending; unsolicited completion returns `error.UnexpectedCompletion`.
Execute each action exactly once and complete it exactly once, in order. There
are no completion IDs: a host integrating external messages must reject stale or
duplicate replies before delivering them. Serialize access to one controller and
do not change its options during an outstanding request. To cancel, first resolve
the in-flight action, then request `abort`; an acknowledged commit cannot be undone.

| Request | Possible actions | Terminal result |
| --- | --- | --- |
| `put` | `begin`, `put(mode)`, optionally `commit` | `done(null)` or `failed(error)` |
| `flush` | `commit` if a transaction exists | `done(null)` or failure |
| `finish` | optional `commit`, then `sync` | `done(count)` or failure |
| `abort` | `abort` if a transaction exists | `done(null)` or failure |

The `begin` action means begin **and** open the database. A driver must clean up
any partial initialization before reporting failure. `put` modes are `set`,
`append`, and `no_overwrite`; sorted mode takes precedence over no-overwrite, as
before. A skipped no-overwrite duplicate counts as a successful put call.

Commit consumes the handle even on error, matching LMDB `mdb_txn_commit`.
An adapter for a different backend must implement that contract. Failed commits
remove only the current batch from the count. Failed sync preserves committed
progress, so retrying `finish` issues only sync and returns the count once it
succeeds. Put failure retains the transaction and does not increment counts; the
caller can abort explicitly. A backend may have poisoned that transaction, so a
subsequent flush may fail. Successful abort discards the current batch while
preserving earlier committed progress. A failed abort retains ownership for retry.

The LMDB adapter preserves the existing `Environment.sync()` behavior, including
its environment flags; `finish` is not a stronger durability guarantee than those
flags provide. Explicitly disabling sync remains a durability tradeoff.

## Existing API and scheduling

`BulkLoader.init/put/flush/finish/deinit` and `SortedLoader` keep their method
signatures. `BulkLoader.abort()` now permits explicit batch cancellation without
closing the environment. Direct counter-field inspection moves from
`loader.count`/`loader.batch_count` to `loader.state.count`/`loader.state.batch_count`.
Treat the adapter's state and handles as read-only implementation state; drive the
standalone controller if you need to own effect execution yourself.

`SortedLoader` still owns/copies the previous key and validates ordering before
calling the adapter. Its allocator and borrowed-slice lifetime requirements remain.

The adapter remains blocking. Begin can wait for the writer lock; reads can fault
in mapped pages; put can spill pages; commit can write and sync. Execute LMDB work
on an appropriate worker when integrating with an event loop. Preserve LMDB's
transaction thread-affinity rules: do not resume a write transaction on arbitrary
pool threads. `MDB_NOTLS` relaxes reader-slot thread association, not write-transaction
thread affinity. Moving the policy outside I/O does not remove these constraints.

## Why LMDB itself is not a small sans-I/O extraction

Reviewed LMDB 1.0.4, commit `a2a8fb6c51ecbabae051ed2bf0c0230cc3bf9e5a`.
The links below refer to that exact source revision.

| Path | Coupling found in the source |
| --- | --- |
| [`mdb_page_get`](https://github.com/openldap/openldap/blob/a2a8fb6c51ecbabae051ed2bf0c0230cc3bf9e5a/libraries/liblmdb/mdb.c#L7407) | Resolves transaction/ancestor dirty pages and otherwise returns `me_map + page_size * page_number`. Cursor algorithms hold pointers into these pages. A normal memory load can therefore incur disk I/O through a page fault. |
| [`mdb_env_map`](https://github.com/openldap/openldap/blob/a2a8fb6c51ecbabae051ed2bf0c0230cc3bf9e5a/libraries/liblmdb/mdb.c#L5089) | Establishes OS mappings and file size, including writable maps. Mapping lifetime is part of pointer lifetime. |
| [`mdb_page_touch`](https://github.com/openldap/openldap/blob/a2a8fb6c51ecbabae051ed2bf0c0230cc3bf9e5a/libraries/liblmdb/mdb.c#L3030) | Copy-on-write allocation, parent/root updates, dirty state, and live cursor-pointer adjustment happen together. Allocation may return writable mapped storage. |
| [`_mdb_cursor_put`](https://github.com/openldap/openldap/blob/a2a8fb6c51ecbabae051ed2bf0c0230cc3bf9e5a/libraries/liblmdb/mdb.c#L8594) | May spill dirty pages before modifying the tree. Spill calls the same page-flush machinery used by commit, so I/O is not restricted to commit. |
| [`mdb_page_flush`](https://github.com/openldap/openldap/blob/a2a8fb6c51ecbabae051ed2bf0c0230cc3bf9e5a/libraries/liblmdb/mdb.c#L4120) | Traverses and changes dirty-page bookkeeping while issuing platform-specific writes, handling partial/error results and buffer cleanup. |
| [`_mdb_txn_commit`](https://github.com/openldap/openldap/blob/a2a8fb6c51ecbabae051ed2bf0c0230cc3bf9e5a/libraries/liblmdb/mdb.c#L4398) | Merges nested state or saves freelists, flushes pages, synchronizes data, publishes metadata, and ends/aborts the transaction in one synchronous call chain. |
| [`mdb_env_write_meta`](https://github.com/openldap/openldap/blob/a2a8fb6c51ecbabae051ed2bf0c0230cc3bf9e5a/libraries/liblmdb/mdb.c#L4894) | Commit publication is intertwined with mapped metadata writes, memory barriers, file writes, and sync flags. |
| [`mdb_txn_renew0`](https://github.com/openldap/openldap/blob/a2a8fb6c51ecbabae051ed2bf0c0230cc3bf9e5a/libraries/liblmdb/mdb.c#L3300) | Snapshot selection operates on mapped metadata and shared reader tables, TLS, process/thread IDs, and OS mutexes. Writers acquire the shared writer mutex here. |

There are useful internal seams for testing: page lookup/allocation, dirty-page
flush, sync, metadata publication, and lock operations. Replacing these with a
fake platform layer could support targeted fault injection. Intercepting only
`read`/`write`/`fsync` would miss mmap page faults and writable-map stores.

A genuinely resumable storage core would need explicit page ownership/pinning,
a replaceable storage and lock model, and suspended continuations for tree and
commit operations. That changes pointer lifetime and persistence-ordering
assumptions across the implementation. Keeping upstream LMDB intact and testing
our policy separately avoids maintaining that fork.
