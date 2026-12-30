# Partial process outcomes

A process can finish producing one file before it finishes its work. For example, rustc writes a library’s metadata while it still has machine code to generate. Cargo could start compiling dependent crates as soon as the wrapper receives that file.

Today the wrapper can wait for the compiler to finish, or the driver can [start another process](https://github.com/tangramdotdev/packages/pull/432) whose command takes the file and whose outcome returns it immediately. Checking in the file gives the driver a handle. Sending its ID to the wrapper skips the relationship Tangram needs to let the wrapper retrieve it.

## Proposed Rust API

The driver publishes a named, immutable part of its own outcome. The caller supplies the artifact handle. Tangram identifies the producer from the calling process.

```rust
tg::process::publish("metadata", metadata.into()).await?;
```

The wrapper waits on the compiler process it spawned. A cache hit can use the final outcome directly.

```rust
if !compiler.cached().unwrap_or(false)
    && let Some(metadata) = compiler.wait_for_output("metadata").await?
{
    install_for_cargo(metadata).await?;
}
let output = compiler.wait(Default::default()).await?.into_output()?;
```

A successful publication commits one name to one artifact. Repeating it with the same artifact succeeds. A different artifact under that name is an error. A waiter can arrive before or after publication. If the process ends without publishing that name, the waiter gets `None`. A lost connection is an error.

Publication leaves the process running. The final outcome alone determines success. The Rust wrapper must check that the final build contains the same metadata and fail the build if it differs or disappears. A failed build can waste work already started by dependents.

## Runner and server work

1. Route publication to the current process holder through the existing control path. Authenticate the producing process and verify access to the artifact and its dependencies. Serialize publication with termination. Deduplicate retries and reject new publications after termination.
2. Store a process outcome edge for each published name. Make the object graph available and retain the edge before acknowledging publication or waking readers. Keep it reachable through the process even on later failure. Include the edges in process transfer, indexing and garbage collection.
3. Authorize reads under the same process output permissions as `wait`. Use the existing process data stream and its wakeups so a subscriber cannot miss a publication or termination. Return the artifact with ancestry rooted in the authenticated process outcome. A consumer on another runner must be able to follow that edge with an empty local store.
4. Keep the final wait, exit status and cache decision unchanged. A partial result cannot satisfy a cache lookup. Handle cancellation and runner loss through the existing process termination path.

## Run the sketch

```sh
cargo run -p tangram_client --example partial_outcomes
cargo test --workspace --all-features --example partial_outcomes
```

The example models the two sessions in memory with real Tangram artifact handles. The compiler waits for the dependent to start before finishing, so the example needs no sleeps. It exercises the proposed ordering only. Production APIs, transport, authorization and durable storage remain to be implemented.
