# FlameDB Rust SDK

An async Tokio client for FlameDB's TCP protocol. Requires Rust 1.88 or later.

```bash
cargo add flamedb
cargo add tokio --features macros,rt
```

```rust,no_run
use flamedb::{Client, GetOptions, WriteOptions};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let api_key = std::env::var("FLAMEDB_API_KEY")?;
    let mut db = Client::connect("127.0.0.1:7777", &api_key).await?;
    db.write("game:kills", 1.0, &WriteOptions {
        entity: Some("pixel".into()),
        ..Default::default()
    }).await?;

    let result = db.get(&["game:kills"], &GetOptions::default()).await?;
    if let Some(event) = result.events.first() {
        println!("{}: {}", event.timestamp, event.value);
    }
    Ok(())
}
```

Use `write_batch` for native batches and inspect `BatchResult` for failed items
and their zero-based indexes. `get` supports tag filters, time ranges, sorting,
aggregation and time buckets. The client also provides leaderboard, ranking,
metric discovery, tag statistics, delete and delete preview methods. Use
`execute` for other single-line commands backed by JSON objects.

Each client uses one plain TCP connection. The default timeout is five seconds
for connect and authentication and for each subsequent command. Responses are
limited to 8 MiB. Open a new client after a command is cancelled during I/O or
the transport fails. A write with no response may already have reached the server.
The client never retries commands automatically.

## Publishing

crates.io requires an initial release before [Trusted Publishing](https://crates.io/docs/trusted-publishing)
can be configured. From a clean checkout, publish the version in `Cargo.toml`
once with a local crates.io API token using `cargo publish --locked --manifest-path pkg/rust/Cargo.toml`.

Then add a GitHub Trusted Publisher in the crate's settings.

| Field | Value |
| --- | --- |
| Repository owner | `byPixelTV` |
| Repository name | `flamedb` |
| Workflow filename | `release.yml` |
| Environment | `crates-io` |

The GitHub Actions `crates-io` environment can be restricted to version tags.
Each subsequent stable tag `vX.Y.Z` publishes that version through OIDC. Branch
builds verify the crate without publishing it.
