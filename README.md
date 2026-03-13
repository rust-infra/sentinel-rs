# sentinel-rs

Redis Sentinel client for discovering Redis master/slave addresses through Sentinel servers, enabling high availability (HA) connections.

Works with Redis >= 2.8.12 (uses ROLE command).

## Features

- **Async**: Built on Tokio async/await
- **Connection caching**: Caches `MultiplexedConnection` per Sentinel address
- **Failover**: Retries across multiple Sentinels and reorders addresses on failure
- **Discovery**: Dynamically discovers and adds new Sentinel addresses

## Installation

Add to your `Cargo.toml`:

```toml
[dependencies]
sentinel-rs = "0.1"
redis = { version = "1.0", features = ["tokio-comp"] }
tokio = { version = "1", features = ["sync", "macros", "rt-multi-thread"] }
```

## Quick Start

```rust
use sentinel_rs::{Sentinel, addr_to_redis_url};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let sntnl = Sentinel::new(
        vec![":26379".into(), ":26380".into(), ":26381".into()],
        "mymaster".into(),
        |addr| redis::Client::open(addr_to_redis_url(addr)),
    );

    // Get current master address
    let master_addr = sntnl.master_addr().await?;
    let client = redis::Client::open(format!("redis://{}", master_addr))?;
    let mut conn = client.get_multiplexed_async_connection().await?;

    let _: () = redis::cmd("PING").query_async(&mut conn).await?;
    println!("Connected to master at {}", master_addr);

    Ok(())
}
```

## API

### Sentinel

| Method | Description |
|--------|-------------|
| `new(addrs, master_name, dial)` | Create a Sentinel client |
| `master_addr()` | Get current master address |
| `slave_addrs()` | Get slave address list |
| `slaves()` | Get slave details (with `addr()`, `available()`) |
| `sentinel_addrs()` | Get other Sentinel addresses |
| `discover()` | Discover and add new Sentinels to internal list |
| `close()` | Close all Sentinel connections |

### Helpers

| Function | Description |
|----------|-------------|
| `addr_to_redis_url(addr)` | Convert address to Redis URL (e.g. `:26379` → `redis://127.0.0.1:26379`) |
| `test_role(conn, role)` | Check if connection role matches (requires ROLE command) |

### Errors

- `NoSentinelsAvailable`: Returned when all Sentinels are unavailable

## Connection Pool Example

Use with `redis` crate's `MultiplexedConnection` (cloneable, concurrent):

```rust
let sntnl = Sentinel::new(
    vec!["sentinel1:26379".into(), "sentinel2:26379".into()],
    "mymaster".into(),
    |addr| redis::Client::open(addr_to_redis_url(addr)),
);

let master_addr = sntnl.master_addr().await?;
let client = redis::Client::open(format!("redis://{}", master_addr))?;
let conn = client.get_multiplexed_async_connection().await?;

// conn is cloneable and can be shared across tasks
let mut conn_clone = conn.clone();
tokio::spawn(async move {
    let _: () = redis::cmd("PING").query_async(&mut conn_clone).await.unwrap();
});
```

## Address Format

- `:26379` → `redis://127.0.0.1:26379`
- `localhost:26379` → `redis://localhost:26379`
- `192.168.1.1:26379` → `redis://192.168.1.1:26379`

## License

MIT
