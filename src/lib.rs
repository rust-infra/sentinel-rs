//! Redis Sentinel client for high availability (HA) Redis connections.
//!
//! Works with Redis >= 2.8.12 (uses ROLE command). Provides a way to discover
//! the current master and slave addresses through preconfigured Sentinel servers.
//!
//! # Example
//!
//! ```no_run
//! use sentinel_rs::{Sentinel, addr_to_redis_url};
//!
//! #[tokio::main]
//! async fn main() {
//!     let sntnl = Sentinel::new(
//!         vec![":26379".into(), ":26380".into(), ":26381".into()],
//!         "mymaster".into(),
//!         |addr| redis::Client::open(addr_to_redis_url(addr)),
//!     );
//!
//!     let master_addr = sntnl.master_addr().await.unwrap();
//!     let client = redis::Client::open(format!("redis://{}", master_addr)).unwrap();
//!     let mut conn = client.get_multiplexed_async_connection().await.unwrap();
//!     let _: () = redis::cmd("PING").query_async(&mut conn).await.unwrap();
//! }
//! ```

use redis::{cmd, FromRedisValue, RedisError, RedisResult, Value};
use std::collections::HashMap;
use std::fmt;
use tokio::sync::RwLock;

/// Sentinel client for Redis HA discovery.
///
/// Connects to Sentinel servers to discover the current master and slave
/// addresses for a monitored Redis master.
pub struct Sentinel {
    addrs: RwLock<Vec<String>>,
    master_name: String,
    dial: Box<dyn Fn(&str) -> RedisResult<redis::Client> + Send + Sync>,
    connections: RwLock<HashMap<String, redis::aio::MultiplexedConnection>>,
}

/// Error returned when all Sentinels are exhausted.
#[derive(Debug)]
pub struct NoSentinelsAvailable {
    last_error: Option<RedisError>,
}

impl fmt::Display for NoSentinelsAvailable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.last_error {
            Some(e) => write!(f, "sentinel-rs: no sentinels available; last error: {}", e),
            None => write!(f, "sentinel-rs: no sentinels available"),
        }
    }
}

impl std::error::Error for NoSentinelsAvailable {}

/// Redis slave instance known to Sentinel.
#[derive(Debug, Clone)]
pub struct Slave {
    ip: String,
    port: String,
    flags: String,
}

impl Slave {
    /// Returns the address of the slave (host:port).
    pub fn addr(&self) -> String {
        format!("{}:{}", self.ip, self.port)
    }

    /// Returns whether the slave is available based on its flags.
    pub fn available(&self) -> bool {
        !self.flags.contains("disconnected") && !self.flags.contains("s_down")
    }
}

/// Converts a Sentinel address to a Redis URL (e.g. `:26379` → `redis://127.0.0.1:26379`).
pub fn addr_to_redis_url(addr: &str) -> String {
    if addr.starts_with(':') {
        format!("redis://127.0.0.1{addr}")
    } else {
        format!("redis://{addr}")
    }
}

impl Sentinel {
    /// Creates a new Sentinel client.
    ///
    /// - `addrs`: Known Sentinel addresses (e.g. `["host:26379", ":26380"]`)
    /// - `master_name`: Name of the Redis master the Sentinels monitor
    /// - `dial`: Function to create a Redis client for a given Sentinel address
    pub fn new<F>(addrs: Vec<String>, master_name: String, dial: F) -> Self
    where
        F: Fn(&str) -> RedisResult<redis::Client> + Send + Sync + 'static,
    {
        Self {
            addrs: RwLock::new(addrs),
            master_name,
            dial: Box::new(dial),
            connections: RwLock::new(HashMap::new()),
        }
    }

    async fn put_to_top(&self, addr: &str) {
        let mut addrs = self.addrs.write().await;
        if let Some(i) = addrs.iter().position(|a| a == addr) {
            addrs.swap(0, i);
        }
    }

    async fn put_to_bottom(&self, addr: &str) {
        let mut addrs = self.addrs.write().await;
        if let Some(i) = addrs.iter().position(|a| a == addr) {
            let a = addrs.remove(i);
            addrs.push(a);
        }
    }

    async fn conn_for_addr(
        &self,
        addr: &str,
    ) -> RedisResult<redis::aio::MultiplexedConnection> {
        {
            let conns = self.connections.read().await;
            if let Some(conn) = conns.get(addr) {
                return Ok(conn.clone());
            }
        }

        let client = (self.dial)(addr)?;
        let conn = client.get_multiplexed_async_connection().await?;

        {
            let mut conns = self.connections.write().await;
            conns.entry(addr.to_string()).or_insert(conn.clone());
        }

        Ok(conn)
    }

    async fn do_until_success<F, Fut, T>(&self, master_name: String, f: F) -> Result<T, NoSentinelsAvailable>
    where
        F: Fn(redis::aio::MultiplexedConnection, String) -> Fut,
        Fut: std::future::Future<Output = RedisResult<T>>,
    {
        let addrs = self.addrs.read().await.clone();
        let mut last_err = None;

        for addr in addrs {
            let conn = match self.conn_for_addr(&addr).await {
                Ok(c) => c,
                Err(e) => {
                    last_err = Some(e);
                    self.put_to_bottom(&addr).await;
                    continue;
                }
            };

            match f(conn, master_name.clone()).await {
                Ok(result) => {
                    self.put_to_top(&addr).await;
                    return Ok(result);
                }
                Err(e) => {
                    last_err = Some(e);
                    self.put_to_bottom(&addr).await;
                    let mut conns = self.connections.write().await;
                    conns.remove(&addr);
                }
            }
        }

        Err(NoSentinelsAvailable {
            last_error: last_err,
        })
    }

    /// Returns the address of the current Redis master.
    pub async fn master_addr(&self) -> Result<String, NoSentinelsAvailable> {
        self.do_until_success(self.master_name.clone(), |conn, name| async move {
            query_master_addr_async(conn, &name).await
        })
        .await
    }

    /// Returns the addresses of known slaves of the current master.
    pub async fn slave_addrs(&self) -> Result<Vec<String>, NoSentinelsAvailable> {
        let slaves = self.slaves().await?;
        Ok(slaves.iter().map(Slave::addr).collect())
    }

    /// Returns the known slaves of the current master.
    pub async fn slaves(&self) -> Result<Vec<Slave>, NoSentinelsAvailable> {
        self.do_until_success(self.master_name.clone(), |conn, name| async move {
            query_slaves_async(conn, &name).await
        })
        .await
    }

    /// Returns the addresses of other Sentinels known to this Sentinel.
    pub async fn sentinel_addrs(&self) -> Result<Vec<String>, NoSentinelsAvailable> {
        self.do_until_success(self.master_name.clone(), |conn, name| async move {
            query_sentinels_async(conn, &name).await
        })
        .await
    }

    /// Discovers and adds new Sentinel addresses to the internal list.
    pub async fn discover(&self) -> Result<(), NoSentinelsAvailable> {
        let addrs = self.sentinel_addrs().await?;
        let mut self_addrs = self.addrs.write().await;
        for addr in addrs {
            if !self_addrs.contains(&addr) {
                self_addrs.push(addr);
            }
        }
        Ok(())
    }

    /// Closes all Sentinel connections.
    pub async fn close(&self) {
        let mut conns = self.connections.write().await;
        conns.clear();
    }
}

/// Checks if the connection's role matches the expected role (async).
///
/// Uses the ROLE command (Redis >= 2.8.12).
pub async fn test_role_async(
    conn: &mut redis::aio::MultiplexedConnection,
    expected_role: &str,
) -> bool {
    get_role_async(conn)
        .await
        .map(|r| r == expected_role)
        .unwrap_or(false)
}

async fn get_role_async(
    conn: &mut redis::aio::MultiplexedConnection,
) -> RedisResult<String> {
    let res: Value = cmd("ROLE").query_async(conn).await?;
    match res {
        Value::Array(vec) => {
            if let Some(Value::BulkString(role_bytes)) = vec.first() {
                Ok(String::from_utf8_lossy(role_bytes).into_owned())
            } else {
                Err(RedisError::from((
                    redis::ErrorKind::UnexpectedReturnType,
                    "role",
                    "cannot transform ROLE reply to string".to_string(),
                )))
            }
        }
        _ => Err(RedisError::from((
            redis::ErrorKind::UnexpectedReturnType,
            "role",
            "cannot transform ROLE reply to string".to_string(),
        ))),
    }
}

async fn query_master_addr_async(
    mut conn: redis::aio::MultiplexedConnection,
    master_name: &str,
) -> RedisResult<String> {
    let res: Vec<String> = cmd("SENTINEL")
        .arg("get-master-addr-by-name")
        .arg(master_name)
        .query_async(&mut conn)
        .await?;

    if res.len() < 2 {
        return Err(RedisError::from((
            redis::ErrorKind::UnexpectedReturnType,
            "sentinel",
            "malformed get-master-addr-by-name reply".to_string(),
        )));
    }

    Ok(format!("{}:{}", res[0], res[1]))
}

async fn query_slaves_async(
    mut conn: redis::aio::MultiplexedConnection,
    master_name: &str,
) -> RedisResult<Vec<Slave>> {
    let res: Value = cmd("SENTINEL")
        .arg("slaves")
        .arg(master_name)
        .query_async(&mut conn)
        .await?;

    let bulk = match res {
        Value::Array(items) => items,
        _ => {
            return Err(RedisError::from((
                redis::ErrorKind::UnexpectedReturnType,
                "sentinel",
                "unexpected slaves reply".to_string(),
            )))
        }
    };

    let mut slaves = Vec::with_capacity(bulk.len());
    for item in bulk {
        let map = parse_string_map(&item)?;
        slaves.push(Slave {
            ip: map.get("ip").cloned().unwrap_or_default(),
            port: map.get("port").cloned().unwrap_or_default(),
            flags: map.get("flags").cloned().unwrap_or_default(),
        });
    }
    Ok(slaves)
}

async fn query_sentinels_async(
    mut conn: redis::aio::MultiplexedConnection,
    master_name: &str,
) -> RedisResult<Vec<String>> {
    let res: Value = cmd("SENTINEL")
        .arg("sentinels")
        .arg(master_name)
        .query_async(&mut conn)
        .await?;

    let bulk = match res {
        Value::Array(items) => items,
        _ => {
            return Err(RedisError::from((
                redis::ErrorKind::UnexpectedReturnType,
                "sentinel",
                "unexpected sentinels reply".to_string(),
            )))
        }
    };

    let mut addrs = Vec::with_capacity(bulk.len());
    for item in bulk {
        let map = parse_string_map(&item)?;
        let ip = map.get("ip").cloned().unwrap_or_default();
        let port = map.get("port").cloned().unwrap_or_default();
        addrs.push(format!("{}:{}", ip, port));
    }
    Ok(addrs)
}

fn parse_string_map(value: &Value) -> RedisResult<HashMap<String, String>> {
    let flat = Vec::<String>::from_redis_value(value.clone())?;
    let mut map = HashMap::new();
    for chunk in flat.chunks(2) {
        if chunk.len() == 2 {
            map.insert(chunk[0].clone(), chunk[1].clone());
        }
    }
    Ok(map)
}

/// Re-export for convenience.
pub use test_role_async as test_role;

/// Alias for `test_role` (async version).
pub use test_role_async as TestRole;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn addr_to_url() {
        assert_eq!(addr_to_redis_url(":26379"), "redis://127.0.0.1:26379");
        assert_eq!(addr_to_redis_url("localhost:26379"), "redis://localhost:26379");
    }

    #[test]
    fn slave_addr() {
        let slave = Slave {
            ip: "192.168.1.1".into(),
            port: "6379".into(),
            flags: "slave".into(),
        };
        assert_eq!(slave.addr(), "192.168.1.1:6379");
    }

    #[test]
    fn slave_available() {
        let ok = Slave {
            ip: "".into(),
            port: "".into(),
            flags: "slave".into(),
        };
        assert!(ok.available());

        let disconnected = Slave {
            ip: "".into(),
            port: "".into(),
            flags: "slave,disconnected".into(),
        };
        assert!(!disconnected.available());
    }
}
