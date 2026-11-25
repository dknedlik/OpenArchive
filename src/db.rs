use crate::config::OracleConfig;
use crate::error::{DbError, DbResult};
use oracledb::{Connection, Pool, PoolConfig};
use std::collections::HashMap;
use std::sync::{mpsc, Arc, Condvar, Mutex, OnceLock};
use std::time::Instant;

static POOLS: OnceLock<Mutex<HashMap<OracleConfig, Arc<OraclePool>>>> = OnceLock::new();

struct OraclePool {
    pool: Pool,
    acquisitions: Mutex<u32>,
    acquisition_finished: Condvar,
}

impl OraclePool {
    fn acquire(self: &Arc<Self>, config: &OracleConfig) -> DbResult<Connection> {
        // The driver has no timed acquire. Bound outstanding calls so repeated
        // timeouts cannot grow its wait queue while all connections are busy.
        let started = Instant::now();
        let timeout = || DbError::OraclePoolTimeout {
            connect_string: config.connect_string.clone(),
            timeout: config.pool.get_timeout,
        };
        let remaining = || config.pool.get_timeout.saturating_sub(started.elapsed());
        let active = self
            .acquisitions
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let (mut active, _) = self
            .acquisition_finished
            .wait_timeout_while(active, remaining(), |active| {
                *active >= config.pool.max_connections
            })
            .unwrap_or_else(|error| error.into_inner());
        if remaining().is_zero() {
            return Err(timeout());
        }
        *active += 1;
        drop(active);

        let (send, receive) = mpsc::sync_channel(0);
        let pool = Arc::clone(self);
        if let Err(source) = std::thread::Builder::new()
            .name("oracle-pool-acquire".to_string())
            .spawn(move || {
                let result = pool.pool.acquire();
                let _ = send.send(result);
                pool.finish_acquisition();
            })
        {
            self.finish_acquisition();
            return Err(DbError::StartOraclePoolAcquisition { source });
        }

        match receive.recv_timeout(remaining()) {
            Ok(result) => result.map_err(|source| DbError::AcquireConnection {
                connect_string: config.connect_string.clone(),
                source: Box::new(source),
            }),
            Err(mpsc::RecvTimeoutError::Timeout) => Err(timeout()),
            Err(source) => Err(DbError::OraclePoolAcquisitionStopped { source }),
        }
    }

    fn finish_acquisition(&self) {
        let mut active = self
            .acquisitions
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        *active -= 1;
        self.acquisition_finished.notify_one();
    }
}

pub fn connect(config: &OracleConfig) -> DbResult<Connection> {
    let pool = pool_for(config)?;
    let conn = pool.acquire(config)?;
    conn.set_call_timeout(config.call_timeout)
        .map_err(|source| DbError::SetCallTimeout {
            source: Box::new(source),
        })?;
    Ok(conn)
}

pub(crate) fn discard_pool(config: &OracleConfig) {
    if let Some(pools) = POOLS.get() {
        let pool = pools
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(config);
        drop(pool);
    }
}

fn pool_for(config: &OracleConfig) -> DbResult<Arc<OraclePool>> {
    let pools = POOLS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut guard = pools
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());

    if let Some(pool) = guard.get(config) {
        return Ok(Arc::clone(pool));
    }

    let mut builder = PoolConfig::default()
        .set_credentials(&config.username, &config.password)
        .set_min_connections(config.pool.min_connections as usize)
        .set_max_connections(config.pool.max_connections as usize)
        .set_connection_increment(config.pool.connection_increment as usize)
        .set_stmtcachesize(config.pool.stmt_cache_size as usize)
        .set_ping_interval(Some(config.pool.ping_interval));
    if let Some(dir) = &config.wallet_location {
        let dir = dir.to_string_lossy();
        builder = builder
            .set_wallet_location(dir.as_ref())
            // Resolve aliases from the configured wallet directory without mutating process env
            // or letting a stale TNS_ADMIN shadow an explicit OA_ORACLE_WALLET_LOCATION.
            .set_config_dir(&dir);
        if let Some(password) = &config.wallet_password {
            builder = builder.set_wallet_password(password);
        }
    }
    let pool = builder
        .set_connect_string(&config.connect_string)
        .and_then(oracledb::create_pool)
        .map_err(|source| DbError::CreatePool {
            connect_string: config.connect_string.clone(),
            source: Box::new(source),
        })?;
    let pool = Arc::new(OraclePool {
        pool,
        acquisitions: Mutex::new(0),
        acquisition_finished: Condvar::new(),
    });
    guard.insert(config.clone(), Arc::clone(&pool));
    Ok(pool)
}
