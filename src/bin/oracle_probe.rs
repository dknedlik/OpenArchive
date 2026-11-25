#![deny(warnings)]

use anyhow::{Context, Result};
use open_archive::config::OracleConfig;
use open_archive::db;

fn main() -> Result<()> {
    println!("probe:start");
    let config = OracleConfig::from_env()?;
    println!("probe:config");
    let conn = db::connect(&config)?;
    println!("probe:connected");
    let row = conn
        .query_row(
            "select 1 as connected, sys_context('USERENV', 'SERVICE_NAME') as service_name from dual",
            &[],
        )
        .context("connected, but test query failed")?;
    println!("connected={}", row.get::<i32>(0)?);
    println!("service_name={}", row.get::<String>(1)?);
    println!("connect_string={}", config.connect_string);
    Ok(())
}
