#![deny(warnings)]

fn main() -> anyhow::Result<()> {
    let config = open_archive::config::OracleConfig::from_env()?;
    let conn = open_archive::db::connect(&config)?;
    let value = conn.query_row("SELECT 1 FROM dual", &[])?.get::<i32>(0)?;
    eprintln!("minimal_probe: connected, got {value}");
    Ok(())
}
