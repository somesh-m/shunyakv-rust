use clap::Parser;
use std::net::Ipv4Addr;

use crate::shardrtlib::core::fetch_core_info;

#[derive(Parser, Debug, PartialEq)]
#[command(version, about = "A sharded, Redis-compatible cache server")]
pub struct Config {
    /// Number of shards to use
    #[arg(
        long,
        default_value_t = get_max_physical_core(),
        value_parser = parse_shard_count
    )]
    pub shard_count: usize,

    /// IPv4 address to listen on
    #[arg(long, default_value_t = Ipv4Addr::LOCALHOST)]
    pub host: Ipv4Addr,

    /// Network port number
    #[arg(long, default_value_t = 4444)]
    pub port: u16,

    /// Per shard max key count
    #[arg(long, default_value_t = 0)]
    pub pershardkey: usize,
}

fn get_max_physical_core() -> usize {
    fetch_core_info().physical_cores.max(1)
}

fn parse_shard_count(value: &str) -> Result<usize, String> {
    match value.parse::<usize>() {
        Ok(0) => Err("shard count must be greater than zero".to_string()),
        Ok(count) => Ok(count),
        Err(error) => Err(error.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_custom_values() {
        let config = Config::try_parse_from([
            "shard-rt",
            "--shard-count",
            "2",
            "--host",
            "0.0.0.0",
            "--port",
            "6380",
        ])
        .unwrap();

        assert_eq!(config.shard_count, 2);
        assert_eq!(config.host, Ipv4Addr::UNSPECIFIED);
        assert_eq!(config.port, 6380);
    }

    #[test]
    fn rejects_zero_shards() {
        assert!(Config::try_parse_from(["shard-rt", "--shard-count", "0"]).is_err());
    }
}
