use clap::Parser;
use std::{net::Ipv4Addr, path::PathBuf};

#[derive(Debug, PartialEq)]
pub struct CmdArgs {
    pub shard_count: usize,
    pub host: Ipv4Addr, //Support Ipv6 as well
    pub port: u16,
    pub config: PathBuf,
}

#[derive(clap::Parser, Debug, PartialEq)]
struct CliArgs {
    /// Path to the server configuration file
    #[arg(long, default_value = "shard-rt.conf")]
    config: PathBuf,

    /// IPv4 address to listen on
    #[arg(long, default_value_t = Ipv4Addr::LOCALHOST)]
    host: Ipv4Addr,

    /// Network port number
    #[arg(long, default_value_t = 4444)]
    port: u16,

    /// Shard count
    #[arg(long, default_value_t = 1)]
    shard_count: usize,
}

impl CmdArgs {
    pub fn parse() -> Self {
        let args = CliArgs::parse();
        Self {
            shard_count: args.shard_count,
            host: args.host,
            port: args.port,
            config: args.config,
        }
    }
}
