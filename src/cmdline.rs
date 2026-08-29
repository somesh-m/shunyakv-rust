use clap::Parser;

#[derive(Parser, Debug)]
#[command(version, about = "A service CLI with custom networking options")]
pub struct Config {
    /// Number of shards to use
    #[arg(long, default_value_t = 1)]
    pub shard_count: u32,

    /// Target host address
    #[arg(long, default_value = "127.0.0.1")]
    pub host: String,

    /// Network port number
    #[arg(long, default_value_t = 4444)]
    pub port: u16,
}
