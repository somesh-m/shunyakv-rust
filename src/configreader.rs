use crate::{cluster::topology::types::KeySlot, cmd::CmdArgs};
use std::{fs, net::Ipv4Addr, sync::OnceLock};

#[derive(Debug, PartialEq)]
pub struct Config {
    pub shard_count: usize,
    pub max_memory: usize,
    pub host: Ipv4Addr,
    pub port: u16,
    pub node_id: Option<uuid::Uuid>,
    pub is_cluster: bool,
    pub key_slot: Option<KeySlot>,
}

pub enum ConfigError {
    InvalidConfigParam,
}

pub static SYSTEM_CONFIG: OnceLock<Config> = OnceLock::new();

impl Config {
    pub fn load(cli: &CmdArgs) -> Self {
        let contents = fs::read_to_string(&cli.config).expect("Unable to read config file");
        let (shard_count, max_memory, is_cluster) =
            parse_config_file(&contents).expect("Error parsing config file");
        Self {
            shard_count,
            max_memory,
            host: cli.host,
            port: cli.port,
            node_id: None,
            is_cluster,
            key_slot: None,
        }
    }
}

fn parse_config_file(contents: &str) -> Result<(usize, usize, bool), String> {
    let mut shard_count = None;
    let mut max_memory = None;
    let mut is_cluster = false;

    for (line_number, raw_line) in contents.lines().enumerate() {
        let line = raw_line
            .split_once('#')
            .map_or(raw_line, |(line, _)| line)
            .trim();
        if line.is_empty() {
            continue;
        }
        let (key, value) = line
            .split_once('=')
            .map(|(key, value)| (key.trim(), value.trim()))
            .or_else(|| {
                let mut fields = line.split_ascii_whitespace();
                Some((fields.next()?, fields.next()?))
            })
            .ok_or_else(|| format!("invalid configuration on line {}", line_number + 1))?;

        match key {
            "shard_count" | "shard-count" => {
                let count = value.parse::<usize>().map_err(|error| {
                    format!("invalid shard count on line {}: {error}", line_number + 1)
                })?;
                if count == 0 {
                    return Err("shard count must be greater than zero".to_string());
                }
                shard_count = Some(count);
            }
            "max_memory" | "max-memory" | "maxmemory" => {
                max_memory = Some(parse_memory(value).map_err(|error| {
                    format!("invalid max memory on line {}: {error}", line_number + 1)
                })?);
            }
            "cluster_enabled" | "cluster-enabled" | "cluster-mode" | "cluster_mode" => {
                if value.to_ascii_lowercase() == "yes" || value.to_ascii_lowercase() == "true" {
                    is_cluster = true;
                }
            }
            _ => {
                return Err(format!(
                    "unknown configuration key '{key}' on line {}",
                    line_number + 1
                ));
            }
        }
    }

    Ok((
        shard_count.ok_or_else(|| "missing shard_count in configuration".to_string())?,
        max_memory.ok_or_else(|| "missing max_memory in configuration".to_string())?,
        is_cluster,
    ))
}

fn parse_memory(value: &str) -> Result<usize, String> {
    let split = value
        .find(|character: char| !character.is_ascii_digit())
        .unwrap_or(value.len());
    let amount = value[..split]
        .parse::<usize>()
        .map_err(|error| error.to_string())?;
    let multiplier = match value[split..].trim().to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" | "kb" | "kib" => 1024,
        "m" | "mb" | "mib" => 1024 * 1024,
        "g" | "gb" | "gib" => 1024 * 1024 * 1024,
        suffix => return Err(format!("unsupported memory suffix '{suffix}'")),
    };
    amount
        .checked_mul(multiplier)
        .ok_or_else(|| "value is too large".to_string())
}
