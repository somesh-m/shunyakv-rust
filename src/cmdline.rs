use clap::{Args, FromArgMatches, error::ErrorKind};
use std::{fs, net::Ipv4Addr, path::PathBuf, sync::OnceLock};

pub static SYSTEM_CONFIG: OnceLock<Config> = OnceLock::new();

#[derive(Debug, PartialEq)]
pub struct KeySlot {
    pub start: u128,
    pub end: u128,
}

impl KeySlot {
    pub fn width(&self) -> u128 {
        self.end - self.start + 1
    }
}

impl Default for KeySlot {
    fn default() -> Self {
        Self {
            start: 0,
            end: u64::MAX as u128 + 1,
        }
    }
}

#[derive(Args, Debug, PartialEq)]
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
}

#[derive(Debug, PartialEq)]
pub struct Config {
    pub shard_count: usize,
    pub max_memory: usize,
    pub host: Ipv4Addr,
    pub port: u16,
    pub key_slot: KeySlot,
}

impl Config {
    pub fn parse() -> Self {
        match Self::try_parse_from(std::env::args_os()) {
            Ok(config) => config,
            Err(error) => error.exit(),
        }
    }

    pub fn try_parse_from<I, T>(args: I) -> Result<Self, clap::Error>
    where
        I: IntoIterator<Item = T>,
        T: Into<std::ffi::OsString> + Clone,
    {
        let mut command = CliArgs::augment_args(
            clap::Command::new("shard-rt")
                .version(env!("CARGO_PKG_VERSION"))
                .about("A sharded, Redis-compatible cache server"),
        );
        let matches = command.clone().try_get_matches_from_mut(args)?;
        let cli = CliArgs::from_arg_matches(&matches)?;
        let contents = fs::read_to_string(&cli.config).map_err(|error| {
            command.error(
                ErrorKind::Io,
                format!("failed to read {}: {error}", cli.config.display()),
            )
        })?;
        let (shard_count, max_memory) = parse_config_file(&contents)
            .map_err(|error| command.error(ErrorKind::ValueValidation, error))?;

        Ok(Self {
            shard_count,
            max_memory,
            host: cli.host,
            port: cli.port,
            key_slot: KeySlot::default(),
        })
    }
}

fn parse_config_file(contents: &str) -> Result<(usize, usize), String> {
    let mut shard_count = None;
    let mut max_memory = None;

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_config_values() {
        assert_eq!(
            parse_config_file("shard_count = 2\nmax_memory 64mb\n"),
            Ok((2, 64 * 1024 * 1024))
        );
    }

    #[test]
    fn rejects_zero_shards() {
        assert!(parse_config_file("shard_count=0\nmax_memory=1gb").is_err());
    }
}
