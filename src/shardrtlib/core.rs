use std::collections::HashSet;
use std::fs;
use std::path::Path;
use sysinfo::System;

#[derive(Default, PartialEq, Debug)]
pub struct SystemInfo {
    pub physical_cores: usize,
    pub logical_cores: usize,
    pub core_info: Option<Vec<CoreInfo>>,
}

#[derive(Default, PartialEq, Debug, Clone)]
pub struct CoreInfo {
    pub primary: usize,
    pub siblings: Vec<usize>,
}

pub(super) fn parse_sibling_list(raw: &str) -> Vec<usize> {
    let mut cpus = Vec::new();

    for part in raw.trim().split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }

        if let Some((start, end)) = part.split_once('-') {
            match (start.trim().parse::<usize>(), end.trim().parse::<usize>()) {
                (Ok(s), Ok(e)) if s <= e => cpus.extend(s..=e),
                _ => eprintln!("skipping unparseable range: {part:?}"),
            }
        } else {
            match part.parse::<usize>() {
                Ok(n) => cpus.push(n),
                Err(_) => eprintln!("skipping unparseable cpu id: {part:?}"),
            }
        }
    }

    cpus
}

fn fetch_core_affinity() -> Option<Vec<CoreInfo>> {
    let cpu_root = Path::new("/sys/devices/system/cpu");
    let entries = fs::read_dir(cpu_root)
        .map_err(|e| eprintln!("failed to read {cpu_root:?}: {e}"))
        .ok()?;

    let mut unique_cores: HashSet<Vec<usize>> = HashSet::new();

    for entry in entries.flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();

        // Match "cpu0", "cpu12", etc. — skip cpuidle, cpufreq, and friends.
        if !name.starts_with("cpu") || !name["cpu".len()..].chars().all(|c| c.is_ascii_digit()) {
            continue;
        }
        if name["cpu".len()..].is_empty() {
            continue;
        }

        let siblings_path = entry.path().join("topology/thread_siblings_list");
        let raw = match fs::read_to_string(&siblings_path) {
            Ok(raw) => raw,
            Err(e) => {
                eprintln!("skipping {siblings_path:?}: {e}");
                continue;
            }
        };

        let mut cpus = parse_sibling_list(&raw);
        if cpus.is_empty() {
            continue;
        }
        cpus.sort_unstable();
        cpus.dedup();
        unique_cores.insert(cpus);
    }

    if unique_cores.is_empty() {
        return None;
    }

    let mut cores: Vec<CoreInfo> = unique_cores
        .into_iter()
        .map(|cpus| CoreInfo {
            primary: cpus[0],
            siblings: cpus[1..].to_vec(),
        })
        .collect();

    cores.sort_by_key(|core| core.primary);
    Some(cores)
}

pub fn fetch_core_info() -> SystemInfo {
    let mut sys = System::new_all();
    sys.refresh_cpu_all();

    let physical_cores = System::physical_core_count().unwrap_or(0);
    let logical_cores = sys.cpus().len();
    let core_info = fetch_core_affinity();

    SystemInfo {
        physical_cores,
        logical_cores,
        core_info,
    }
}

pub fn fetch_total_memory(max_memory: usize) -> u64 {
    if max_memory != 0 {
        return max_memory as u64;
    }

    let mut sys = System::new();
    sys.refresh_memory();
    sys.total_memory().saturating_mul(80) / 100
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_comma_separated() {
        assert_eq!(parse_sibling_list("4,5"), vec![4, 5]);
    }

    #[test]
    fn parses_range() {
        assert_eq!(parse_sibling_list("4-6"), vec![4, 5, 6]);
    }

    #[test]
    fn parses_mixed_range_and_list() {
        assert_eq!(parse_sibling_list("4-6,9"), vec![4, 5, 6, 9]);
    }

    #[test]
    fn skips_garbage_without_dropping_whole_line() {
        assert_eq!(parse_sibling_list("4,bogus,6"), vec![4, 6]);
    }

    #[test]
    fn single_cpu_no_siblings() {
        assert_eq!(parse_sibling_list("7"), vec![7]);
    }
}
