use std::{
    fs::{self, read_to_string},
    io::Error,
};

pub fn upsert_file(path: &str, contents: String) -> Result<(), Error> {
    match fs::write(path, contents) {
        Ok(()) => Ok(()),
        Err(error) => Err(error),
    }
}

fn parse_node_version(contents: &str) -> Option<String> {
    match contents.trim().parse() {
        Ok(version) => Some(version),
        Err(_) => None,
    }
}

pub fn get_version() -> Option<String> {
    match read_to_string("topology.version") {
        Ok(contents) => {
            if let Some(version) = parse_node_version(&contents) {
                Some(version)
            } else {
                None
            }
        }
        Err(error) => {
            eprintln!("Error while reading topology version: {} ", error);
            None
        }
    }
}

pub fn update_topology_version() -> Result<String, Error> {
    println!("Generating topology version");
    let version = String::from("0");
    match upsert_file("topology.version", version.to_string()) {
        Ok(_) => Ok(version),
        Err(error) => Err(error),
    }
}
