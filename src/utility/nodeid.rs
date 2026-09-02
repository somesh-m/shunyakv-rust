use std::{fs, io::Error, path::PathBuf};
use uuid::Uuid;

fn upsert_file(path: &PathBuf, contents: String) -> Result<(), Error> {
    match fs::write(path, contents) {
        Ok(()) => Ok(()),
        Err(error) => Err(error),
    }
}

fn parse_node_id(contents: &str) -> Option<uuid::Uuid> {
    match contents.trim().parse::<uuid::Uuid>() {
        Ok(uuid) => Some(uuid),
        Err(_error) => None,
    }
}

fn get_node_id(path: &PathBuf) -> Option<Uuid> {
    match fs::read_to_string(path) {
        Ok(contents) => {
            if let Some(uuid) = parse_node_id(&contents) {
                Some(uuid)
            } else {
                None
            }
        }
        Err(error) => {
            eprintln!("Error while reading node id: {}", error);
            None
        }
    }
}

fn update_node_id(path: &PathBuf) -> Result<Uuid, Error> {
    println!("Generating new node id");
    let uuid = uuid::Uuid::new_v4();
    match upsert_file(path, uuid.to_string()) {
        Ok(_) => Ok(uuid),
        Err(error) => Err(error),
    }
}

pub fn init_node_id(path: PathBuf) -> uuid::Uuid {
    let node_id;
    if let Some(id) = get_node_id(&path) {
        node_id = id;
    } else {
        node_id = update_node_id(&path).expect("Failed to persist node id");
    }

    node_id
}
