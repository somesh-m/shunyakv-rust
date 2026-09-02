use crate::{
    cachelib::command::{Command, CommandError},
    cmdline::{CLUSTER_TOPOLOGY, Topology},
};

fn handle_topology_get(_command: Command) -> Result<String, CommandError> {
    let topology = CLUSTER_TOPOLOGY
        .get()
        .ok_or(CommandError::StorageFailure)?
        .lock()
        .map_err(|_| CommandError::StorageFailure)?;

    Ok(topology.to_json())
}

fn handle_topology_set(command: Command) -> Result<String, CommandError> {
    let value = command
        .args
        .into_iter()
        .next()
        .ok_or(CommandError::MalformedFrame)?;
    let value = Topology::from_json(&value).ok_or(CommandError::MalformedFrame)?;

    let mut topology = CLUSTER_TOPOLOGY
        .get()
        .ok_or(CommandError::StorageFailure)?
        .lock()
        .map_err(|_| CommandError::StorageFailure)?;
    *topology = value;
    Ok("Ok".into())
}

pub fn handle_topology(command: Command) -> Result<String, CommandError> {
    let mut iter = command.args.iter();
    match iter.next().unwrap().to_ascii_uppercase().as_str() {
        "GET" => handle_topology_get(command),
        "SET" => handle_topology_set(command),
        unknown => Err(CommandError::UnknownCommand {
            name: unknown.into(),
        }),
    }
}
