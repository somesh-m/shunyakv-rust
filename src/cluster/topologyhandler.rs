use crate::{
    cachelib::command::{Command, CommandError},
    cluster::topology::{topologywriter::topology, types::Topology},
};

async fn handle_topology_get(command: Command) -> Result<String, CommandError> {
    if command.args.len() != 1 {
        return Err(CommandError::WrongArity {
            name: "TOPOLOGY GET".into(),
            expected: "2",
            got: command.args.len() + 1,
        });
    }

    let snapshot = topology().snapshot();
    serde_json::to_string(&snapshot.as_deref()).map_err(|_| CommandError::StorageFailure)
}

async fn handle_topology_set(command: Command) -> Result<String, CommandError> {
    if command.args.len() != 2 {
        return Err(CommandError::WrongArity {
            name: "TOPOLOGY SET".into(),
            expected: "3",
            got: command.args.len() + 1,
        });
    }

    let new_topology: Topology =
        serde_json::from_str(&command.args[1]).map_err(|_| CommandError::MalformedFrame)?;
    topology()
        .update(new_topology)
        .await
        .map_err(|_| CommandError::StorageFailure)?;
    Ok("OK".into())
}

pub async fn handle_topology(command: Command) -> Result<String, CommandError> {
    let operation = command.args.first().ok_or(CommandError::WrongArity {
        name: "TOPOLOGY".into(),
        expected: "2 or 3",
        got: 1,
    })?;

    match operation.to_ascii_uppercase().as_str() {
        "GET" => handle_topology_get(command).await,
        "SET" => handle_topology_set(command).await,
        unknown => Err(CommandError::UnknownCommand {
            name: unknown.into(),
        }),
    }
}
