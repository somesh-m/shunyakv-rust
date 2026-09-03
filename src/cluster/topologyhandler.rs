use crate::{
    cachelib::command::{Command, CommandError},
    cluster::topology::types::Topology,
};

fn handle_topology_get(_command: Command) -> Result<String, CommandError> {}

fn handle_topology_set(command: Command) -> Result<String, CommandError> {}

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
