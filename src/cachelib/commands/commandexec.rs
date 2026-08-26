use super::commands::handle_commands;
use super::get::handle_get;
use super::ping::handle_ping;
use super::set::handle_set;
use crate::cachelib::{
    command::{
        Command, CommandError,
        CommandKind::{self, Get},
    },
    commands::info::handle_info,
};

pub fn trigger_command(command: Command) -> Result<String, CommandError> {
    match command.kind {
        CommandKind::Get => {
            return handle_get(command);
        }

        CommandKind::Set => {
            return handle_set(command);
        }

        CommandKind::Ping => {
            return handle_ping(command);
        }

        CommandKind::Command => {
            return handle_commands(command);
        }

        CommandKind::Info => {
            return handle_info(command);
        }

        _ => Err(CommandError::UnknownCommand {
            name: "unknown".into(),
        }),
    }
}
