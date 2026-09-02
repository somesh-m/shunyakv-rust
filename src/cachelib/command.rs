use super::routing::shard_for_key;
use crate::shardrtlib::shard::{current_shard_id, shard_count};

pub enum CommandError {
    UnknownCommand {
        name: String,
    },
    WrongArity {
        name: String,
        expected: &'static str,
        got: usize,
    },
    MultiKeyUnsuppored {
        name: String,
        key_count: usize,
    },
    MalformedFrame,
    StorageFailure,
}

impl CommandError {
    pub fn to_resp_error(self) -> String {
        match self {
            Self::UnknownCommand { name } => format!("ERR unknown command '{name}'"),
            Self::WrongArity {
                name,
                expected,
                got,
            } => {
                format!(
                    "ERR wrong number of arguments for '{name}': expected {expected}, got {got}"
                )
            }
            Self::MultiKeyUnsuppored { name, key_count } => {
                format!("ERR command '{name}' does not support multiple keys (got {key_count})")
            }
            Self::MalformedFrame => "ERR malformed frame".into(),
            Self::StorageFailure => "ERR storage operation failed".into(),
        }
    }
}

#[derive(Clone)]
pub enum Ownership {
    Local,
    Remote { owner_shard: usize },
    Scatter,
}

#[derive(Clone)]
pub struct Command {
    pub kind: CommandKind,
    pub key: Option<String>,
    pub args: Vec<String>,
    pub ownership: Ownership,
}

#[derive(Clone)]
pub enum CommandKind {
    Get,
    Set,
    Del,
    Ping,
    Info,
    Command,
    Shard,
    Topology,
}

impl Command {
    pub fn parse(mut command: Vec<String>) -> Result<Command, CommandError> {
        if command.is_empty() {
            return Err(CommandError::MalformedFrame);
        }
        let n_args = command.len();
        let mut iter = command.into_iter();
        let cmd = iter.next().unwrap();

        match cmd.to_ascii_uppercase().as_str() {
            "GET" => {
                if n_args != 2 {
                    return Err(CommandError::WrongArity {
                        name: "GET".into(),
                        expected: "2",
                        got: n_args,
                    });
                }

                let key = iter.next().unwrap();
                let owner_shard = shard_for_key(&key, shard_count());
                let command = Command {
                    kind: CommandKind::Get,
                    key: Some(key),
                    args: vec![],
                    ownership: if owner_shard == current_shard_id() {
                        Ownership::Local
                    } else {
                        Ownership::Remote { owner_shard }
                    },
                };
                Ok(command)
            }

            "SET" => {
                if n_args != 3 {
                    return Err(CommandError::WrongArity {
                        name: "SET".into(),
                        expected: "3",
                        got: n_args,
                    });
                }

                let key = iter.next().unwrap();
                let value = iter.next().unwrap();
                let owner_shard = shard_for_key(&key, shard_count());

                let command = Command {
                    kind: CommandKind::Set,
                    key: Some(key),
                    args: vec![value],
                    ownership: if owner_shard == current_shard_id() {
                        Ownership::Local
                    } else {
                        Ownership::Remote { owner_shard }
                    },
                };
                Ok(command)
            }

            "DELETE" => {
                if n_args < 2 {
                    return Err(CommandError::WrongArity {
                        name: "DELETE".into(),
                        expected: "2",
                        got: n_args,
                    });
                }

                if n_args > 2 {
                    return Err(CommandError::MultiKeyUnsuppored {
                        name: "DELETE".into(),
                        key_count: n_args - 1,
                    });
                }

                let key = iter.next().unwrap();
                let owner_shard = shard_for_key(&key, shard_count());

                let command = Command {
                    kind: CommandKind::Del,
                    key: Some(key),
                    args: vec![],
                    ownership: if owner_shard == current_shard_id() {
                        Ownership::Local
                    } else {
                        Ownership::Remote { owner_shard }
                    },
                };
                Ok(command)
            }

            "COMMAND" => {
                if n_args < 2 {
                    return Err(CommandError::WrongArity {
                        name: "COMMAND".into(),
                        expected: "2",
                        got: n_args,
                    });
                }

                let key = iter.next().unwrap();
                // let owner_shard = shard_for_key(&key, shard_count());

                let command = Command {
                    kind: CommandKind::Command,
                    key: Some(key),
                    args: vec![],
                    ownership: Ownership::Local,
                };
                Ok(command)
            }

            "INFO" => {
                if n_args != 2 {
                    return Err(CommandError::WrongArity {
                        name: "INFO".into(),
                        expected: "2",
                        got: n_args,
                    });
                }

                let subtype = iter.next().unwrap();
                let ownership = match subtype.to_ascii_uppercase().as_str() {
                    "SYSTEM" => Ownership::Local,
                    "SHARD" => Ownership::Scatter,
                    unknown => {
                        return Err(CommandError::UnknownCommand {
                            name: format!("INFO {unknown}"),
                        });
                    }
                };
                let command = Command {
                    kind: CommandKind::Info,
                    key: None,
                    args: vec![subtype.to_ascii_uppercase()],
                    ownership,
                };
                Ok(command)
            }

            "PING" => {
                if n_args < 1 {
                    return Err(CommandError::WrongArity {
                        name: "PING".into(),
                        expected: "1",
                        got: n_args,
                    });
                }

                let command = Command {
                    kind: CommandKind::Ping,
                    key: None,
                    args: vec![],
                    ownership: Ownership::Local,
                };
                Ok(command)
            }

            "SHARD" => {
                if n_args < 2 {
                    return Err(CommandError::WrongArity {
                        name: "SHARD".into(),
                        expected: "2",
                        got: n_args,
                    });
                }

                let key = iter.next().unwrap();
                let command = Command {
                    kind: CommandKind::Shard,
                    key: Some(key),
                    args: iter.collect(),
                    ownership: Ownership::Local,
                };

                Ok(command)
            }

            unknown => Err(CommandError::UnknownCommand {
                name: unknown.into(),
            }),
        }
    }
}
