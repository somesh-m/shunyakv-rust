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
}

pub enum Ownership {
    Local,
    Remote { owner_shard: usize },
}

pub struct Command {
    pub kind: CommandKind,
    pub key: Option<String>,
    pub args: Vec<String>,
    pub ownership: Ownership,
}

pub enum CommandKind {
    Get,
    Set,
    Del,
    Ping,
    Info,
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

            unknown => Err(CommandError::UnknownCommand {
                name: unknown.into(),
            }),
        }
    }
}
