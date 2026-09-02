use std::sync::RwLock;

use clap::parser::ValueSource::CommandLine;
use redis_protocol::resp2::types::OwnedFrame;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

use crate::{
    admin::topology::handle_topology,
    cachelib::{
        command::{Command, CommandError, CommandKind, Ownership},
        commands::{
            info::{fetch_system_info, handle_info},
            ping::handle_ping,
        },
    },
    nwlib::resp::{decode_command, encode_frame, frame_into_keywords},
};

const READ_BUFFER_SIZE: usize = 1024;
const MAX_FRAME_SIZE: usize = 1024 * 1024;

pub async fn admin_listen() -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:44888").await?;
    println!("Server running on 127.0.0.1:44888");

    loop {
        let (mut stream, addr) = listener.accept().await?;
        println!("New connection from: {}", addr);

        tokio::spawn(async move {
            let mut buf = vec![0; READ_BUFFER_SIZE];
            let mut pending = Vec::with_capacity(READ_BUFFER_SIZE);

            loop {
                let n = match stream.read(&mut buf).await {
                    Ok(0) => {
                        println!("connection closed by peer");
                        break;
                    }
                    Ok(n) => n,
                    Err(e) => {
                        eprintln!("read error: {e}");
                        break;
                    }
                };

                pending.extend_from_slice(&buf[..n]);
                let mut processed = 0;

                loop {
                    let (frame, consumed) = match decode_command(&pending[processed..]) {
                        Ok(Some((frame, consumed))) => {
                            if consumed > MAX_FRAME_SIZE {
                                write_resp_error(
                                    &mut stream,
                                    format!("ERR frame exceeds {MAX_FRAME_SIZE} byte limit"),
                                )
                                .await;
                                return;
                            }
                            (frame, consumed)
                        }
                        Ok(None) => {
                            if pending.len() - processed > MAX_FRAME_SIZE {
                                write_resp_error(
                                    &mut stream,
                                    format!("ERR frame exceeds {MAX_FRAME_SIZE} byte limit"),
                                )
                                .await;
                                return;
                            }
                            break;
                        }
                        Err(error) => {
                            eprintln!("malformed RESP frame: {error}");
                            write_resp_error(
                                &mut stream,
                                CommandError::MalformedFrame.to_resp_error(),
                            )
                            .await;
                            return;
                        }
                    };

                    let response: Result<_, _> = consume(frame_into_keywords(frame)).await;
                    processed += consumed;

                    let frame = match response {
                        Ok(message) => OwnedFrame::BulkString(message.into_bytes()),
                        Err(error) => OwnedFrame::Error(error.to_resp_error()),
                    };
                    let Ok(encoded) = encode_frame(&frame) else {
                        return;
                    };

                    if stream.write_all(&encoded).await.is_err() {
                        return;
                    }
                }

                if processed != 0 {
                    pending.drain(..processed);
                }
            }
        });
    }
}

async fn write_resp_error(stream: &mut TcpStream, message: String) {
    if let Ok(encoded) = encode_frame(&OwnedFrame::Error(message)) {
        let _ = stream.write_all(&encoded).await;
    }
}

#[derive(Clone)]
pub enum AdminCommandKind {
    Ping,
    Info,
    Topology,
}

async fn consume(command: Vec<String>) -> Result<String, CommandError> {
    if command.is_empty() {
        return Err(CommandError::MalformedFrame);
    }

    let n_args = command.len();
    let mut iter = command.into_iter();
    let cmd = iter.next().unwrap();

    match cmd.to_ascii_uppercase().as_str() {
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

            return handle_ping(command);
        }
        "INFO" => {
            if n_args != 1 {
                return Err(CommandError::WrongArity {
                    name: "INFO".into(),
                    expected: "1",
                    got: n_args,
                });
            }

            let command = Command {
                kind: CommandKind::Info,
                key: None,
                args: vec!["SYSTEM".into()],
                ownership: Ownership::Local,
            };

            return handle_info(command);
        }
        "TOPOLOGY" => {
            if n_args < 2 {
                return Err(CommandError::WrongArity {
                    name: "TOPOLOGY".into(),
                    expected: "2",
                    got: n_args,
                });
            }

            let command = Command {
                kind: CommandKind::Topology,
                key: None,
                args: vec![iter.next().unwrap()],
                ownership: Ownership::Local,
            };

            return handle_topology(command);
        }
        unknown => Err(CommandError::UnknownCommand {
            name: unknown.into(),
        }),
    }
}
