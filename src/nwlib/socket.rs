use socket2::{Domain, Socket, Type};
use std::net::{Ipv4Addr, SocketAddr, TcpListener};

pub fn build_reuseport_listener(ipaddr: String, port: u16) -> Option<TcpListener> {
    let socket = Socket::new(Domain::IPV4, Type::STREAM, None).ok()?;

    #[cfg(unix)]
    socket.set_reuse_port(true).ok()?;

    socket.set_reuse_address(true).ok()?;

    let ip: Ipv4Addr = ipaddr.parse().ok()?;
    let addr = SocketAddr::new(ip.into(), port);

    socket.bind(&addr.into()).ok()?;
    socket.listen(1024).ok()?;

    Some(socket.into())
}
