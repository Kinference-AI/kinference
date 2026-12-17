use std::net::IpAddr;

use crate::listener::Listener;

#[derive(Debug, Clone)]
pub struct Bind {
    pub name: String,
    pub address: IpAddr,
    pub port: u16,
    pub bind_protocol: BindProtocol,
    pub listeners: Vec<Listener>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BindProtocol {
    Tls,
    Http,
    Tcp,
}
