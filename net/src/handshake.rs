use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use field::Hash;
use futures::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use runtime::Runtime;

use crate::peers::{is_public, PeerBook};

const MAGIC: [u8; 4] = 2480357196u32.to_be_bytes();
const VERSION: u8 = 16;
const VERACK: u8 = 17;
const GETADDR: u8 = 20;
const ADDR: u8 = 21;
const CHECK_PUBLIC: u8 = 23;
const MAX_VERSION_BYTES: usize = 87 + 255 + 155 + 4;
const TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Debug)]
pub(crate) struct LocalVersion {
    pub key: [u8; 16],
    pub name: String,
    pub user_agent: &'static str,
    pub listen_port: u16,
    pub services: u64,
    pub genesis: Hash,
    pub chain_id: u32,
    pub kinds: Vec<u8>,
    pub height: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct PeerVersion {
    pub name: [u8; 16],
    pub key: [u8; 16],
    pub listen_port: u16,
    pub services: u64,
    pub relay: bool,
    pub kinds: Vec<u8>,
}

impl LocalVersion {
    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(110);
        // Chain zero keeps the original VERSION bytes. Nonzero chains require
        // v3 and never fall back to a genesis-only handshake.
        let version = if self.chain_id == 0 { 2u16 } else { 3 };
        out.extend_from_slice(&version.to_be_bytes());
        out.extend_from_slice(&self.services.to_be_bytes());
        out.extend_from_slice(&self.key);
        let mut name = [b' '; 16];
        let len = self.name.len().min(16);
        name[..len].copy_from_slice(&self.name.as_bytes()[..len]);
        out.extend_from_slice(&name);
        out.extend_from_slice(&self.listen_port.to_be_bytes());
        out.extend_from_slice(self.genesis.as_ref());
        out.extend_from_slice(&self.height.to_be_bytes());
        out.push(1);
        let user_agent = self.user_agent.as_bytes();
        out.push(user_agent.len() as u8);
        out.extend_from_slice(user_agent);
        out.push(self.kinds.len() as u8);
        out.extend_from_slice(&self.kinds);
        if self.chain_id != 0 {
            out.extend_from_slice(&self.chain_id.to_be_bytes());
        }
        out
    }
}

async fn magic(stream: &mut (impl AsyncRead + AsyncWrite + Unpin), dial: bool) -> io::Result<()> {
    if dial {
        stream.write_all(&MAGIC).await?;
    }
    let mut remote = [0; 4];
    stream.read_exact(&mut remote).await?;
    if remote != MAGIC {
        return Err(invalid("unexpected TCP magic"));
    }
    if !dial {
        stream.write_all(&MAGIC).await?;
    }
    Ok(())
}

pub(crate) async fn exchange(
    runtime: &Runtime,
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    outbound: bool,
    local: &LocalVersion,
    peers: &PeerBook,
    accept: bool,
) -> io::Result<Option<PeerVersion>> {
    if !outbound && !accept {
        return Err(invalid("inbound session disabled"));
    }
    runtime
        .timeout(TIMEOUT, async {
            magic(stream, outbound).await?;
            if outbound {
                transport::write_frame(stream, VERSION, &local.encode()).await?;
            }
            let frame = transport::read_frame(stream, MAX_VERSION_BYTES).await?;
            if !outbound && frame.body.is_empty() {
                match frame.kind {
                    CHECK_PUBLIC => {
                        transport::write_frame(stream, CHECK_PUBLIC, &local.key).await?;
                        return Ok(None);
                    }
                    GETADDR => {
                        transport::write_frame(stream, ADDR, &peers.addresses()).await?;
                        return Ok(None);
                    }
                    _ => {}
                }
            }
            if frame.kind != VERSION {
                return Err(invalid("unexpected VERSION or inbound session disabled"));
            }
            let remote = parse_version(&frame.body, local)?;
            if !outbound {
                transport::write_frame(stream, VERSION, &local.encode()).await?;
            }
            transport::write_frame(stream, VERACK, &[]).await?;
            let ack = transport::read_frame(stream, 0).await?;
            if ack.kind != VERACK {
                return Err(invalid("expected VERACK"));
            }
            Ok(Some(remote))
        })
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "P2P handshake timeout"))?
}

fn parse_version(body: &[u8], local: &LocalVersion) -> io::Result<PeerVersion> {
    let body = if local.chain_id == 0 {
        body
    } else {
        body.strip_suffix(&local.chain_id.to_be_bytes())
            .ok_or_else(|| invalid("wrong chain ID"))?
    };
    let version = if local.chain_id == 0 { 2u16 } else { 3 };
    if body.len() < 87 || body[..2] != version.to_be_bytes() {
        return Err(invalid("invalid VERSION"));
    }
    let key: [u8; 16] = body[10..26].try_into().unwrap();
    if key == local.key || key == [0; 16] || &body[44..76] != local.genesis.as_ref() {
        return Err(invalid("invalid peer identity or chain"));
    }
    let offset = 86 + body[85] as usize;
    let Some((&count, custom)) = body.get(offset..).and_then(|tail| tail.split_first()) else {
        return Err(invalid("VERSION agent truncated"));
    };
    if custom.len() != count as usize
        || custom.iter().any(|kind| *kind <= 100)
        || custom.array_windows().any(|[a, b]| a >= b)
    {
        return Err(invalid("invalid VERSION custom types"));
    }
    Ok(PeerVersion {
        name: body[26..42].try_into().unwrap(),
        key,
        services: u64::from_be_bytes(body[2..10].try_into().unwrap()),
        listen_port: u16::from_be_bytes(body[42..44].try_into().unwrap()),
        relay: body[84] != 0,
        kinds: custom
            .iter()
            .copied()
            .filter(|k| local.kinds.contains(k))
            .collect(),
    })
}

pub(crate) async fn probe(runtime: &Runtime, addr: SocketAddr, key: [u8; 16]) -> bool {
    if !is_public(addr) {
        return false;
    }
    runtime
        .timeout(Duration::from_secs(3), async {
            let mut stream = runtime.connect(addr).await?;
            magic(&mut stream, true).await?;
            transport::write_frame(&mut stream, CHECK_PUBLIC, &[]).await?;
            let response = transport::read_frame(&mut stream, 16).await?;
            Ok::<_, io::Error>(response.kind == CHECK_PUBLIC && response.body == key)
        })
        .await
        .is_ok_and(|result| result.unwrap_or(false))
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
