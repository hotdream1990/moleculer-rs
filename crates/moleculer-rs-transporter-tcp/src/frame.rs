// Ported from moleculerjs/moleculer src/transporters/tcp/{constants,parser,tcp-writer}.js

use std::io;

use moleculer_rs_core::PacketType;
use tokio::io::{AsyncRead, AsyncReadExt};

/// 1 byte CRC + 4 bytes length + 1 byte type.
const HEADER_SIZE: usize = 6;

/// What a packet reserves before its bytes arrive.
const FIRST_CHUNK: usize = 64 * 1024;

/// Packet kinds that travel over TCP.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Packet(PacketType),
    GossipReq,
    GossipRes,
    GossipHello,
}

impl Kind {
    pub fn id(self) -> u8 {
        match self {
            Self::Packet(PacketType::Event) => 1,
            Self::Packet(PacketType::Request) => 2,
            Self::Packet(PacketType::Response) => 3,
            Self::Packet(PacketType::Ping) => 4,
            Self::Packet(PacketType::Pong) => 5,
            Self::GossipReq => 6,
            Self::GossipRes => 7,
            Self::GossipHello => 8,
            // Never sent over TCP.
            Self::Packet(_) => 0,
        }
    }

    pub fn from_id(id: u8) -> Option<Self> {
        Some(match id {
            1 => Self::Packet(PacketType::Event),
            2 => Self::Packet(PacketType::Request),
            3 => Self::Packet(PacketType::Response),
            4 => Self::Packet(PacketType::Ping),
            5 => Self::Packet(PacketType::Pong),
            6 => Self::GossipReq,
            7 => Self::GossipRes,
            8 => Self::GossipHello,
            _ => return None,
        })
    }

    /// Kind of a topic command such as `REQ`.
    pub fn from_command(cmd: &str) -> Option<Self> {
        [
            PacketType::Event,
            PacketType::Request,
            PacketType::Response,
            PacketType::Ping,
            PacketType::Pong,
        ]
        .into_iter()
        .find(|kind| kind.as_str() == cmd)
        .map(Self::Packet)
    }

    /// Gossip packets don't update the "last used" time of a connection.
    pub fn is_gossip(self) -> bool {
        !matches!(self, Self::Packet(_))
    }
}

/// Header and payload of one packet.
pub(crate) fn encode(kind: Kind, payload: &[u8]) -> Vec<u8> {
    let len = (payload.len() + HEADER_SIZE) as i32;
    let mut out = Vec::with_capacity(len as usize);
    out.push(0);
    out.extend_from_slice(&len.to_be_bytes());
    out.push(kind.id());
    out[0] = out[1..HEADER_SIZE].iter().fold(0, |crc, b| crc ^ b);
    out.extend_from_slice(payload);
    out
}

/// Reads one packet. `Ok(None)` means the peer closed the connection.
pub(crate) async fn read<R: AsyncRead + Unpin>(
    reader: &mut R,
    max_packet_size: usize,
) -> io::Result<Option<(Kind, Vec<u8>)>> {
    let mut header = [0u8; HEADER_SIZE];
    match reader.read_exact(&mut header).await {
        Ok(_) => {}
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(err) => return Err(err),
    }
    let crc = header[1..].iter().fold(0, |crc, b| crc ^ b);
    if crc != header[0] {
        return Err(invalid(format!("invalid packet CRC {crc}")));
    }
    let len = i32::from_be_bytes([header[1], header[2], header[3], header[4]]);
    let len = usize::try_from(len)
        .ok()
        .filter(|len| *len >= HEADER_SIZE)
        .ok_or_else(|| invalid(format!("invalid packet length {len}")))?;
    if max_packet_size > 0 && len > max_packet_size {
        return Err(invalid(format!(
            "packet is larger than the max packet size ({len} > {max_packet_size})"
        )));
    }
    let kind = Kind::from_id(header[5])
        .ok_or_else(|| invalid(format!("unsupported packet ID {}", header[5])))?;
    // The buffer grows with the bytes that arrive: a header alone must not reserve `len` bytes.
    let want = len - HEADER_SIZE;
    let mut payload = Vec::with_capacity(want.min(FIRST_CHUNK));
    let got = (&mut *reader)
        .take(want as u64)
        .read_to_end(&mut payload)
        .await?;
    if got < want {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(Some((kind, payload)))
}

fn invalid(msg: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}
