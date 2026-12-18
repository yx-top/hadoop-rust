//! Blocking Hadoop HDFS DataTransferProtocol v28 server and client.
use crate::{
    BlockId, BlockStore, DATA_TRANSFER_VERSION, DataNodeError, Result, StagedBlock, wire::*,
};
use hadoop_ipc::tls::{ClientIdentity, Transport};
use prost::Message;
use std::{
    io::{Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
const MAX_FRAME: usize = 16 * 1024 * 1024;
fn invalid(s: impl Into<String>) -> DataNodeError {
    DataNodeError::InvalidMeta(s.into())
}
pub fn read_message<M: Message + Default>(r: &mut impl Read) -> Result<M> {
    let mut n = 0usize;
    for shift in (0..35).step_by(7) {
        let mut b = [0];
        r.read_exact(&mut b)?;
        n |= ((b[0] & 127) as usize) << shift;
        if b[0] & 128 == 0 {
            if n > MAX_FRAME {
                return Err(invalid("protobuf frame too large"));
            }
            let mut b = vec![0; n];
            r.read_exact(&mut b)?;
            return M::decode(&*b).map_err(|e| invalid(e.to_string()));
        }
    }
    Err(invalid("invalid protobuf varint"))
}
pub fn write_message<M: Message>(w: &mut impl Write, m: &M) -> Result<()> {
    let b = m.encode_length_delimited_to_vec();
    w.write_all(&b)?;
    w.flush()?;
    Ok(())
}
fn send_op<M: Message>(s: &mut impl Write, op: u8, m: &M) -> Result<()> {
    let mut header = Vec::with_capacity(m.encoded_len() + 8);
    header.extend_from_slice(&DATA_TRANSFER_VERSION.to_be_bytes());
    header.push(op);
    header.extend_from_slice(&m.encode_length_delimited_to_vec());
    s.write_all(&header)?;
    Ok(())
}
fn response(status: i32, message: Option<String>) -> Response {
    Response {
        status,
        message,
        first_bad_link: None,
        read_checksum: None,
    }
}
fn block(b: &ExtendedBlock) -> BlockId {
    BlockId::new(&b.pool_id, b.block_id, b.generation_stamp)
}
fn checksum(data: &[u8], kind: i32) -> u32 {
    match kind {
        1 => crc32fast::hash(data),
        _ => crc32c::crc32c(data),
    }
}
fn checksums(data: &[u8], c: &Checksum) -> Vec<u8> {
    if c.kind == 0 {
        return vec![];
    }
    data.chunks(c.bytes_per_checksum as usize)
        .flat_map(|d| checksum(d, c.kind).to_be_bytes())
        .collect()
}
fn valid_checksum(c: &Checksum) -> Result<()> {
    if !(0..=2).contains(&c.kind) || c.bytes_per_checksum == 0 || c.bytes_per_checksum > 1024 * 1024
    {
        return Err(invalid("unsupported checksum"));
    }
    Ok(())
}
struct Packet {
    h: PacketHeader,
    crc: Vec<u8>,
    data: Vec<u8>,
}
impl Packet {
    fn read(r: &mut impl Read) -> Result<Self> {
        let mut n = [0; 4];
        r.read_exact(&mut n)?;
        let n = u32::from_be_bytes(n) as usize;
        let mut h = [0; 2];
        r.read_exact(&mut h)?;
        let hn = u16::from_be_bytes(h) as usize;
        if !(4..=MAX_FRAME).contains(&n) || hn > 1024 {
            return Err(invalid("packet too large"));
        }
        let mut hb = vec![0; hn];
        r.read_exact(&mut hb)?;
        let h = PacketHeader::decode(&*hb).map_err(|e| invalid(e.to_string()))?;
        let dn = usize::try_from(h.data_len).map_err(|_| invalid("negative data length"))?;
        let cn = n
            .checked_sub(4 + dn)
            .ok_or_else(|| invalid("invalid packet length"))?;
        let mut crc = vec![0; cn];
        let mut data = vec![0; dn];
        r.read_exact(&mut crc)?;
        r.read_exact(&mut data)?;
        Ok(Self { h, crc, data })
    }
    fn write(&self, w: &mut impl Write) -> Result<()> {
        // Combine the short prefix, checksum and payload writes into one
        // flush for small packets. Large payloads bypass this buffer.
        let mut w = std::io::BufWriter::with_capacity(4096, w);
        let h = self.h.encode_to_vec();
        w.write_all(&((4 + self.crc.len() + self.data.len()) as u32).to_be_bytes())?;
        w.write_all(&(h.len() as u16).to_be_bytes())?;
        w.write_all(&h)?;
        w.write_all(&self.crc)?;
        w.write_all(&self.data)?;
        w.flush()?;
        Ok(())
    }
}
/// Serve independent connections in threads; returns only on listener failure.
pub fn serve(store: BlockStore, addr: SocketAddr) -> Result<()> {
    serve_listener(store, TcpListener::bind(addr)?)
}
pub fn serve_listener(store: BlockStore, listener: TcpListener) -> Result<()> {
    serve_listener_with_limit(store, listener, 8)
}
struct ConnectionPermit(Arc<AtomicUsize>);
impl Drop for ConnectionPermit {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}
fn permit(active: &Arc<AtomicUsize>, limit: usize) -> Option<ConnectionPermit> {
    active
        .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
            (n < limit).then_some(n + 1)
        })
        .ok()
        .map(|_| ConnectionPermit(Arc::clone(active)))
}
/// Bound active connections and their worker threads. Excess sockets are closed.
pub fn serve_listener_with_limit(
    store: BlockStore,
    listener: TcpListener,
    limit: usize,
) -> Result<()> {
    if limit == 0 || limit > 128 {
        return Err(invalid("connection limit must be 1..128"));
    }
    let active = Arc::new(AtomicUsize::new(0));
    for s in listener.incoming() {
        let s = s?;
        let Some(permit) = permit(&active, limit) else {
            continue;
        };
        let store = store.clone();
        std::thread::spawn(move || {
            let _permit = permit;
            let _ = handle_owned_connection(&store, s);
        });
    }
    Ok(())
}
/// Handle one owned socket, enforcing the configured TLS policy.
pub fn handle_owned_connection(store: &BlockStore, mut s: TcpStream) -> Result<()> {
    configure(&s)?;
    if let Some(tls) = &store.transfer_tls {
        let (mut transport, principal) =
            tls.0.accept_stream(s).map_err(|e| invalid(e.to_string()))?;
        let result = handle_transport(store, &mut transport, Some(&principal));
        let _ = transport.shutdown();
        result
    } else {
        handle_transport(store, &mut s, None)
    }
}
pub fn handle_connection(store: &BlockStore, s: &mut TcpStream) -> Result<()> {
    if store.transfer_tls.is_some() {
        return Err(invalid("TLS transport required"));
    }
    configure(s)?;
    handle_transport(store, s, None)
}
fn configure(s: &TcpStream) -> Result<()> {
    s.set_nodelay(true)?;
    s.set_read_timeout(Some(Duration::from_secs(30)))?;
    s.set_write_timeout(Some(Duration::from_secs(30)))?;
    Ok(())
}
fn handle_transport(
    store: &BlockStore,
    s: &mut (impl Read + Write),
    principal: Option<&str>,
) -> Result<()> {
    let mut v = [0; 2];
    s.read_exact(&mut v)?;
    if u16::from_be_bytes(v) != DATA_TRANSFER_VERSION {
        return Err(invalid("unsupported DataTransferProtocol version"));
    }
    let mut op = [0];
    s.read_exact(&mut op)?;
    match op[0] {
        80 => receive_write(store, s, principal),
        81 => send_read(store, s, principal),
        _ => {
            write_message(s, &response(7, Some("unsupported operation".into())))?;
            Err(invalid("unsupported operation"))
        }
    }
}
fn receive_write(
    store: &BlockStore,
    s: &mut (impl Read + Write),
    principal: Option<&str>,
) -> Result<()> {
    let mut req: WriteBlock = read_message(s)?;
    valid_checksum(&req.requested_checksum)?;
    if req.stage != 6 {
        write_message(
            s,
            &response(7, Some("only PIPELINE_SETUP_CREATE is supported".into())),
        )?;
        return Err(invalid("unsupported construction stage"));
    }
    let id = block(&req.header.base_header.block);
    if let Err(e) = store.authorize_block(
        principal,
        req.header.base_header.token.as_ref(),
        &id,
        crate::token::BlockAccess::Write,
    ) {
        write_message(s, &response(5, Some(e.to_string())))?;
        return Err(e);
    }

    let block_lock = store.block_lock(&id)?;
    let guard = match block_lock.try_lock() {
        Ok(guard) => guard,
        Err(_) => {
            write_message(s, &response(1, Some("block write busy; retry".into())))?;
            return Err(invalid("block write busy"));
        }
    };
    // Validate the entire pipeline before opening any outbound connection.
    for target in &req.targets {
        let port =
            u16::try_from(target.id.xfer_port).map_err(|_| invalid("invalid downstream port"))?;
        let ip = target
            .id
            .ip_addr
            .parse()
            .map_err(|_| invalid("invalid downstream IP"))?;
        if !store.allows_peer(SocketAddr::new(ip, port)) {
            write_message(
                s,
                &response(1, Some("downstream endpoint is not an allowed peer".into())),
            )?;
            return Err(invalid("downstream endpoint is not an allowed peer"));
        }
    }
    let mut downstream = None;
    if !req.targets.is_empty() {
        let target = req.targets.remove(0);
        let port =
            u16::try_from(target.id.xfer_port).map_err(|_| invalid("invalid downstream port"))?;
        let ip = target
            .id
            .ip_addr
            .parse()
            .map_err(|_| invalid("invalid downstream IP"))?;
        let addr = SocketAddr::new(ip, port).to_string();
        match addr
            .parse::<SocketAddr>()
            .map_err(|_| invalid("invalid downstream address"))
            .and_then(|addr| connect_transport(addr, store.transfer_tls.as_ref().map(|tls| &tls.1)))
        {
            Ok(mut d) => {
                send_op(&mut d, 80, &req)?;
                let r: Response = read_message(&mut d)?;
                if r.status != 0 {
                    write_message(s, &r)?;
                    return Err(invalid("downstream rejected write"));
                }
                downstream = Some(d)
            }
            Err(e) => {
                let mut r = response(1, Some(e.to_string()));
                r.first_bad_link = Some(addr);
                write_message(s, &r)?;
                return Err(e);
            }
        }
    }
    let mut writer = Some(StagedBlock::create(
        store,
        &id,
        req.requested_checksum.kind,
        req.requested_checksum.bytes_per_checksum as usize,
    )?);
    write_message(s, &response(0, None))?;
    let started = Instant::now();
    // DFSClient's DataStreamer sequence continues across blocks; a new CREATE
    // connection establishes its baseline with the first ordinary packet.
    let mut expected_seq: Option<i64> = None;
    loop {
        if started.elapsed() > Duration::from_secs(120) {
            return Err(invalid("write session deadline exceeded"));
        }
        let p = Packet::read(s)?;
        let received = writer.as_ref().expect("active block writer").len();
        if received.saturating_add(p.data.len() as u64) > 128 * 1024 * 1024 {
            return Err(invalid("block exceeds 128 MiB limit"));
        }
        let is_heartbeat = p.h.seqno == -1;
        if is_heartbeat && p.h.last {
            return Err(invalid("heartbeat cannot terminate a block"));
        }
        if (p.h.last || is_heartbeat) && !p.data.is_empty() {
            return Err(invalid("terminal and heartbeat packets must be empty"));
        }
        if !is_heartbeat
            && (p.h.seqno < 0
                || p.h.offset != received as i64
                || expected_seq.is_some_and(|seq| p.h.seqno != seq))
        {
            return Err(invalid("packet sequence or offset mismatch"));
        }
        let next_seq = if is_heartbeat || p.h.last {
            expected_seq
        } else {
            Some(
                p.h.seqno
                    .checked_add(1)
                    .ok_or_else(|| invalid("packet sequence overflow"))?,
            )
        };
        let valid = p.crc == checksums(&p.data, &req.requested_checksum);
        if !valid {
            write_message(
                s,
                &Ack {
                    seqno: p.h.seqno,
                    reply: vec![2],
                    flag: vec![2],
                },
            )?;
            return Err(DataNodeError::Checksum(
                received as usize / req.requested_checksum.bytes_per_checksum as usize,
            ));
        }
        if let Some(d) = &mut downstream {
            p.write(d)?;
        }
        if !is_heartbeat {
            writer
                .as_mut()
                .expect("active block writer")
                .append(&p.data, p.h.sync.unwrap_or(false) && !p.h.last)?;
            expected_seq = next_seq;
        }
        let mut statuses = vec![0];
        if let Some(d) = &mut downstream {
            let a: Ack = read_message(d)?;
            if a.seqno != p.h.seqno {
                return Err(invalid("downstream ACK sequence mismatch"));
            }
            statuses.extend(a.reply);
            if statuses.iter().any(|x| *x != 0) {
                write_message(
                    s,
                    &Ack {
                        seqno: p.h.seqno,
                        flag: statuses.iter().map(|x| *x as u32).collect(),
                        reply: statuses,
                    },
                )?;
                return Err(invalid("downstream write failed"));
            }
        }
        if p.h.last {
            writer
                .take()
                .expect("active block writer")
                .finish(store, &guard)?;
        }
        write_message(
            s,
            &Ack {
                seqno: p.h.seqno,
                flag: statuses.iter().map(|x| *x as u32).collect(),
                reply: statuses,
            },
        )?;
        if p.h.last {
            break;
        }
    }
    Ok(())
}
fn send_read(
    store: &BlockStore,
    s: &mut (impl Read + Write),
    principal: Option<&str>,
) -> Result<()> {
    let req: ReadBlock = read_message(s)?;
    let id = block(&req.header.base_header.block);
    if let Err(e) = store.authorize_block(
        principal,
        req.header.base_header.token.as_ref(),
        &id,
        crate::token::BlockAccess::Read,
    ) {
        write_message(s, &response(5, Some(e.to_string())))?;
        return Err(e);
    }

    let (dp, mp) = store.paths(&id)?;
    let mut data = std::fs::File::open(dp)?;
    let mut meta = std::fs::File::open(mp)?;
    let block_len = data.metadata()?.len();
    if block_len > 128 * 1024 * 1024 {
        return Err(invalid("block exceeds 128 MiB limit"));
    }
    let (kind, bpc) = BlockStore::meta_header(&mut meta)?;
    if req.offset > block_len {
        write_message(s, &response(3, Some("offset past block".into())))?;
        return Err(invalid("offset past block"));
    }
    let start = (req.offset / bpc as u64 * bpc as u64) as usize;
    let requested_end = req.offset.saturating_add(req.len).min(block_len);
    let end = if req.len == 0 {
        start
    } else {
        requested_end
            .div_ceil(bpc as u64)
            .saturating_mul(bpc as u64)
            .min(block_len) as usize
    };
    use std::io::{Seek, SeekFrom};
    data.seek(SeekFrom::Start(start as u64))?;
    meta.seek(SeekFrom::Start(
        7 + if kind == 0 {
            0
        } else {
            start as u64 / bpc as u64 * 4
        },
    ))?;
    let expected_meta = 7 + if kind == 0 {
        0
    } else {
        block_len.div_ceil(bpc as u64) * 4
    };
    if meta.metadata()?.len() != expected_meta {
        return Err(invalid("invalid checksum file length"));
    }
    let packet_size = (64 * 1024 / bpc).max(1) * bpc;
    let mut read_packet = |off: usize| -> Result<Vec<u8>> {
        let mut bytes = vec![0; packet_size.min(end.saturating_sub(off))];
        data.read_exact(&mut bytes)?;
        if kind != 0 {
            for (i, chunk) in bytes.chunks(bpc).enumerate() {
                let mut crc = [0; 4];
                meta.read_exact(&mut crc)?;
                if checksum(chunk, kind) != u32::from_be_bytes(crc) {
                    if let Ok(mut cache) = store.verified.lock()
                        && let Some(known) = cache.get_mut(&id)
                    {
                        known.corrupt = true;
                    }
                    return Err(DataNodeError::Checksum(off / bpc + i));
                }
            }
        }
        Ok(bytes)
    };
    let mut next = match read_packet(start) {
        Ok(p) => p,
        Err(e) => {
            write_message(s, &response(2, Some(e.to_string())))?;
            return Err(e);
        }
    };
    let c = Checksum {
        kind: if req.send_checksums.unwrap_or(true) {
            kind
        } else {
            0
        },
        bytes_per_checksum: bpc as u32,
    };
    let mut r = response(0, None);
    r.read_checksum = Some(ReadChecksum {
        checksum: c.clone(),
        chunk_offset: start as u64,
    });
    write_message(s, &r)?;
    let mut off = start;
    let mut seq = 0;
    while off < end {
        let chunk = next;
        let p = Packet {
            h: PacketHeader {
                offset: off as i64,
                seqno: seq,
                last: false,
                data_len: chunk.len() as i32,
                sync: None,
            },
            crc: checksums(&chunk, &c),
            data: chunk,
        };
        p.write(s)?;
        off += p.data.len();
        seq += 1;
        next = read_packet(off)?;
    }
    Packet {
        h: PacketHeader {
            offset: off as i64,
            seqno: seq,
            last: true,
            data_len: 0,
            sync: None,
        },
        crc: vec![],
        data: vec![],
    }
    .write(s)?;
    let _: ReadStatus = read_message(s)?;
    Ok(())
}
fn header(id: &BlockId) -> ClientHeader {
    ClientHeader {
        base_header: BaseHeader {
            token: None,
            block: ExtendedBlock {
                pool_id: id.pool_id.clone(),
                block_id: id.block_id,
                generation_stamp: id.generation_stamp,
                num_bytes: None,
            },
        },
        client_name: "rust-hdfs-client".into(),
    }
}
fn connect(addr: SocketAddr) -> Result<TcpStream> {
    let s = TcpStream::connect_timeout(&addr, Duration::from_secs(10))?;
    s.set_nodelay(true)?;
    s.set_read_timeout(Some(Duration::from_secs(30)))?;
    s.set_write_timeout(Some(Duration::from_secs(30)))?;
    Ok(s)
}
fn connect_transport(addr: SocketAddr, tls: Option<&ClientIdentity>) -> Result<Box<dyn Transport>> {
    let stream = connect(addr)?;
    match tls {
        Some(tls) => tls
            .connect_stream(stream)
            .map_err(|e| invalid(e.to_string())),
        None => Ok(Box::new(stream)),
    }
}
/// Write through a true downstream pipeline; ACKs include every replica.
pub fn write_block(addresses: &[SocketAddr], id: &BlockId, data: &[u8]) -> Result<()> {
    write_block_with_tls(addresses, id, data, None)
}
pub fn write_block_with_tls(
    addresses: &[SocketAddr],
    id: &BlockId,
    data: &[u8],
    tls: Option<&ClientIdentity>,
) -> Result<()> {
    write_block_authorized(addresses, id, data, tls, None)
}
pub fn write_block_authorized(
    addresses: &[SocketAddr],
    id: &BlockId,
    data: &[u8],
    tls: Option<&ClientIdentity>,
    token: Option<&hadoop_protocol::TokenProto>,
) -> Result<()> {
    if data.len() > 128 * 1024 * 1024 {
        return Err(invalid("block exceeds 128 MiB limit"));
    }
    let first = *addresses.first().ok_or_else(|| invalid("empty pipeline"))?;
    let mut s = connect_transport(first, tls)?;
    let mut req = WriteBlock {
        header: header(id),
        targets: addresses[1..]
            .iter()
            .map(|a| Node {
                id: NodeId {
                    ip_addr: a.ip().to_string(),
                    host_name: a.ip().to_string(),
                    uuid: format!("dn-{a}"),
                    xfer_port: a.port() as u32,
                    info_port: 0,
                    ipc_port: 0,
                },
            })
            .collect(),
        stage: 6,
        pipeline_size: addresses.len() as u32,
        min_bytes_rcvd: 0,
        max_bytes_rcvd: 0,
        latest_generation_stamp: id.generation_stamp,
        requested_checksum: Checksum {
            kind: 2,
            bytes_per_checksum: 512,
        },
    };
    req.header.base_header.token = token.cloned();
    send_op(&mut s, 80, &req)?;
    let r: Response = read_message(&mut s)?;
    if r.status != 0 {
        return Err(invalid(format!("write rejected: {:?}", r.message)));
    }
    let mut off = 0;
    let mut seq = 0;
    // One outstanding sync ACK per packet. Batch up to 512 CRC32C chunks
    // per packet to amortize the fsync of both replica files on every hop.
    // The final packet still requires its own durable publication ACK.
    for chunk in data.chunks(256 * 1024) {
        let p = Packet {
            h: PacketHeader {
                offset: off,
                seqno: seq,
                last: false,
                data_len: chunk.len() as i32,
                sync: Some(true),
            },
            crc: checksums(chunk, &req.requested_checksum),
            data: chunk.to_vec(),
        };
        p.write(&mut s)?;
        verify_ack(&mut s, seq, addresses.len())?;
        off += chunk.len() as i64;
        seq += 1;
    }
    Packet {
        h: PacketHeader {
            offset: off,
            seqno: seq,
            last: true,
            data_len: 0,
            sync: Some(true),
        },
        crc: vec![],
        data: vec![],
    }
    .write(&mut s)?;
    verify_ack(&mut s, seq, addresses.len())
}
fn verify_ack(s: &mut impl Read, seq: i64, n: usize) -> Result<()> {
    let a: Ack = read_message(s)?;
    if a.seqno != seq || a.reply.len() != n || a.reply.iter().any(|x| *x != 0) {
        return Err(invalid("pipeline ACK failure"));
    }
    Ok(())
}
/// Read a range, verify wire checksums and report CHECKSUM_OK.
pub fn read_block(addr: SocketAddr, id: &BlockId, offset: u64, len: u64) -> Result<Vec<u8>> {
    read_block_with_tls(addr, id, offset, len, None)
}
pub fn read_block_with_tls(
    addr: SocketAddr,
    id: &BlockId,
    offset: u64,
    len: u64,
    tls: Option<&ClientIdentity>,
) -> Result<Vec<u8>> {
    read_block_authorized(addr, id, offset, len, tls, None)
}
pub fn read_block_authorized(
    addr: SocketAddr,
    id: &BlockId,
    offset: u64,
    len: u64,
    tls: Option<&ClientIdentity>,
    token: Option<&hadoop_protocol::TokenProto>,
) -> Result<Vec<u8>> {
    let mut s = connect_transport(addr, tls)?;
    let mut header = header(id);
    header.base_header.token = token.cloned();
    send_op(
        &mut s,
        81,
        &ReadBlock {
            header,
            offset,
            len,
            send_checksums: Some(true),
        },
    )?;
    let r: Response = read_message(&mut s)?;
    if r.status != 0 {
        return Err(invalid(format!("read rejected: {:?}", r.message)));
    }
    let info = r
        .read_checksum
        .ok_or_else(|| invalid("missing checksum info"))?;
    valid_checksum(&info.checksum)?;
    let mut result = Vec::new();
    let mut expected_seq = 0;
    loop {
        let p = Packet::read(&mut s)?;
        if p.h.seqno != expected_seq
            || p.h.offset < 0
            || p.h.offset as u64 != info.chunk_offset + result.len() as u64
        {
            return Err(invalid("read packet sequence or offset mismatch"));
        }
        if result.len().saturating_add(p.data.len()) > 128 * 1024 * 1024
            || (p.h.last && !p.data.is_empty())
        {
            return Err(invalid("invalid read packet size"));
        }
        expected_seq += 1;
        if p.crc != checksums(&p.data, &info.checksum) {
            return Err(DataNodeError::Checksum(
                result.len() / info.checksum.bytes_per_checksum as usize,
            ));
        }
        result.extend_from_slice(&p.data);
        if p.h.last {
            break;
        }
    }
    write_message(&mut s, &ReadStatus { status: 6 })?;
    let skip = offset.saturating_sub(info.chunk_offset) as usize;
    if skip > result.len() {
        return Err(invalid("short read"));
    }
    Ok(result[skip..].iter().take(len as usize).copied().collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn packet_header_matches_hadoop_fixed_wire_fields() {
        let h = PacketHeader {
            offset: 0x0102,
            seqno: 7,
            last: false,
            data_len: 512,
            sync: Some(true),
        };
        assert_eq!(
            h.encode_to_vec(),
            vec![
                9, 2, 1, 0, 0, 0, 0, 0, 0, 17, 7, 0, 0, 0, 0, 0, 0, 0, 24, 0, 37, 0, 2, 0, 0, 40, 1
            ]
        );
    }
    #[test]
    fn corrupt_write_packet_returns_checksum_ack_and_never_finalizes() {
        let root = std::env::temp_dir().join(format!("dn-corrupt-wire-{}", std::process::id()));
        let store = BlockStore::open(&root, 512).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let other = store.clone();
        let h = std::thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            assert!(matches!(
                handle_connection(&other, &mut s),
                Err(DataNodeError::Checksum(0))
            ));
        });
        let id = BlockId::new("BP-wire", 19, 3);
        let mut s = connect(addr).unwrap();
        let req = WriteBlock {
            header: header(&id),
            targets: vec![],
            stage: 6,
            pipeline_size: 1,
            min_bytes_rcvd: 0,
            max_bytes_rcvd: 0,
            latest_generation_stamp: 3,
            requested_checksum: Checksum {
                kind: 2,
                bytes_per_checksum: 512,
            },
        };
        send_op(&mut s, 80, &req).unwrap();
        let r: Response = read_message(&mut s).unwrap();
        assert_eq!(r.status, 0);
        Packet {
            h: PacketHeader {
                offset: 0,
                seqno: 0,
                last: false,
                data_len: 3,
                sync: Some(true),
            },
            crc: vec![0, 0, 0, 0],
            data: b"bad".to_vec(),
        }
        .write(&mut s)
        .unwrap();
        let ack: Ack = read_message(&mut s).unwrap();
        assert_eq!(ack.reply, vec![2]);
        assert_eq!(ack.seqno, 0);
        h.join().unwrap();
        assert!(store.read_block(&id).is_err());
        let _ = std::fs::remove_dir_all(root);
    }
}

#[cfg(test)]
mod resource_tests {
    use super::*;
    #[test]
    fn active_connections_are_bounded_and_released() {
        let active = Arc::new(AtomicUsize::new(0));
        let a = permit(&active, 2).unwrap();
        let b = permit(&active, 2).unwrap();
        assert!(permit(&active, 2).is_none());
        drop(a);
        let c = permit(&active, 2).unwrap();
        drop(b);
        drop(c);
        assert_eq!(active.load(Ordering::Acquire), 0);
    }
}

#[cfg(test)]
mod incremental_wire_tests {
    use super::*;
    #[test]
    fn sixteen_megabyte_write_with_partial_checksum_chunks_across_packets() {
        let root = std::env::temp_dir().join(format!("dn-large-wire-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let store = BlockStore::open(&root, 512).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let worker_store = store.clone();
        let worker = std::thread::spawn(move || {
            for _ in 0..2 {
                let (mut s, _) = listener.accept().unwrap();
                handle_connection(&worker_store, &mut s).unwrap();
            }
        });
        let id = BlockId::new("BP-large-wire", 7, 11);
        let data: Vec<_> = (0..16 * 1024 * 1024 + 137)
            .map(|i| (i % 239) as u8)
            .collect();
        let c = Checksum {
            kind: 2,
            bytes_per_checksum: 512,
        };
        let req = WriteBlock {
            header: header(&id),
            stage: 6,
            pipeline_size: 1,
            requested_checksum: c.clone(),
            latest_generation_stamp: 11,
            ..Default::default()
        };
        let mut socket = connect(addr).unwrap();
        send_op(&mut socket, 80, &req).unwrap();
        assert_eq!(read_message::<Response>(&mut socket).unwrap().status, 0);
        let mut offset = 0;
        let mut seqno = 0;
        for chunk in data.chunks(65_537) {
            Packet {
                h: PacketHeader {
                    offset,
                    seqno,
                    last: false,
                    data_len: chunk.len() as i32,
                    sync: Some(seqno % 61 == 0),
                },
                crc: checksums(chunk, &c),
                data: chunk.to_vec(),
            }
            .write(&mut socket)
            .unwrap();
            verify_ack(&mut socket, seqno, 1).unwrap();
            offset += chunk.len() as i64;
            seqno += 1;
        }
        Packet {
            h: PacketHeader {
                offset,
                seqno,
                last: true,
                data_len: 0,
                sync: Some(true),
            },
            crc: vec![],
            data: vec![],
        }
        .write(&mut socket)
        .unwrap();
        verify_ack(&mut socket, seqno, 1).unwrap();
        drop(socket);
        assert_eq!(read_block(addr, &id, 0, data.len() as u64).unwrap(), data);
        worker.join().unwrap();
        assert_eq!(store.read_block(&id).unwrap(), data);
        let _ = std::fs::remove_dir_all(root);
    }
}

#[cfg(test)]
mod concurrent_block_tests {
    use super::*;
    use std::sync::mpsc;
    fn node(store: BlockStore, connections: usize) -> (SocketAddr, std::thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let thread = std::thread::spawn(move || {
            let mut workers = vec![];
            for _ in 0..connections {
                let (mut socket, _) = listener.accept().unwrap();
                let store = store.clone();
                workers.push(std::thread::spawn(move || {
                    let _ = handle_connection(&store, &mut socket);
                }));
            }
            for worker in workers {
                worker.join().unwrap();
            }
        });
        (addr, thread)
    }
    #[test]
    fn stalled_replication_allows_other_block_pipeline_and_serializes_same_block_delete() {
        let root =
            std::env::temp_dir().join(format!("dn-concurrent-blocks-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let stores: Vec<_> = (0..3)
            .map(|i| BlockStore::open(root.join(i.to_string()), 512).unwrap())
            .collect();
        let (a, h1) = node(stores[0].clone(), 1);
        let (b, h2) = node(stores[1].clone(), 4);
        let (c, h3) = node(stores[2].clone(), 1);
        let held_id = BlockId::new("BP-concurrent", 1, 3);
        let held_data = b"replication held before terminal packet";
        let checksum = Checksum {
            kind: 2,
            bytes_per_checksum: 512,
        };
        let mut held = connect(b).unwrap();
        let req = WriteBlock {
            header: header(&held_id),
            stage: 6,
            pipeline_size: 1,
            latest_generation_stamp: 3,
            requested_checksum: checksum.clone(),
            ..Default::default()
        };
        send_op(&mut held, 80, &req).unwrap();
        assert_eq!(read_message::<Response>(&mut held).unwrap().status, 0);
        Packet {
            h: PacketHeader {
                offset: 0,
                seqno: 0,
                last: false,
                data_len: held_data.len() as i32,
                sync: Some(true),
            },
            crc: checksums(held_data, &checksum),
            data: held_data.to_vec(),
        }
        .write(&mut held)
        .unwrap();
        verify_ack(&mut held, 0, 1).unwrap();

        // Same physical data filename, including another generation, is busy;
        // these requests fail promptly instead of waiting around a pipeline cycle.
        assert!(write_block(&[b], &held_id, held_data).is_err());
        assert!(write_block(&[b], &BlockId::new("BP-concurrent", 1, 5), held_data).is_err());

        // The three-node upload crosses the DN currently receiving replication.
        // Its completion before the held terminal packet proves independent progress.
        let upload_id = BlockId::new("BP-concurrent", 7, 11);
        let upload_data = vec![37; 150_137];
        let (sent, done) = mpsc::channel();
        let upload = upload_id.clone();
        let payload = upload_data.clone();
        let writer = std::thread::spawn(move || {
            sent.send(write_block(&[a, b, c], &upload, &payload))
                .unwrap();
        });
        done.recv_timeout(Duration::from_secs(5))
            .expect("another block stalled behind replication")
            .unwrap();
        writer.join().unwrap();
        for store in &stores {
            assert_eq!(store.read_block(&upload_id).unwrap(), upload_data);
        }
        let unrelated = BlockId::new("BP-concurrent", 13, 17);
        stores[1]
            .write_block(&unrelated, b"independent local write", true)
            .unwrap();
        stores[1].delete_block(&unrelated).unwrap();

        let deleting = stores[1].clone();
        let id = held_id.clone();
        let (started, began) = mpsc::channel();
        let (deleted, deletion) = mpsc::channel();
        let deleter = std::thread::spawn(move || {
            started.send(()).unwrap();
            deleted.send(deleting.delete_block(&id)).unwrap();
        });
        began.recv_timeout(Duration::from_secs(1)).unwrap();
        assert!(matches!(
            deletion.recv_timeout(Duration::from_millis(50)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        Packet {
            h: PacketHeader {
                offset: held_data.len() as i64,
                seqno: 1,
                last: true,
                data_len: 0,
                sync: Some(true),
            },
            crc: vec![],
            data: vec![],
        }
        .write(&mut held)
        .unwrap();
        verify_ack(&mut held, 1, 1).unwrap();
        deletion
            .recv_timeout(Duration::from_secs(5))
            .expect("delete deadlocked with finish")
            .unwrap();
        deleter.join().unwrap();
        assert!(
            stores[1].read_block(&held_id).is_err(),
            "finish resurrected an invalidated block"
        );
        drop(held);
        h1.join().unwrap();
        h2.join().unwrap();
        h3.join().unwrap();
        let _ = std::fs::remove_dir_all(root);
    }
}

#[cfg(test)]
mod datastreamer_sequence_tests {
    use super::*;
    fn data_packet(offset: i64, seqno: i64, data: &[u8], last: bool) -> Packet {
        let c = Checksum {
            kind: 2,
            bytes_per_checksum: 512,
        };
        Packet {
            h: PacketHeader {
                offset,
                seqno,
                last,
                data_len: data.len() as i32,
                sync: Some(true),
            },
            crc: checksums(data, &c),
            data: data.to_vec(),
        }
    }
    fn request(id: &BlockId) -> WriteBlock {
        WriteBlock {
            header: header(id),
            stage: 6,
            pipeline_size: 1,
            latest_generation_stamp: id.generation_stamp,
            requested_checksum: Checksum {
                kind: 2,
                bytes_per_checksum: 512,
            },
            ..Default::default()
        }
    }
    #[test]
    fn real_tcp_three_blocks_keep_global_seq_and_reset_offsets_with_heartbeats() {
        let root = std::env::temp_dir().join(format!("dn-datastreamer-seq-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let store = BlockStore::open(&root, 512).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let receiver = store.clone();
        let worker = std::thread::spawn(move || {
            for _ in 0..3 {
                let (mut s, _) = listener.accept().unwrap();
                handle_connection(&receiver, &mut s).unwrap();
            }
        });
        let all: Vec<_> = (0..12_037).map(|i| (i % 251) as u8).collect();
        let mut seq = 0;
        for (index, data) in all.chunks(4096).enumerate() {
            let id = BlockId::new("BP-global-seq", index as u64 + 1, 17);
            let mut s = connect(addr).unwrap();
            send_op(&mut s, 80, &request(&id)).unwrap();
            assert_eq!(read_message::<Response>(&mut s).unwrap().status, 0);
            // A heartbeat before the first real packet cannot establish/reset its sequence.
            data_packet(0, -1, &[], false).write(&mut s).unwrap();
            verify_ack(&mut s, -1, 1).unwrap();
            data_packet(0, seq, data, false).write(&mut s).unwrap();
            verify_ack(&mut s, seq, 1).unwrap();
            seq += 1;
            data_packet(0, -1, &[], false).write(&mut s).unwrap();
            verify_ack(&mut s, -1, 1).unwrap();
            data_packet(data.len() as i64, seq, &[], true)
                .write(&mut s)
                .unwrap();
            verify_ack(&mut s, seq, 1).unwrap();
            seq += 1;
            assert_eq!(store.read_block(&id).unwrap(), data);
        }
        worker.join().unwrap();
        let _ = std::fs::remove_dir_all(root);
    }
    #[test]
    fn negative_skipped_repeated_wrong_offset_and_overflow_sequences_fail_without_publication() {
        let root = std::env::temp_dir().join(format!("dn-invalid-seq-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let store = BlockStore::open(&root, 512).unwrap();
        for (index, (first, second)) in [
            (None, data_packet(0, -2, b"bad", false)),
            (None, data_packet(0, i64::MAX, b"bad", false)),
            (None, data_packet(0, -1, &[], true)),
            (
                Some(data_packet(0, 9, b"a", false)),
                data_packet(1, 11, b"b", false),
            ),
            (
                Some(data_packet(0, 9, b"a", false)),
                data_packet(1, 9, b"b", false),
            ),
            (
                Some(data_packet(0, 9, b"a", false)),
                data_packet(0, 10, b"b", false),
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let receiver = store.clone();
            let worker = std::thread::spawn(move || {
                let (mut s, _) = listener.accept().unwrap();
                assert!(handle_connection(&receiver, &mut s).is_err());
            });
            let id = BlockId::new("BP-invalid-seq", index as u64, 19);
            let mut s = connect(addr).unwrap();
            send_op(&mut s, 80, &request(&id)).unwrap();
            assert_eq!(read_message::<Response>(&mut s).unwrap().status, 0);
            if let Some(first) = first {
                first.write(&mut s).unwrap();
                verify_ack(&mut s, first.h.seqno, 1).unwrap();
            }
            second.write(&mut s).unwrap();
            assert!(read_message::<Ack>(&mut s).is_err());
            worker.join().unwrap();
            assert!(!store.paths(&id).unwrap().0.exists());
        }
        let _ = std::fs::remove_dir_all(root);
    }
    #[test]
    fn maximum_sequence_is_valid_for_terminal_packet_without_increment() {
        let root = std::env::temp_dir().join(format!("dn-max-terminal-seq-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let store = BlockStore::open(&root, 512).unwrap();
        let receiver = store.clone();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let worker = std::thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            handle_connection(&receiver, &mut s).unwrap();
        });
        let id = BlockId::new("BP-max-seq", 1, 23);
        let mut s = connect(addr).unwrap();
        send_op(&mut s, 80, &request(&id)).unwrap();
        assert_eq!(read_message::<Response>(&mut s).unwrap().status, 0);
        data_packet(0, i64::MAX - 1, b"last byte", false)
            .write(&mut s)
            .unwrap();
        verify_ack(&mut s, i64::MAX - 1, 1).unwrap();
        data_packet(9, i64::MAX, &[], true).write(&mut s).unwrap();
        verify_ack(&mut s, i64::MAX, 1).unwrap();
        worker.join().unwrap();
        assert_eq!(store.read_block(&id).unwrap(), b"last byte");
        let _ = std::fs::remove_dir_all(root);
    }
}
