//! NBD server (fixed newstyle, simple replies).
//! Requests on one connection run concurrently (the kernel client pipelines them); replies go out as
//! they complete. FLUSH returns at once: a WRITE is only acknowledged after its pages are committed,
//! and committed means "in donor memory", which is all this volatile device ever offers.
//! Requests must be whole 4 KiB pages (advertised minimum block size; `nbd-client -b 4096`).

use crate::codec::PAGE;
use crate::store::{EIO, Store};
use anyhow::bail;
use log::{debug, info, warn};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc};

const NBDMAGIC: u64 = 0x4e42_444d_4147_4943;
const IHAVEOPT: u64 = 0x4948_4156_454F_5054;
const OPT_REPLY_MAGIC: u64 = 0x0003_e889_0455_65a9;
const REQUEST_MAGIC: u32 = 0x2560_9513;
const SIMPLE_REPLY_MAGIC: u32 = 0x6744_6698;
const OPT_EXPORT_NAME: u32 = 1;
const OPT_ABORT: u32 = 2;
const OPT_INFO: u32 = 6;
const OPT_GO: u32 = 7;
const REP_ACK: u32 = 1;
const REP_INFO: u32 = 3;
const REP_ERR_UNSUP: u32 = (1 << 31) + 1;
const REP_ERR_INVALID: u32 = (1 << 31) + 3;
const REP_ERR_UNKNOWN: u32 = (1 << 31) + 6;
const CMD_READ: u16 = 0;
const CMD_WRITE: u16 = 1;
const CMD_DISC: u16 = 2;
const CMD_FLUSH: u16 = 3;
const CMD_TRIM: u16 = 4;
const CMD_WRITE_ZEROES: u16 = 6;
const CMD_FLAG_FUA: u16 = 1 << 0;
const CMD_FLAG_NO_HOLE: u16 = 1 << 1;
const EINVAL: u32 = 22;
const ENOSPC: u32 = 28;
/// HAS_FLAGS | SEND_FLUSH | SEND_FUA | SEND_TRIM | SEND_WRITE_ZEROES
const TX_FLAGS: u16 = 1 | (1 << 2) | (1 << 3) | (1 << 5) | (1 << 6);
const MAX_PAYLOAD: u32 = 1 << 20;
const MAX_INFLIGHT: usize = 64;

pub async fn serve(listener: TcpListener, store: Arc<Store>) {
    loop {
        let Ok((sock, peer)) = listener.accept().await else {
            continue;
        };
        let store = store.clone();
        tokio::spawn(async move {
            info!("nbd client {peer} connected");
            match session(sock, store).await {
                Ok(()) => info!("nbd client {peer} done"),
                Err(e) => info!("nbd client {peer} dropped: {e:#}"),
            }
        });
    }
}

async fn opt_reply(s: &mut TcpStream, opt: u32, typ: u32, data: &[u8]) -> std::io::Result<()> {
    let mut b = Vec::with_capacity(20 + data.len());
    b.extend_from_slice(&OPT_REPLY_MAGIC.to_be_bytes());
    b.extend_from_slice(&opt.to_be_bytes());
    b.extend_from_slice(&typ.to_be_bytes());
    b.extend_from_slice(&(data.len() as u32).to_be_bytes());
    b.extend_from_slice(data);
    s.write_all(&b).await
}

async fn session(mut s: TcpStream, store: Arc<Store>) -> anyhow::Result<()> {
    s.set_nodelay(true)?;
    let size = store.cfg.device_size;
    let mut hello = NBDMAGIC.to_be_bytes().to_vec();
    hello.extend_from_slice(&IHAVEOPT.to_be_bytes());
    hello.extend_from_slice(&3u16.to_be_bytes()); // FIXED_NEWSTYLE | NO_ZEROES
    s.write_all(&hello).await?;
    let cflags = s.read_u32().await?;
    loop {
        if s.read_u64().await? != IHAVEOPT {
            bail!("bad option magic");
        }
        let opt = s.read_u32().await?;
        let len = s.read_u32().await?;
        if len > 4096 {
            bail!("option {opt} data too long");
        }
        let mut data = vec![0; len as usize];
        s.read_exact(&mut data).await?;
        match opt {
            OPT_ABORT => {
                let _ = opt_reply(&mut s, opt, REP_ACK, &[]).await;
                return Ok(());
            }
            OPT_EXPORT_NAME => {
                s.write_u64(size).await?;
                s.write_u16(TX_FLAGS).await?;
                if cflags & 2 == 0 {
                    s.write_all(&[0; 124]).await?;
                }
                break;
            }
            OPT_INFO | OPT_GO => {
                let name_ok = data.len() >= 6 && data[..4] == [0, 0, 0, 0];
                if data.len() < 6 {
                    opt_reply(&mut s, opt, REP_ERR_INVALID, b"malformed").await?;
                    continue;
                }
                if !name_ok {
                    opt_reply(
                        &mut s,
                        opt,
                        REP_ERR_UNKNOWN,
                        b"only the default export exists",
                    )
                    .await?;
                    continue;
                }
                let mut info = 0u16.to_be_bytes().to_vec(); // INFO_EXPORT
                info.extend_from_slice(&size.to_be_bytes());
                info.extend_from_slice(&TX_FLAGS.to_be_bytes());
                opt_reply(&mut s, opt, REP_INFO, &info).await?;
                let mut bs = 3u16.to_be_bytes().to_vec(); // INFO_BLOCK_SIZE
                for v in [PAGE as u32, PAGE as u32, MAX_PAYLOAD] {
                    bs.extend_from_slice(&v.to_be_bytes());
                }
                opt_reply(&mut s, opt, REP_INFO, &bs).await?;
                opt_reply(&mut s, opt, REP_ACK, &[]).await?;
                if opt == OPT_GO {
                    break;
                }
            }
            _ => opt_reply(&mut s, opt, REP_ERR_UNSUP, &[]).await?,
        }
    }
    transmission(s, store).await
}

async fn transmission(s: TcpStream, store: Arc<Store>) -> anyhow::Result<()> {
    let size = store.cfg.device_size;
    let (mut rd, mut wr) = s.into_split();
    let (tx, mut rx) = mpsc::channel::<Vec<u8>>(MAX_INFLIGHT);
    let writer = tokio::spawn(async move {
        while let Some(b) = rx.recv().await {
            if wr.write_all(&b).await.is_err() {
                break;
            }
        }
    });
    let slots = Arc::new(Semaphore::new(MAX_INFLIGHT));
    let result = loop {
        let mut h = [0u8; 28];
        if let Err(e) = rd.read_exact(&mut h).await {
            break Err(e.into());
        }
        let magic = u32::from_be_bytes(h[0..4].try_into()?);
        let flags = u16::from_be_bytes(h[4..6].try_into()?);
        let typ = u16::from_be_bytes(h[6..8].try_into()?);
        let cookie: [u8; 8] = h[8..16].try_into()?;
        let off = u64::from_be_bytes(h[16..24].try_into()?);
        let len = u32::from_be_bytes(h[24..28].try_into()?);
        if magic != REQUEST_MAGIC {
            break Err(anyhow::anyhow!("bad request magic"));
        }
        debug!("nbd cmd {typ} flags {flags:#x} off {off} len {len}");
        let mut payload = None;
        if typ == CMD_WRITE {
            if len > MAX_PAYLOAD {
                break Err(anyhow::anyhow!("write payload {len} too large"));
            }
            let mut d = vec![0; len as usize];
            rd.read_exact(&mut d).await?;
            payload = Some(d);
        }
        if typ == CMD_DISC {
            break Ok(());
        }
        let permit = slots.clone().acquire_owned().await?;
        let (store, tx) = (store.clone(), tx.clone());
        tokio::spawn(async move {
            let in_range = off.checked_add(len as u64).is_some_and(|e| e <= size);
            let (first, count) = (off / PAGE as u64, len as u64 / PAGE as u64);
            let r: Result<Vec<u8>, u32> = if flags & !(CMD_FLAG_FUA | CMD_FLAG_NO_HOLE) != 0 {
                Err(EINVAL)
            } else {
                match typ {
                    CMD_FLUSH => Ok(vec![]),
                    _ if !in_range => Err(if typ == CMD_READ { EINVAL } else { ENOSPC }),
                    _ if (off | len as u64) % PAGE as u64 != 0 => Err(EINVAL), // whole pages only (block size 4096)
                    CMD_READ if len > MAX_PAYLOAD => Err(EINVAL),
                    CMD_READ => store.read(first, count).await,
                    CMD_WRITE => store
                        .write(first, count, payload.as_deref())
                        .await
                        .map(|_| vec![]),
                    CMD_TRIM | CMD_WRITE_ZEROES => {
                        store.write(first, count, None).await.map(|_| vec![])
                    }
                    _ => Err(EINVAL),
                }
            };
            if let Err(e) = r {
                if e == EIO || e == ENOSPC {
                    warn!("nbd cmd {typ} off {off} len {len} -> errno {e}");
                }
            }
            let mut reply = SIMPLE_REPLY_MAGIC.to_be_bytes().to_vec();
            reply.extend_from_slice(&r.as_ref().err().copied().unwrap_or(0).to_be_bytes());
            reply.extend_from_slice(&cookie);
            if let Ok(d) = r {
                reply.extend_from_slice(&d);
            }
            let _ = tx.send(reply).await;
            drop(permit);
        });
    };
    // let in-flight replies drain before closing
    let _ = slots.acquire_many(MAX_INFLIGHT as u32).await;
    drop(tx);
    let _ = writer.await;
    result
}
