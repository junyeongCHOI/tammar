use super::*;
use zstd::{
    bulk::{Compressor, Decompressor},
    zstd_safe::{self, CParameter, DParameter},
};

const MAGIC: &[u8] = b"\x89PGQ\r\n\x1a\n\x01";
pub(super) struct Codec {
    enc: Compressor<'static>,
    dec: Decompressor<'static>,
    scratch: Vec<u8>,
    frame: Vec<u8>,
    threshold: usize,
    savings: usize,
    pub(super) max: usize,
}
impl Codec {
    pub(super) fn new() -> Result<Self> {
        let mut enc = Compressor::new(1)?;
        enc.set_parameter(CParameter::ChecksumFlag(true))?;
        let mut dec = Decompressor::new()?;
        dec.set_parameter(DParameter::WindowLogMax(24))?;
        Ok(Self {
            enc,
            dec,
            scratch: Vec::new(),
            frame: Vec::new(),
            threshold: 512,
            savings: 32,
            max: MAX_FRAME,
        })
    }
    pub(super) fn configure(&mut self, opts: &Value) -> Result<()> {
        let limit = |key: &str, d: usize, m: usize, max: usize| -> Result<usize> {
            let n = opts
                .get(key)
                .map(|v| v.as_u64().ok_or("Invalid compression option"))
                .transpose()?
                .unwrap_or(d as u64) as usize;
            if !(m..=max).contains(&n) {
                return Err("Invalid compression option".into());
            }
            Ok(n)
        };
        self.max = limit("maxBytes", MAX_FRAME, 1, MAX_FRAME)?;
        self.threshold = limit("thresholdBytes", 512, 0, MAX_FRAME)?;
        self.savings = limit("minSavingsBytes", 32, 0, MAX_FRAME)?;
        let level = limit("level", 1, 1, 9)?;
        let speed = opts["favorSpeed"] == true;
        if speed && level != 1 {
            return Err("favorSpeed requires level one".into());
        }
        if level != 1 || speed {
            self.enc
                .set_compression_level(if speed { -1 } else { level as i32 })?;
            self.enc.set_parameter(CParameter::ChecksumFlag(true))?;
        }
        Ok(())
    }
    pub(super) fn pack(&mut self, events: &[Event], compress: bool) -> Result<Vec<u8>> {
        let n = 20 + events.iter().map(|e| 4 + e.payload.len()).sum::<usize>();
        let mut raw = std::mem::take(&mut self.frame);
        raw.reserve(n + 18);
        raw.extend_from_slice(MAGIC);
        raw.push(2);
        raw.extend_from_slice(&(n as u32).to_be_bytes());
        for word in [1, 0, 17, events.len() as u32, 1] {
            raw.extend_from_slice(&word.to_be_bytes());
        }
        for e in events {
            raw.extend_from_slice(&(e.payload.len() as u32).to_be_bytes());
            raw.extend_from_slice(e.payload);
        }
        if compress {
            if let Some(wire) = self.compress(&raw[14..])? {
                // Compressed packets own their output. Reuse only small input
                // buffers so one large batch cannot pin memory on every shard.
                if raw.capacity() <= 64 << 10 {
                    raw.clear();
                    self.frame = raw;
                }
                return Ok(wire);
            }
        }
        Ok(seal(raw))
    }
    pub(super) fn compress(&mut self, plain: &[u8]) -> Result<Option<Vec<u8>>> {
        if plain.len() < self.threshold || plain.len() < 32 + self.savings {
            return Ok(None);
        }
        let dst = &mut self.scratch;
        dst.clear();
        dst.reserve(zstd_safe::compress_bound(plain.len()));
        self.enc.compress_to_buffer(plain, dst)?;
        let wire = if dst.len() + 18 + self.savings <= plain.len() {
            let mut wire = Vec::with_capacity(dst.len() + 18);
            wire.extend_from_slice(MAGIC);
            wire.push(1);
            wire.extend_from_slice(&(plain.len() as u32).to_be_bytes());
            wire.extend_from_slice(dst);
            Some(seal(wire))
        } else {
            None
        };
        if dst.capacity() > 1 << 20 {
            *dst = Vec::new();
        }
        Ok(wire)
    }
    pub(super) fn decode(&mut self, wire: Vec<u8>, encoded: bool, frame: bool) -> Result<Bytes> {
        if !encoded {
            if wire.len() > self.max {
                return Err(INVALID.into());
            }
            return Ok(wire.into());
        }
        if !(18..=MAX_FRAME + 18).contains(&wire.len()) || !wire.starts_with(MAGIC) {
            return Err(INVALID.into());
        }
        let n = word(&wire, 10)?;
        let end = wire.len() - 4;
        if n > MAX_FRAME
            || (!frame && n > self.max)
            || crc32fast::hash(&wire[..end]) as usize != word(&wire, end)?
        {
            return Err("Invalid frame checksum or length".into());
        }
        let payload = &wire[14..end];
        if wire[9] == if frame { 2 } else { 0 } && payload.len() == n {
            return Ok(Bytes::from(wire).slice(14..end));
        }
        if wire[9] != 1
            || payload.len() < 13
            || payload[4] & 31 != 4
            || zstd_safe::get_frame_content_size(payload).ok() != Some(Some(n as u64))
            || zstd_safe::find_frame_compressed_size(payload) != Ok(payload.len())
        {
            return Err("Invalid Zstandard frame".into());
        }
        let plain = self.dec.decompress(payload, n)?;
        if plain.len() != n {
            return Err(INVALID.into());
        }
        Ok(plain.into())
    }
    pub(super) fn unpack(&mut self, wire: Vec<u8>) -> Result<Vec<Bytes>> {
        let plain = self.decode(wire, true, true)?;
        let n = word(&plain, 12)?;
        if !(1..=64).contains(&n)
            || word(&plain, 0)? != 1
            || word(&plain, 4)? != 0
            || word(&plain, 8)? != 17
            || word(&plain, 16)? != 1
        {
            return Err(INVALID.into());
        }
        let mut bodies = Vec::with_capacity(n);
        let mut pos = 20;
        for _ in 0..n {
            let len = word(&plain, pos)?;
            pos += 4;
            if len > self.max || len > plain.len() - pos {
                return Err(INVALID.into());
            }
            bodies.push(plain.slice(pos..pos + len));
            pos += len;
        }
        if pos != plain.len() {
            return Err(INVALID.into());
        }
        Ok(bodies)
    }
}
fn seal(mut wire: Vec<u8>) -> Vec<u8> {
    wire.extend_from_slice(&crc32fast::hash(&wire).to_be_bytes());
    wire
}
fn word(data: &[u8], at: usize) -> Result<usize> {
    Ok(u32::from_be_bytes(data.get(at..at + 4).ok_or(INVALID)?.try_into()?) as usize)
}

#[test]
fn packed_frames_reuse_bounded_storage_without_aliasing() -> Result<()> {
    let mut codec = Codec::new()?;
    let payload = vec![42; 4096];
    let e = Event::new(Uuid::new_v4(), "job", &payload);
    let first = codec.pack(&[e; 8], true)?;
    let allocation = codec.frame.as_ptr();
    assert!((32768..=65536).contains(&codec.frame.capacity()));
    let second = codec.pack(&[e; 2], true)?;
    assert_eq!(allocation, codec.frame.as_ptr());
    let large = codec.pack(&[e; 32], true)?;
    assert!(codec.frame.capacity() <= 65536);
    let raw = codec.pack(&[e], false)?;
    for (wire, count) in [(first, 8), (second, 2), (large, 32), (raw, 1)] {
        let rows = codec.unpack(wire)?;
        assert_eq!(rows.len(), count);
        assert!(rows.iter().all(|row| row.as_ref() == payload));
    }
    Ok(())
}
