//! The pairing QR code as a PNG, for the `pair` tool to hand to the client as
//! an image. 1-bit grayscale and an uncompressed deflate stream: about 20 KB
//! for a pairing code, with no image or zlib crate to pull in.

use anyhow::{Context, Result};
use qrcode::{Color, QrCode};

/// Pixels per QR module and white modules around it (the spec asks for 4).
const SCALE: usize = 6;
const QUIET: usize = 4;

pub fn png(data: &str) -> Result<Vec<u8>> {
    let qr = QrCode::new(data.as_bytes()).context("encode the QR code")?;
    let modules = qr.width();
    let colors = qr.to_colors();
    let side = (modules + 2 * QUIET) * SCALE;
    let row_bytes = side.div_ceil(8);
    // Each scanline: filter byte 0, then 1 bit per pixel, 1 = white.
    let mut raw = Vec::with_capacity(side * (row_bytes + 1));
    for y in 0..side {
        raw.push(0);
        let my = (y / SCALE).checked_sub(QUIET).filter(|&m| m < modules);
        let mut row = vec![0xffu8; row_bytes];
        for x in 0..side {
            let mx = (x / SCALE).checked_sub(QUIET).filter(|&m| m < modules);
            if let (Some(mx), Some(my)) = (mx, my)
                && colors[my * modules + mx] == Color::Dark
            {
                row[x / 8] &= !(0x80 >> (x % 8));
            }
        }
        raw.extend_from_slice(&row);
    }
    let side = u32::try_from(side).context("QR code too large")?;
    let mut ihdr = Vec::with_capacity(13);
    ihdr.extend_from_slice(&side.to_be_bytes());
    ihdr.extend_from_slice(&side.to_be_bytes());
    ihdr.extend_from_slice(&[1, 0, 0, 0, 0]); // bit depth 1, grayscale, deflate, filter 0, no interlace
    let mut out = b"\x89PNG\r\n\x1a\n".to_vec();
    chunk(&mut out, b"IHDR", &ihdr);
    chunk(&mut out, b"IDAT", &zlib_stored(&raw));
    chunk(&mut out, b"IEND", &[]);
    Ok(out)
}

fn chunk(out: &mut Vec<u8>, kind: &[u8; 4], data: &[u8]) {
    out.extend_from_slice(&(data.len() as u32).to_be_bytes());
    let start = out.len();
    out.extend_from_slice(kind);
    out.extend_from_slice(data);
    let crc = crc32(&out[start..]);
    out.extend_from_slice(&crc.to_be_bytes());
}

/// A zlib stream of stored (uncompressed) deflate blocks.
fn zlib_stored(data: &[u8]) -> Vec<u8> {
    let mut out = vec![0x78, 0x01];
    let mut blocks = data.chunks(u16::MAX as usize).peekable();
    if blocks.peek().is_none() {
        out.extend_from_slice(&[1, 0, 0, 0xff, 0xff]);
    }
    while let Some(block) = blocks.next() {
        out.push(u8::from(blocks.peek().is_none())); // BFINAL on the last, BTYPE 00
        let len = block.len() as u16;
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&(!len).to_le_bytes());
        out.extend_from_slice(block);
    }
    out.extend_from_slice(&adler32(data).to_be_bytes());
    out
}

fn crc32(data: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &b in data {
        crc ^= u32::from(b);
        for _ in 0..8 {
            crc = if crc & 1 == 1 { (crc >> 1) ^ 0xedb8_8320 } else { crc >> 1 };
        }
    }
    !crc
}

fn adler32(data: &[u8]) -> u32 {
    let (mut a, mut b) = (1u32, 0u32);
    for &x in data {
        a = (a + u32::from(x)) % 65521;
        b = (b + a) % 65521;
    }
    (b << 16) | a
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Inflates the stored blocks back and checks the zlib framing on the way.
    fn inflate_stored(z: &[u8]) -> Vec<u8> {
        assert_eq!(&z[..2], &[0x78, 0x01]);
        let mut out = Vec::new();
        let mut i = 2;
        loop {
            let last = z[i] & 1 == 1;
            assert_eq!(z[i] >> 1, 0, "stored block");
            let len = u16::from_le_bytes([z[i + 1], z[i + 2]]) as usize;
            assert_eq!(u16::from_le_bytes([z[i + 3], z[i + 4]]), !(len as u16));
            out.extend_from_slice(&z[i + 5..i + 5 + len]);
            i += 5 + len;
            if last {
                break;
            }
        }
        assert_eq!(u32::from_be_bytes(z[i..i + 4].try_into().unwrap()), adler32(&out));
        assert_eq!(i + 4, z.len());
        out
    }

    #[test]
    fn known_checksums() {
        assert_eq!(crc32(b"123456789"), 0xcbf4_3926);
        assert_eq!(adler32(b"Wikipedia"), 0x11e6_0398);
    }

    #[test]
    fn png_is_well_formed_and_draws_the_finder_pattern() {
        // As long as a real pairing payload.
        let code = format!("2@{},{},{},{},9", "A".repeat(80), "B".repeat(44), "C".repeat(44), "D".repeat(44));
        let png = png(&code).unwrap();
        assert_eq!(&png[..8], b"\x89PNG\r\n\x1a\n");
        // Walk the chunks, checking each CRC.
        let (mut i, mut chunks) = (8, Vec::new());
        while i < png.len() {
            let len = u32::from_be_bytes(png[i..i + 4].try_into().unwrap()) as usize;
            let body = &png[i + 4..i + 8 + len];
            assert_eq!(u32::from_be_bytes(png[i + 8 + len..i + 12 + len].try_into().unwrap()), crc32(body));
            chunks.push((body[..4].to_vec(), body[4..].to_vec()));
            i += 12 + len;
        }
        let kinds: Vec<_> = chunks.iter().map(|(k, _)| k.as_slice()).collect();
        assert_eq!(kinds, [b"IHDR".as_slice(), b"IDAT", b"IEND"]);
        let side = u32::from_be_bytes(chunks[0].1[..4].try_into().unwrap()) as usize;
        let modules = QrCode::new(code.as_bytes()).unwrap().width();
        assert_eq!(side, (modules + 2 * QUIET) * SCALE);
        let raw = inflate_stored(&chunks[1].1);
        let row_bytes = side.div_ceil(8);
        assert_eq!(raw.len(), side * (row_bytes + 1));
        let dark = |x: usize, y: usize| raw[y * (row_bytes + 1) + 1 + x / 8] & (0x80 >> (x % 8)) == 0;
        // Quiet zone white, the finder pattern's outer corner dark, its white ring white.
        assert!(!dark(0, 0));
        let edge = QUIET * SCALE;
        assert!(dark(edge, edge));
        assert!(!dark(edge + SCALE, edge + SCALE));
        assert!(dark(edge + 2 * SCALE, edge + 2 * SCALE));
        assert!(png.len() < 40_000, "{} bytes", png.len());
    }
}
