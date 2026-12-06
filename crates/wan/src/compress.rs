//! Pure-Rust from-scratch LZ77 + RLE block compression codec.
//!
//! Token format:
//! - `0x00..=0x7F`: Literal run of `(tag & 0x7F) + 1` bytes (`1..=128`), followed
//!   by that many raw bytes.
//! - `0x80..=0xBF`: RLE run of `(tag & 0x3F) + 3` copies (`3..=66`) of the next
//!   single byte.
//! - `0xC0..=0xFF`: LZ77 match of `(tag & 0x3F) + 3` bytes (`3..=66`), followed
//!   by a little-endian `u16` backreference distance (`1..=65535`).

const HASH_BITS: usize = 13;
const HASH_SIZE: usize = 1 << HASH_BITS;
const MAX_WINDOW: usize = 65_535;
const MAX_LIT: usize = 128;
const MAX_MATCH: usize = 66;
const MIN_RLE: usize = 3;
const MIN_MATCH: usize = 4;

#[inline]
fn hash3(src: &[u8], pos: usize) -> usize {
    let v = (src[pos] as u32) | ((src[pos + 1] as u32) << 8) | ((src[pos + 2] as u32) << 16);
    (v.wrapping_mul(0x1E35_A7BD) >> (32 - HASH_BITS)) as usize
}

fn flush_literals(out: &mut Vec<u8>, lits: &mut Vec<u8>) {
    let mut off = 0;
    while off < lits.len() {
        let chunk = (lits.len() - off).min(MAX_LIT);
        out.push((chunk - 1) as u8);
        out.extend_from_slice(&lits[off..off + chunk]);
        off += chunk;
    }
    lits.clear();
}

/// Compress `src` using an LZ77 + RLE token stream.
pub fn compress(src: &[u8]) -> Vec<u8> {
    if src.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::with_capacity(src.len() / 2 + 16);
    let mut table = vec![u32::MAX; HASH_SIZE];
    let mut lits = Vec::with_capacity(MAX_LIT);
    let mut pos = 0usize;

    while pos < src.len() {
        // 1) Measure RLE run starting at `pos`.
        let b0 = src[pos];
        let mut rle_len = 1usize;
        let max_rle = (src.len() - pos).min(MAX_MATCH);
        while rle_len < max_rle && src[pos + rle_len] == b0 {
            rle_len += 1;
        }

        // 2) Probe hash table for LZ77 match.
        let mut match_len = 0usize;
        let mut match_off = 0usize;
        if pos + 3 <= src.len() {
            let h = hash3(src, pos);
            let cand = table[h];
            table[h] = pos as u32;
            if cand != u32::MAX {
                let cpos = cand as usize;
                let off = pos - cpos;
                if (1..=MAX_WINDOW).contains(&off) {
                    let max_m = (src.len() - pos).min(MAX_MATCH);
                    let mut m = 0usize;
                    while m < max_m && src[cpos + m] == src[pos + m] {
                        m += 1;
                    }
                    if m >= MIN_MATCH {
                        match_len = m;
                        match_off = off;
                    }
                }
            }
        }

        let rle_gain = if rle_len >= MIN_RLE {
            rle_len as isize - 2
        } else {
            -1
        };
        let match_gain = if match_len >= MIN_MATCH {
            match_len as isize - 3
        } else {
            -1
        };

        if rle_gain >= 1 && rle_gain >= match_gain {
            flush_literals(&mut out, &mut lits);
            out.push(0x80 | ((rle_len - 3) as u8));
            out.push(b0);
            let end = pos + rle_len;
            for p in (pos + 1)..end {
                if p + 3 <= src.len() {
                    let h = hash3(src, p);
                    table[h] = p as u32;
                }
            }
            pos = end;
        } else if match_gain >= 1 {
            flush_literals(&mut out, &mut lits);
            out.push(0xC0 | ((match_len - 3) as u8));
            out.extend_from_slice(&(match_off as u16).to_le_bytes());
            let end = pos + match_len;
            for p in (pos + 1)..end {
                if p + 3 <= src.len() {
                    let h = hash3(src, p);
                    table[h] = p as u32;
                }
            }
            pos = end;
        } else {
            lits.push(b0);
            if lits.len() == MAX_LIT {
                flush_literals(&mut out, &mut lits);
            }
            pos += 1;
        }
    }

    flush_literals(&mut out, &mut lits);
    out
}

/// Decompress `src` into an output buffer of exact length `expected_len`,
/// rejecting any frame whose `expected_len` exceeds `max_len` **before**
/// allocating (zip-bomb defense).
pub fn decompress_bounded(src: &[u8], expected_len: usize, max_len: usize) -> Option<Vec<u8>> {
    if expected_len > max_len {
        return None;
    }
    let mut out = Vec::with_capacity(expected_len);
    let mut p = 0usize;
    while p < src.len() {
        let tag = src[p];
        p += 1;
        if tag < 0x80 {
            let len = (tag as usize) + 1;
            let end = p.checked_add(len)?;
            let lit = src.get(p..end)?;
            if out.len().checked_add(len)? > expected_len {
                return None;
            }
            out.extend_from_slice(lit);
            p = end;
        } else if tag < 0xC0 {
            let len = ((tag & 0x3F) as usize) + 3;
            let val = *src.get(p)?;
            p += 1;
            if out.len().checked_add(len)? > expected_len {
                return None;
            }
            out.resize(out.len() + len, val);
        } else {
            let len = ((tag & 0x3F) as usize) + 3;
            let off_bytes = src.get(p..p.checked_add(2)?)?;
            p += 2;
            let off = u16::from_le_bytes([off_bytes[0], off_bytes[1]]) as usize;
            if off == 0 || off > out.len() || out.len().checked_add(len)? > expected_len {
                return None;
            }
            for _ in 0..len {
                let b = out[out.len() - off];
                out.push(b);
            }
        }
    }
    if out.len() != expected_len {
        return None;
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrips_empty_rle_lz77_and_binary() {
        let empty: &[u8] = &[];
        let c_empty = compress(empty);
        assert_eq!(decompress_bounded(&c_empty, 0, 1024), Some(Vec::new()));

        let rle = vec![0xAAu8; 4096];
        let c_rle = compress(&rle);
        assert!(
            c_rle.len() < 200,
            "RLE should shrink 4KiB to <200B, got {}",
            c_rle.len()
        );
        assert_eq!(decompress_bounded(&c_rle, rle.len(), 1 << 20), Some(rle));

        let mut lz = Vec::new();
        for i in 0..200u32 {
            lz.extend_from_slice(b"{\"map\":\"orders\",\"key\":\"order-");
            lz.extend_from_slice(i.to_string().as_bytes());
            lz.extend_from_slice(b"\",\"payload\":\"shared-prefix-value\"}");
        }
        let c_lz = compress(&lz);
        assert!(c_lz.len() < lz.len() / 2);
        assert_eq!(decompress_bounded(&c_lz, lz.len(), 1 << 20), Some(lz));

        // Pseudo-random incompressible bytes roundtrip losslessly
        let mut x = 0x9E37_79B9_7F4A_7C15u64;
        let mut rand_bytes = Vec::with_capacity(512);
        for _ in 0..512 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            rand_bytes.push(x as u8);
        }
        let c_rand = compress(&rand_bytes);
        assert_eq!(
            decompress_bounded(&c_rand, rand_bytes.len(), 1 << 20),
            Some(rand_bytes)
        );
    }

    #[test]
    fn rejects_zip_bomb_and_corrupt_streams() {
        let data = vec![b'Z'; 100];
        let c = compress(&data);
        // Expected len exceeds max_len -> rejected before alloc
        assert_eq!(decompress_bounded(&c, 100, 64), None);
        // Mismatched expected_len
        assert_eq!(decompress_bounded(&c, 101, 1024), None);
        assert_eq!(decompress_bounded(&c, 99, 1024), None);
        // Invalid zero offset match
        assert_eq!(decompress_bounded(&[0xC0, 0x00, 0x00], 3, 1024), None);
        // Out-of-bounds offset
        assert_eq!(
            decompress_bounded(&[0x00, b'A', 0xC0, 0x05, 0x00], 4, 1024),
            None
        );
        // Truncated literal
        assert_eq!(decompress_bounded(&[0x05, b'A', b'B'], 6, 1024), None);
    }
}
