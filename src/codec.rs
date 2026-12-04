//! Page codec: same-filled detection, LZ4 with raw fallback, Reed-Solomon split/join.
//! No checksums: a donor returning wrong bytes is not detected (demo, no sensitive data).

use reed_solomon_erasure::galois_8::ReedSolomon;

pub const PAGE: usize = 4096;

/// Some(b) when every byte of the page is b (stored as metadata only, no donor traffic).
pub fn same_filled(p: &[u8]) -> Option<u8> {
    let b = p[0];
    p.iter().all(|&x| x == b).then_some(b)
}

/// (compressed?, bytes). Falls back to raw when LZ4 saves less than 1/16 of the page.
pub fn compress(p: &[u8]) -> (bool, Vec<u8>) {
    let c = lz4_flex::block::compress(p);
    if c.len() < PAGE - PAGE / 16 { (true, c) } else { (false, p.to_vec()) }
}

pub fn decompress(comp: bool, b: &[u8]) -> Option<Vec<u8>> {
    if !comp {
        return (b.len() == PAGE).then(|| b.to_vec());
    }
    let p = lz4_flex::block::decompress(b, PAGE).ok()?;
    (p.len() == PAGE).then_some(p)
}

pub fn shard_len(clen: usize, k: usize) -> usize {
    clen.div_ceil(k)
}

/// Splits `data` into k data shards (zero padded) and m parity shards.
pub fn split(data: &[u8], k: usize, m: usize) -> Vec<Vec<u8>> {
    let sl = shard_len(data.len(), k);
    let mut shards: Vec<Vec<u8>> = (0..k + m)
        .map(|i| {
            let mut s = vec![0u8; sl];
            if i < k {
                let a = (i * sl).min(data.len());
                let b = ((i + 1) * sl).min(data.len());
                s[..b - a].copy_from_slice(&data[a..b]);
            }
            s
        })
        .collect();
    if m > 0 {
        ReedSolomon::new(k, m).expect("rs params").encode(&mut shards).expect("rs encode");
    }
    shards
}

/// Rebuilds the first `clen` bytes from any k of the k+m shards.
pub fn join(mut shards: Vec<Option<Vec<u8>>>, k: usize, m: usize, clen: usize) -> Option<Vec<u8>> {
    if shards[..k].iter().any(|s| s.is_none()) {
        if m == 0 {
            return None;
        }
        ReedSolomon::new(k, m).ok()?.reconstruct_data(&mut shards).ok()?;
    }
    let mut out: Vec<u8> = shards.into_iter().take(k).flat_map(|s| s.unwrap()).collect();
    out.truncate(clen);
    (out.len() == clen).then_some(out)
}

/// Erasure shape for n usable donors: k = n/2 (1..=4), m = n-k (<= 4). Availability first: m >= k.
/// 1 → 1+0, 2 → 1+1, 3 → 1+2, 4 → 2+2, 5 → 2+3, 6 → 3+3, 7 → 3+4, 8+ → 4+4.
pub fn shape(n: usize) -> (usize, usize) {
    if n == 0 {
        return (0, 0);
    }
    let k = (n / 2).clamp(1, 4);
    (k, (n - k).min(4))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_all_shapes_and_losses() {
        let mut page = vec![0u8; PAGE];
        let mut x = 1u64;
        for (i, b) in page.iter_mut().enumerate() {
            x ^= x << 13; x ^= x >> 7; x ^= x << 17;
            *b = if i < 1000 { x as u8 } else { (i / 64) as u8 };
        }
        for n in 1..=9 {
            let (k, m) = shape(n);
            let (comp, c) = compress(&page);
            let shards = split(&c, k, m);
            // drop the first m shards (worst case: data shards lost)
            let got: Vec<_> = shards.iter().enumerate().map(|(i, s)| (i >= m).then(|| s.clone())).collect();
            let back = join(got, k, m, c.len()).unwrap();
            assert_eq!(decompress(comp, &back).unwrap(), page, "n={n}");
        }
        assert_eq!(same_filled(&[7; PAGE]), Some(7));
        assert_eq!(same_filled(&page), None);
    }

    #[test]
    fn random_page_is_raw() {
        let mut x = 99u64;
        let page: Vec<u8> = (0..PAGE).map(|_| { x = x.wrapping_mul(6364136223846793005).wrapping_add(1); (x >> 33) as u8 }).collect();
        let (comp, c) = compress(&page);
        assert!(!comp && c.len() == PAGE);
        assert_eq!(decompress(comp, &c).unwrap(), page);
    }
}
