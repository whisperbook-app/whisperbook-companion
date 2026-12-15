//! Self-contained pure-Rust QR Code encoder (ISO/IEC 18004, Byte mode, ECC Level L,
//! Versions 1..=12) with UTF-8 half-block terminal rendering for `companion invite --qr`.

const ALIGNMENT_POSITIONS: [&[usize]; 12] = [
    &[],
    &[6, 18],
    &[6, 22],
    &[6, 26],
    &[6, 30],
    &[6, 34],
    &[6, 22, 38],
    &[6, 24, 42],
    &[6, 26, 46],
    &[6, 28, 50],
    &[6, 30, 54],
    &[6, 32, 58],
];

// (total_data_codewords, ec_codewords_per_block, g1_blocks, g1_data, g2_blocks, g2_data) for ECC-L
const VERSION_L_SPECS: [(usize, usize, usize, usize, usize, usize); 12] = [
    (19, 7, 1, 19, 0, 0),    // V1 (21x21)
    (34, 10, 1, 34, 0, 0),   // V2 (25x25)
    (55, 15, 1, 55, 0, 0),   // V3 (29x29)
    (80, 20, 1, 80, 0, 0),   // V4 (33x33)
    (108, 26, 1, 108, 0, 0), // V5 (37x37)
    (136, 18, 2, 68, 0, 0),  // V6 (41x41)
    (156, 20, 2, 78, 0, 0),  // V7 (45x45)
    (194, 24, 2, 97, 0, 0),  // V8 (49x49)
    (232, 30, 2, 116, 0, 0), // V9 (53x53)
    (274, 18, 2, 68, 2, 69), // V10 (57x57)
    (324, 20, 4, 81, 0, 0),  // V11 (61x61)
    (370, 24, 2, 92, 2, 93), // V12 (65x65)
];

// Precomputed 15-bit format strings for ECC-L (01) and masks 0..=7 (BCH(15,5) XOR 0x5412).
const FORMAT_BITS_L: [u16; 8] = [
    0x77C4, 0x72F3, 0x7DAA, 0x789D, 0x662F, 0x6318, 0x6C41, 0x6976,
];

// Precomputed 18-bit version info for versions 7..=12.
const VERSION_BITS: [u32; 6] = [0x07C94, 0x085BC, 0x09A99, 0x0A4D3, 0x0BBF6, 0x0C762];

pub struct QrMatrix {
    pub size: usize,
    pub modules: Vec<bool>,
}

impl QrMatrix {
    pub fn encode(data: &[u8]) -> Result<Self, String> {
        let (version, spec) = select_version(data.len())
            .ok_or_else(|| format!("QR payload too large ({} bytes, max 367)", data.len()))?;
        let codewords = encode_codewords(data, version, spec);
        let size = 17 + 4 * version;

        let mut is_func = vec![false; size * size];
        let mut grid = vec![false; size * size];

        draw_finder(&mut grid, &mut is_func, size, 0, 0);
        draw_finder(&mut grid, &mut is_func, size, size - 7, 0);
        draw_finder(&mut grid, &mut is_func, size, 0, size - 7);

        // Timing patterns
        for i in 8..size - 8 {
            let dark = i % 2 == 0;
            set_func(&mut grid, &mut is_func, size, i, 6, dark);
            set_func(&mut grid, &mut is_func, size, 6, i, dark);
        }

        // Alignment patterns
        let pos = ALIGNMENT_POSITIONS[version - 1];
        for &r in pos {
            for &c in pos {
                if (r == 6 && c == 6) || (r == 6 && c == size - 7) || (r == size - 7 && c == 6) {
                    continue;
                }
                for dr in -2isize..=2 {
                    for dc in -2isize..=2 {
                        let dark = dr.abs().max(dc.abs()) != 1;
                        set_func(
                            &mut grid,
                            &mut is_func,
                            size,
                            (c as isize + dc) as usize,
                            (r as isize + dr) as usize,
                            dark,
                        );
                    }
                }
            }
        }

        // Reserve format info + dark module
        for i in 0..9 {
            if i != 6 {
                reserve(&mut is_func, size, 8, i);
                reserve(&mut is_func, size, i, 8);
            }
        }
        for i in 0..8 {
            reserve(&mut is_func, size, size - 1 - i, 8);
            reserve(&mut is_func, size, 8, size - 1 - i);
        }
        set_func(&mut grid, &mut is_func, size, 8, size - 8, true);

        // Version info (versions >= 7)
        if version >= 7 {
            let vbits = VERSION_BITS[version - 7];
            for i in 0..18 {
                let dark = ((vbits >> i) & 1) != 0;
                let a = size - 11 + (i % 3);
                let b = i / 3;
                set_func(&mut grid, &mut is_func, size, a, b, dark);
                set_func(&mut grid, &mut is_func, size, b, a, dark);
            }
        }

        // Place data bits in zigzag columns
        let mut bit_idx = 0usize;
        let total_bits = codewords.len() * 8;
        let mut right = size as isize - 1;
        while right >= 1 {
            if right == 6 {
                right -= 1;
            }
            for vert in 0..size {
                let upward = ((right + 1) & 2) == 0;
                let y = if upward { size - 1 - vert } else { vert };
                for dx in 0..2 {
                    let x = (right - dx) as usize;
                    if !is_func[y * size + x] {
                        let dark = if bit_idx < total_bits {
                            ((codewords[bit_idx / 8] >> (7 - (bit_idx % 8))) & 1) != 0
                        } else {
                            false
                        };
                        grid[y * size + x] = dark;
                        bit_idx += 1;
                    }
                }
            }
            right -= 2;
        }

        // Evaluate masks 0..=7 and pick lowest penalty
        let mut best_mask = 0usize;
        let mut best_penalty = usize::MAX;
        let mut best_grid = grid.clone();
        for (mask, &fmt_bits) in FORMAT_BITS_L.iter().enumerate() {
            let mut candidate = grid.clone();
            apply_mask(&mut candidate, &is_func, size, mask);
            draw_format(&mut candidate, size, fmt_bits);
            let p = penalty(&candidate, size);
            if p < best_penalty {
                best_penalty = p;
                best_mask = mask;
                best_grid = candidate;
            }
        }
        let _ = best_mask;
        Ok(Self {
            size,
            modules: best_grid,
        })
    }

    pub fn get(&self, x: usize, y: usize) -> bool {
        self.modules[y * self.size + x]
    }

    /// Render using compact UTF-8 half-block characters (`▀`, `▄`, `█`, ` `) with a 2-module quiet zone.
    pub fn to_utf8_blocks(&self) -> String {
        let q = 2usize;
        let full = self.size + 2 * q;
        let at = |x: usize, y: usize| -> bool {
            if x < q || y < q || x >= q + self.size || y >= q + self.size {
                false
            } else {
                self.get(x - q, y - q)
            }
        };
        let mut out = String::new();
        let mut y = 0;
        while y < full {
            for x in 0..full {
                let top = at(x, y);
                let bot = if y + 1 < full { at(x, y + 1) } else { false };
                // Invert for dark terminal (dark module = dark background, quiet zone = light)
                let ch = match (top, bot) {
                    (false, false) => '█',
                    (false, true) => '▀',
                    (true, false) => '▄',
                    (true, true) => ' ',
                };
                out.push(ch);
            }
            out.push('\n');
            y += 2;
        }
        out
    }
}

type VersionSpec = (usize, usize, usize, usize, usize, usize);

fn select_version(byte_len: usize) -> Option<(usize, VersionSpec)> {
    for (idx, &spec) in VERSION_L_SPECS.iter().enumerate() {
        let version = idx + 1;
        let count_bits = if version <= 9 { 8 } else { 16 };
        let needed_bits = 4 + count_bits + byte_len * 8;
        if needed_bits <= spec.0 * 8 {
            return Some((version, spec));
        }
    }
    None
}

fn encode_codewords(data: &[u8], version: usize, spec: VersionSpec) -> Vec<u8> {
    let (data_cap, ec_len, g1_blocks, g1_data, g2_blocks, g2_data) = spec;
    let mut bits: Vec<bool> = Vec::with_capacity(data_cap * 8);
    push_bits(&mut bits, 0b0100, 4); // Byte mode
    let count_bits = if version <= 9 { 8 } else { 16 };
    push_bits(&mut bits, data.len() as u32, count_bits);
    for &b in data {
        push_bits(&mut bits, b as u32, 8);
    }
    // Terminator (up to 4 zeros)
    let rem = (data_cap * 8).saturating_sub(bits.len()).min(4);
    bits.extend(std::iter::repeat_n(false, rem));
    while !bits.len().is_multiple_of(8) {
        bits.push(false);
    }
    let mut bytes = Vec::with_capacity(data_cap);
    for chunk in bits.chunks(8) {
        let mut b = 0u8;
        for &bit in chunk {
            b = (b << 1) | u8::from(bit);
        }
        bytes.push(b);
    }
    let pads = [0xECu8, 0x11u8];
    let mut p = 0;
    while bytes.len() < data_cap {
        bytes.push(pads[p % 2]);
        p += 1;
    }

    // Split into Reed-Solomon blocks and compute ECC
    let poly = rs_generator(ec_len);
    let mut data_blocks = Vec::new();
    let mut ec_blocks = Vec::new();
    let mut pos = 0;
    for _ in 0..g1_blocks {
        let blk = &bytes[pos..pos + g1_data];
        pos += g1_data;
        data_blocks.push(blk.to_vec());
        ec_blocks.push(rs_remainder(blk, &poly));
    }
    for _ in 0..g2_blocks {
        let blk = &bytes[pos..pos + g2_data];
        pos += g2_data;
        data_blocks.push(blk.to_vec());
        ec_blocks.push(rs_remainder(blk, &poly));
    }

    // Interleave data codewords, then EC codewords
    let max_data = g1_data.max(g2_data);
    let mut out = Vec::with_capacity(data_cap + (g1_blocks + g2_blocks) * ec_len);
    for i in 0..max_data {
        for blk in &data_blocks {
            if let Some(&b) = blk.get(i) {
                out.push(b);
            }
        }
    }
    for i in 0..ec_len {
        for blk in &ec_blocks {
            out.push(blk[i]);
        }
    }
    out
}

fn push_bits(out: &mut Vec<bool>, val: u32, count: usize) {
    for i in (0..count).rev() {
        out.push(((val >> i) & 1) != 0);
    }
}

fn gf_mul(mut x: u8, mut y: u8) -> u8 {
    let mut z = 0u8;
    for _ in 0..8 {
        if (y & 1) != 0 {
            z ^= x;
        }
        let hi = (x & 0x80) != 0;
        x <<= 1;
        if hi {
            x ^= 0x1D;
        }
        y >>= 1;
    }
    z
}

fn rs_generator(degree: usize) -> Vec<u8> {
    let mut poly = vec![0u8; degree];
    poly[degree - 1] = 1;
    let mut root = 1u8;
    for _ in 0..degree {
        for j in 0..degree {
            poly[j] = gf_mul(poly[j], root);
            if j + 1 < degree {
                poly[j] ^= poly[j + 1];
            }
        }
        root = gf_mul(root, 0x02);
    }
    poly
}

fn rs_remainder(data: &[u8], poly: &[u8]) -> Vec<u8> {
    let mut rem = vec![0u8; poly.len()];
    for &b in data {
        let factor = b ^ rem[0];
        rem.rotate_left(1);
        *rem.last_mut().unwrap() = 0;
        for (r, &p) in rem.iter_mut().zip(poly.iter()) {
            *r ^= gf_mul(p, factor);
        }
    }
    rem
}

fn set_func(grid: &mut [bool], is_func: &mut [bool], size: usize, x: usize, y: usize, dark: bool) {
    grid[y * size + x] = dark;
    is_func[y * size + x] = true;
}

fn reserve(is_func: &mut [bool], size: usize, x: usize, y: usize) {
    is_func[y * size + x] = true;
}

fn draw_finder(grid: &mut [bool], is_func: &mut [bool], size: usize, left: usize, top: usize) {
    for dy in -1isize..=7 {
        for dx in -1isize..=7 {
            let x = left as isize + dx;
            let y = top as isize + dy;
            if x < 0 || y < 0 || x >= size as isize || y >= size as isize {
                continue;
            }
            let dist = (dx - 3).abs().max((dy - 3).abs());
            let dark = dist != 2 && dist != 4;
            set_func(grid, is_func, size, x as usize, y as usize, dark);
        }
    }
}

fn draw_format(grid: &mut [bool], size: usize, bits: u16) {
    for i in 0..=5 {
        grid[i * size + 8] = ((bits >> i) & 1) != 0;
    }
    grid[7 * size + 8] = ((bits >> 6) & 1) != 0;
    grid[8 * size + 8] = ((bits >> 7) & 1) != 0;
    grid[8 * size + 7] = ((bits >> 8) & 1) != 0;
    for i in 9..15 {
        grid[8 * size + (14 - i)] = ((bits >> i) & 1) != 0;
    }
    for i in 0..8 {
        grid[8 * size + (size - 1 - i)] = ((bits >> i) & 1) != 0;
    }
    for i in 8..15 {
        grid[(size - 15 + i) * size + 8] = ((bits >> i) & 1) != 0;
    }
}

fn apply_mask(grid: &mut [bool], is_func: &[bool], size: usize, mask: usize) {
    for y in 0..size {
        for x in 0..size {
            if is_func[y * size + x] {
                continue;
            }
            let invert = match mask {
                0 => (x + y) % 2 == 0,
                1 => y % 2 == 0,
                2 => x % 3 == 0,
                3 => (x + y) % 3 == 0,
                4 => (x / 3 + y / 2) % 2 == 0,
                5 => (x * y) % 2 + (x * y) % 3 == 0,
                6 => ((x * y) % 2 + (x * y) % 3) % 2 == 0,
                7 => ((x + y) % 2 + (x * y) % 3) % 2 == 0,
                _ => false,
            };
            if invert {
                grid[y * size + x] = !grid[y * size + x];
            }
        }
    }
}

fn penalty(grid: &[bool], size: usize) -> usize {
    let mut score = 0usize;
    for y in 0..size {
        let mut run_color = grid[y * size];
        let mut run_len = 1usize;
        for x in 1..size {
            if grid[y * size + x] == run_color {
                run_len += 1;
            } else {
                if run_len >= 5 {
                    score += run_len - 2;
                }
                run_color = grid[y * size + x];
                run_len = 1;
            }
        }
        if run_len >= 5 {
            score += run_len - 2;
        }
    }
    for x in 0..size {
        let mut run_color = grid[x];
        let mut run_len = 1usize;
        for y in 1..size {
            if grid[y * size + x] == run_color {
                run_len += 1;
            } else {
                if run_len >= 5 {
                    score += run_len - 2;
                }
                run_color = grid[y * size + x];
                run_len = 1;
            }
        }
        if run_len >= 5 {
            score += run_len - 2;
        }
    }
    for y in 0..size - 1 {
        for x in 0..size - 1 {
            let c = grid[y * size + x];
            if c == grid[y * size + x + 1]
                && c == grid[(y + 1) * size + x]
                && c == grid[(y + 1) * size + x + 1]
            {
                score += 3;
            }
        }
    }
    score
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_pairing_uri_to_qr_blocks() {
        let uri = "whisperbook://pair?url=https%3A%2F%2F192.168.1.10%3A9443&spki=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef&client=phone&token=abcdef0123456789";
        let qr = QrMatrix::encode(uri.as_bytes()).unwrap();
        assert!(qr.size >= 29);
        // Top-left finder pattern center (3,3) is dark
        assert!(qr.get(3, 3));
        assert!(!qr.get(1, 1));
        let rendered = qr.to_utf8_blocks();
        assert!(rendered.lines().count() >= 16);
    }
}
