//! Huffman JPEG decoding (baseline, extended and progressive) the way the
//! JDK's ImageIO does it, so pixels match Spark's `ImageSchema.decode`:
//! IJG libjpeg 6b's entropy decoders (jdhuff.c, jdphuff.c), the ISLOW
//! integer IDCT (jidctint.c), fancy upsampling (jdsample.c), the YCbCr
//! tables (jdcolor.c) and imageioJPEG.c's colour space rules.

use super::{check_pixel_budget, ImageData, ImageSchemaError, ZIGZAG};

fn corrupt(message: impl Into<String>) -> ImageSchemaError {
    ImageSchemaError::Corrupt(message.into())
}

/// `jpeg_natural_order` with libjpeg's 16 trailing guard entries.
fn natural(k: usize) -> usize {
    ZIGZAG[k.min(63)]
}

/// jdhuff.c's canonical decoding tables.
struct Huffman {
    mincode: [i32; 17],
    maxcode: [i32; 18],
    valptr: [i32; 17],
    values: Vec<u8>,
}

impl Huffman {
    fn build(counts: &[u8; 16], symbols: &[u8]) -> Result<Self, ImageSchemaError> {
        let mut table = Huffman {
            mincode: [0; 17],
            maxcode: [-1; 18],
            valptr: [0; 17],
            values: symbols.to_vec(),
        };
        let (mut code, mut index) = (0i32, 0i32);
        for length in 1..=16 {
            let count = i32::from(counts[length - 1]);
            if count > 0 {
                table.valptr[length] = index;
                table.mincode[length] = code;
                code += count;
                index += count;
                table.maxcode[length] = code - 1;
            }
            if code >= (1 << length) {
                return Err(corrupt("bad Huffman table"));
            }
            code <<= 1;
        }
        table.maxcode[17] = i32::MAX;
        if index as usize > symbols.len() {
            return Err(corrupt("short DHT symbols"));
        }
        Ok(table)
    }

    /// An invalid code decodes as 0 (libjpeg's "bad Huffman code" warning).
    fn decode(&self, bits: &mut Bits) -> u8 {
        let mut code = bits.bit() as i32;
        let mut length = 1;
        while code > self.maxcode[length] {
            code = (code << 1) | bits.bit() as i32;
            length += 1;
            if length > 16 {
                return 0;
            }
        }
        self.values
            .get((self.valptr[length] + code - self.mincode[length]) as usize)
            .copied()
            .unwrap_or(0)
    }
}

/// Entropy-coded bits; past a marker or the end of data reads zeros, as
/// libjpeg does after a premature end of the segment.
struct Bits<'a> {
    data: &'a [u8],
    pos: usize,
    buffer: u32,
    count: u32,
}

impl<'a> Bits<'a> {
    fn byte(&mut self) -> u32 {
        match self.data.get(self.pos) {
            Some(0xff) => match self.data.get(self.pos + 1) {
                Some(0x00) => {
                    self.pos += 2;
                    0xff
                }
                _ => 0,
            },
            Some(&byte) => {
                self.pos += 1;
                u32::from(byte)
            }
            None => 0,
        }
    }

    fn bit(&mut self) -> u32 {
        if self.count == 0 {
            self.buffer = self.byte();
            self.count = 8;
        }
        self.count -= 1;
        (self.buffer >> self.count) & 1
    }

    fn bits(&mut self, count: u32) -> i32 {
        let mut value = 0i32;
        for _ in 0..count {
            value = (value << 1) | self.bit() as i32;
        }
        value
    }

    /// `HUFF_EXTEND` of `count` received bits.
    fn extend(&mut self, count: u32) -> i32 {
        if count == 0 {
            return 0;
        }
        let value = self.bits(count);
        if value < (1 << (count - 1)) {
            value + ((-1i32 << count) + 1)
        } else {
            value
        }
    }

    /// Discards the partial byte and reads RSTn.
    fn restart(&mut self, expected: u8) -> Result<(), ImageSchemaError> {
        self.count = 0;
        // Skip garbage up to the marker (libjpeg's next_marker).
        while self.pos + 1 < self.data.len()
            && !(self.data[self.pos] == 0xff && !matches!(self.data[self.pos + 1], 0x00 | 0xff))
        {
            self.pos += 1;
        }
        match self.data.get(self.pos + 1) {
            Some(&marker) if marker == 0xd0 + expected => {
                self.pos += 2;
                Ok(())
            }
            _ => Err(corrupt(format!("expected restart marker RST{expected}"))),
        }
    }

    /// Offset of the marker ending the scan.
    fn scan_end(data: &[u8], start: usize) -> usize {
        let mut i = start;
        while i + 1 < data.len() {
            if data[i] == 0xff && !matches!(data[i + 1], 0x00 | 0xd0..=0xd7 | 0xff) {
                return i;
            }
            i += 1;
        }
        data.len()
    }
}

struct Component {
    id: u8,
    h: usize,
    v: usize,
    quant: usize,
    dc: usize,
    ac: usize,
    pred: i32,
    /// `width_in_blocks` / `height_in_blocks`.
    blocks_w: usize,
    blocks_h: usize,
    /// Blocks per row of the MCU-padded coefficient buffer.
    stride: usize,
    /// `downsampled_width` / `downsampled_height`.
    width: usize,
    height: usize,
    coef: Vec<i16>,
}

struct Scan {
    comps: Vec<usize>,
    ss: usize,
    se: usize,
    ah: u32,
    al: u32,
}

struct Frame {
    width: usize,
    height: usize,
    progressive: bool,
    comps: Vec<Component>,
    mcus_x: usize,
    mcus_y: usize,
}

/// Visits the blocks of one scan in decoding order (MCU interleaved, or
/// the component's own blocks when it is alone), handling restarts.
fn for_each_block(
    frame: &mut Frame,
    scan: &Scan,
    restart_interval: usize,
    bits: &mut Bits,
    eobrun: &mut u32,
    mut visit: impl FnMut(&mut Bits, &mut Component, usize, &mut u32) -> Result<(), ImageSchemaError>,
) -> Result<(), ImageSchemaError> {
    for &ci in &scan.comps {
        frame.comps[ci].pred = 0;
    }
    let mut next_restart = 0u8;
    let mut unit = 0usize;
    let mut begin_unit = |bits: &mut Bits, frame: &mut Frame, eobrun: &mut u32| -> Result<(), ImageSchemaError> {
        if restart_interval > 0 && unit > 0 && unit.is_multiple_of(restart_interval) {
            bits.restart(next_restart)?;
            next_restart = (next_restart + 1) % 8;
            for &ci in &scan.comps {
                frame.comps[ci].pred = 0;
            }
            *eobrun = 0;
        }
        unit += 1;
        Ok(())
    };
    if let [ci] = scan.comps[..] {
        let (blocks_w, blocks_h, stride) = {
            let c = &frame.comps[ci];
            (c.blocks_w, c.blocks_h, c.stride)
        };
        for by in 0..blocks_h {
            for bx in 0..blocks_w {
                begin_unit(bits, frame, eobrun)?;
                visit(bits, &mut frame.comps[ci], by * stride + bx, eobrun)?;
            }
        }
        return Ok(());
    }
    for my in 0..frame.mcus_y {
        for mx in 0..frame.mcus_x {
            begin_unit(bits, frame, eobrun)?;
            for &ci in &scan.comps {
                let c = &mut frame.comps[ci];
                for vy in 0..c.v {
                    for hx in 0..c.h {
                        let block = (my * c.v + vy) * c.stride + mx * c.h + hx;
                        visit(bits, c, block, eobrun)?;
                    }
                }
            }
        }
    }
    Ok(())
}

fn table<'t>(tables: &'t [Option<Huffman>; 4], index: usize, kind: &str) -> Result<&'t Huffman, ImageSchemaError> {
    tables
        .get(index)
        .and_then(Option::as_ref)
        .ok_or_else(|| corrupt(format!("Huffman {kind} table {index} was not defined")))
}

fn decode_scan(
    frame: &mut Frame,
    scan: &Scan,
    dc_tables: &[Option<Huffman>; 4],
    ac_tables: &[Option<Huffman>; 4],
    restart_interval: usize,
    bits: &mut Bits,
) -> Result<(), ImageSchemaError> {
    let mut eobrun = 0u32;
    let (ss, se, ah, al) = (scan.ss, scan.se, scan.ah, scan.al);
    for &ci in &scan.comps {
        let c = &frame.comps[ci];
        if !frame.progressive || (ss == 0 && ah == 0) {
            table(dc_tables, c.dc, "DC")?;
        }
        if !frame.progressive || ss > 0 {
            table(ac_tables, c.ac, "AC")?;
        }
    }
    if !frame.progressive {
        return for_each_block(frame, scan, restart_interval, bits, &mut eobrun, |bits, c, block, _| {
            let base = block * 64;
            let dc = table(dc_tables, c.dc, "DC")?;
            let ac = table(ac_tables, c.ac, "AC")?;
            let s = u32::from(dc.decode(bits));
            c.pred = c.pred.wrapping_add(bits.extend(s));
            c.coef[base] = c.pred as i16;
            let mut k = 1;
            while k < 64 {
                let rs = ac.decode(bits);
                let (r, s) = (usize::from(rs >> 4), u32::from(rs & 15));
                if s != 0 {
                    k += r;
                    c.coef[base + natural(k)] = bits.extend(s) as i16;
                } else if r == 15 {
                    k += 15;
                } else {
                    break;
                }
                k += 1;
            }
            Ok(())
        });
    }
    if ss == 0 {
        // DC scans (jdphuff.c decode_mcu_DC_first / DC_refine).
        return for_each_block(frame, scan, restart_interval, bits, &mut eobrun, |bits, c, block, _| {
            let base = block * 64;
            if ah == 0 {
                let dc = table(dc_tables, c.dc, "DC")?;
                let s = u32::from(dc.decode(bits));
                c.pred = c.pred.wrapping_add(bits.extend(s));
                c.coef[base] = (c.pred << al) as i16;
            } else if bits.bit() == 1 {
                c.coef[base] |= (1i32 << al) as i16;
            }
            Ok(())
        });
    }
    if scan.comps.len() != 1 {
        return Err(corrupt("progressive AC scans must have one component"));
    }
    if ah == 0 {
        return for_each_block(frame, scan, restart_interval, bits, &mut eobrun, |bits, c, block, eobrun| {
            if *eobrun > 0 {
                *eobrun -= 1;
                return Ok(());
            }
            let ac = table(ac_tables, c.ac, "AC")?;
            let base = block * 64;
            let mut k = ss;
            while k <= se {
                let rs = ac.decode(bits);
                let (r, s) = (u32::from(rs >> 4), u32::from(rs & 15));
                if s != 0 {
                    k += r as usize;
                    c.coef[base + natural(k)] = (bits.extend(s) << al) as i16;
                } else if r == 15 {
                    k += 15;
                } else {
                    *eobrun = 1 << r;
                    if r > 0 {
                        *eobrun += bits.bits(r) as u32;
                    }
                    *eobrun -= 1;
                    break;
                }
                k += 1;
            }
            Ok(())
        });
    }
    let p1 = (1i32 << al) as i16;
    let m1 = (-1i32 << al) as i16;
    for_each_block(frame, scan, restart_interval, bits, &mut eobrun, |bits, c, block, eobrun| {
        let ac = table(ac_tables, c.ac, "AC")?;
        let base = block * 64;
        let refine = |bits: &mut Bits, coef: &mut i16| {
            if bits.bit() == 1 && (*coef & p1) == 0 {
                *coef = if *coef >= 0 { coef.wrapping_add(p1) } else { coef.wrapping_add(m1) };
            }
        };
        let mut k = ss;
        if *eobrun == 0 {
            while k <= se {
                let rs = ac.decode(bits);
                let (mut r, s) = (i32::from(rs >> 4), rs & 15);
                let mut value = 0i16;
                if s != 0 {
                    value = if bits.bit() == 1 { p1 } else { m1 };
                } else if r != 15 {
                    *eobrun = 1 << r;
                    if r > 0 {
                        *eobrun += bits.bits(r as u32) as u32;
                    }
                    break;
                }
                loop {
                    let coef = &mut c.coef[base + natural(k)];
                    if *coef != 0 {
                        refine(bits, coef);
                    } else {
                        r -= 1;
                        if r < 0 {
                            break;
                        }
                    }
                    k += 1;
                    if k > se {
                        break;
                    }
                }
                if value != 0 {
                    c.coef[base + natural(k)] = value;
                }
                k += 1;
            }
        }
        if *eobrun > 0 {
            while k <= se {
                let coef = &mut c.coef[base + natural(k)];
                if *coef != 0 {
                    refine(bits, coef);
                }
                k += 1;
            }
            *eobrun -= 1;
        }
        Ok(())
    })
}

// ------------------------------------------------------------------ IDCT

const CONST_BITS: i64 = 13;
const PASS1_BITS: i64 = 2;
const FIX_0_298631336: i64 = 2446;
const FIX_0_390180644: i64 = 3196;
const FIX_0_541196100: i64 = 4433;
const FIX_0_765366865: i64 = 6270;
const FIX_0_899976223: i64 = 7373;
const FIX_1_175875602: i64 = 9633;
const FIX_1_501321110: i64 = 12299;
const FIX_1_847759065: i64 = 15137;
const FIX_1_961570560: i64 = 16069;
const FIX_2_053119869: i64 = 16819;
const FIX_2_562915447: i64 = 20995;
const FIX_3_072711026: i64 = 25172;

fn descale(x: i64, n: i64) -> i64 {
    (x + (1 << (n - 1))) >> n
}

/// The post-IDCT `range_limit[x & RANGE_MASK]` of jdmaster.c.
fn range_limit(x: i64) -> u8 {
    let index = (x & 1023) as i32;
    match index {
        0..=127 => (index + 128) as u8,
        128..=511 => 255,
        512..=895 => 0,
        _ => (index - 896) as u8,
    }
}

/// The shared even/odd butterflies of both passes.
fn idct_1d(v: [i64; 8]) -> [i64; 8] {
    let (z2, z3) = (v[2], v[6]);
    let z1 = (z2 + z3) * FIX_0_541196100;
    let tmp2 = z1 + z3 * -FIX_1_847759065;
    let tmp3 = z1 + z2 * FIX_0_765366865;
    let tmp0 = (v[0] + v[4]) << CONST_BITS;
    let tmp1 = (v[0] - v[4]) << CONST_BITS;
    let (tmp10, tmp13, tmp11, tmp12) = (tmp0 + tmp3, tmp0 - tmp3, tmp1 + tmp2, tmp1 - tmp2);
    let (mut t0, mut t1, mut t2, mut t3) = (v[7], v[5], v[3], v[1]);
    let (z1, z2, z3, z4) = (t0 + t3, t1 + t2, t0 + t2, t1 + t3);
    let z5 = (z3 + z4) * FIX_1_175875602;
    t0 *= FIX_0_298631336;
    t1 *= FIX_2_053119869;
    t2 *= FIX_3_072711026;
    t3 *= FIX_1_501321110;
    let z1 = z1 * -FIX_0_899976223;
    let z2 = z2 * -FIX_2_562915447;
    let z3 = z3 * -FIX_1_961570560 + z5;
    let z4 = z4 * -FIX_0_390180644 + z5;
    t0 += z1 + z3;
    t1 += z2 + z4;
    t2 += z2 + z3;
    t3 += z1 + z4;
    [
        tmp10 + t3,
        tmp11 + t2,
        tmp12 + t1,
        tmp13 + t0,
        tmp13 - t0,
        tmp12 - t1,
        tmp11 - t2,
        tmp10 - t3,
    ]
}

/// jidctint.c `jpeg_idct_islow`: dequantized block to 8x8 samples.
fn idct_islow(coef: &[i16], quant: &[u16; 64], out: &mut [u8], stride: usize) {
    let mut work = [0i32; 64];
    for col in 0..8 {
        let q = |row: usize| i64::from(i32::from(coef[row * 8 + col]).wrapping_mul(i32::from(quant[row * 8 + col])));
        if (1..8).all(|row| coef[row * 8 + col] == 0) {
            let dc = (q(0) << PASS1_BITS) as i32;
            for row in 0..8 {
                work[row * 8 + col] = dc;
            }
            continue;
        }
        let r = idct_1d([q(0), q(1), q(2), q(3), q(4), q(5), q(6), q(7)]);
        for row in 0..8 {
            work[row * 8 + col] = descale(r[row], CONST_BITS - PASS1_BITS) as i32;
        }
    }
    for row in 0..8 {
        let w = &work[row * 8..row * 8 + 8];
        let line = &mut out[row * stride..row * stride + 8];
        if w[1..].iter().all(|v| *v == 0) {
            let value = range_limit(descale(i64::from(w[0]), PASS1_BITS + 3));
            line.fill(value);
            continue;
        }
        let r = idct_1d(std::array::from_fn(|i| i64::from(w[i])));
        for (x, value) in r.iter().enumerate() {
            line[x] = range_limit(descale(*value, CONST_BITS + PASS1_BITS + 3));
        }
    }
}

// ------------------------------------------------------------ upsampling

/// jdsample.c: one component's samples at full image size.
fn upsample(plane: &[u8], plane_w: usize, comp: &Component, h_max: usize, v_max: usize, width: usize, height: usize) -> Result<Vec<u8>, ImageSchemaError> {
    let (h_ratio, v_ratio) = (h_max / comp.h, v_max / comp.v);
    if !h_max.is_multiple_of(comp.h) || !v_max.is_multiple_of(comp.v) {
        return Err(ImageSchemaError::UnsupportedFormat("fractional sampling not implemented".into()));
    }
    let row = |y: usize| &plane[y * plane_w..y * plane_w + plane_w];
    let (dw, dh) = (comp.width, comp.height);
    let mut out = vec![0u8; width * height];
    let fancy = dw > 2;
    match (h_ratio, v_ratio) {
        (1, 1) => {
            for y in 0..height {
                out[y * width..(y + 1) * width].copy_from_slice(&row(y)[..width]);
            }
        }
        (2, 1) if fancy => {
            let mut line = vec![0u8; dw * 2];
            for y in 0..height {
                let input = row(y);
                let v = |i: usize| i32::from(input[i]);
                line[0] = input[0];
                line[1] = ((v(0) * 3 + v(1) + 2) >> 2) as u8;
                for i in 1..dw - 1 {
                    let here = v(i) * 3;
                    line[2 * i] = ((here + v(i - 1) + 1) >> 2) as u8;
                    line[2 * i + 1] = ((here + v(i + 1) + 2) >> 2) as u8;
                }
                line[2 * dw - 2] = ((v(dw - 1) * 3 + v(dw - 2) + 1) >> 2) as u8;
                line[2 * dw - 1] = input[dw - 1];
                out[y * width..(y + 1) * width].copy_from_slice(&line[..width]);
            }
        }
        (2, 2) if fancy => {
            let mut line = vec![0u8; dw * 2];
            for y in 0..height {
                let near = y / 2;
                let far = if y % 2 == 0 { near.saturating_sub(1) } else { (near + 1).min(dh - 1) };
                let (a, b) = (row(near), row(far));
                let sum = |i: usize| i32::from(a[i]) * 3 + i32::from(b[i]);
                let first = sum(0);
                let mut this = sum(1);
                let mut last = first;
                line[0] = ((first * 4 + 8) >> 4) as u8;
                line[1] = ((first * 3 + this + 7) >> 4) as u8;
                for i in 1..dw - 1 {
                    let next = sum(i + 1);
                    line[2 * i] = ((this * 3 + last + 8) >> 4) as u8;
                    line[2 * i + 1] = ((this * 3 + next + 7) >> 4) as u8;
                    last = this;
                    this = next;
                }
                line[2 * dw - 2] = ((this * 3 + last + 8) >> 4) as u8;
                line[2 * dw - 1] = ((this * 4 + 7) >> 4) as u8;
                out[y * width..(y + 1) * width].copy_from_slice(&line[..width]);
            }
        }
        _ => {
            // h2v1/h2v2 box filters and int_upsample replicate samples.
            for y in 0..height {
                let input = row(y / v_ratio);
                for x in 0..width {
                    out[y * width + x] = input[x / h_ratio];
                }
            }
        }
    }
    Ok(out)
}

// --------------------------------------------------------------- colour

/// jdcolor.c `ycc_rgb_convert` with its fixed-point tables.
fn ycc_to_bgr(y: &[u8], cb: &[u8], cr: &[u8], out: &mut Vec<u8>) {
    const SCALEBITS: i64 = 16;
    const ONE_HALF: i64 = 1 << (SCALEBITS - 1);
    let fix = |x: f64| (x * (1i64 << SCALEBITS) as f64 + 0.5) as i64;
    let mut cr_r = [0i32; 256];
    let mut cb_b = [0i32; 256];
    let mut cr_g = [0i64; 256];
    let mut cb_g = [0i64; 256];
    for i in 0..256 {
        let x = i as i64 - 128;
        cr_r[i] = ((fix(1.40200) * x + ONE_HALF) >> SCALEBITS) as i32;
        cb_b[i] = ((fix(1.77200) * x + ONE_HALF) >> SCALEBITS) as i32;
        cr_g[i] = -fix(0.71414) * x;
        cb_g[i] = -fix(0.34414) * x + ONE_HALF;
    }
    let clamp = |v: i32| v.clamp(0, 255) as u8;
    for i in 0..y.len() {
        let (yy, b, r) = (i32::from(y[i]), usize::from(cb[i]), usize::from(cr[i]));
        let red = clamp(yy + cr_r[r]);
        let green = clamp(yy + ((cb_g[b] + cr_g[r]) >> SCALEBITS) as i32);
        let blue = clamp(yy + cb_b[b]);
        out.extend_from_slice(&[blue, green, red]);
    }
}

// ---------------------------------------------------------------- parse

/// Each scan walks the whole frame even without entropy data, so the
/// work is bounded by counting scans first (libjpeg-turbo's max_scans).
/// Real files use a few dozen. Final: such a file is an invalid row, as
/// ImageIO would grind through it and the bridge must not either.
const MAX_SCANS: usize = 100;

/// SOS markers in the stream: a marker-only pass, entropy data skipped.
fn count_scans(bytes: &[u8]) -> usize {
    let (mut pos, mut scans) = (2usize, 0usize);
    while pos + 3 < bytes.len() {
        if bytes[pos] != 0xff || matches!(bytes[pos + 1], 0xff | 0x00 | 0x01 | 0xd0..=0xd8) {
            pos += 1;
            continue;
        }
        if bytes[pos + 1] == 0xd9 {
            break;
        }
        let length = usize::from(u16::from_be_bytes([bytes[pos + 2], bytes[pos + 3]])).max(2);
        pos += 2 + length;
        if bytes[pos - length - 1] == 0xda {
            scans += 1;
            pos = Bits::scan_end(bytes, pos);
        }
    }
    scans
}

pub(super) fn decode(origin: Option<String>, bytes: &[u8]) -> Result<ImageData, ImageSchemaError> {
    if !bytes.starts_with(&[0xff, 0xd8]) {
        return Err(corrupt("missing JPEG SOI"));
    }
    if count_scans(bytes) > MAX_SCANS {
        return Err(ImageSchemaError::ResourceLimit(format!("JPEG with more than {MAX_SCANS} scans")));
    }
    let mut quant: [Option<[u16; 64]>; 4] = [None; 4];
    let mut dc_tables: [Option<Huffman>; 4] = Default::default();
    let mut ac_tables: [Option<Huffman>; 4] = Default::default();
    let mut restart_interval = 0usize;
    let (mut jfif, mut exif) = (false, false);
    let mut adobe: Option<u8> = None;
    let mut frame: Option<Frame> = None;
    let mut scans = 0usize;
    let mut pos = 2usize;
    while pos < bytes.len() {
        if bytes[pos] != 0xff {
            // libjpeg skips garbage before a marker (with a warning).
            pos += 1;
            continue;
        }
        while pos < bytes.len() && bytes[pos] == 0xff {
            pos += 1;
        }
        let Some(&marker) = bytes.get(pos) else { break };
        pos += 1;
        match marker {
            0xd8 | 0x01 | 0xd0..=0xd7 => continue,
            0xd9 => break,
            0x00 => continue,
            _ => {}
        }
        if pos + 2 > bytes.len() {
            break;
        }
        let length = usize::from(u16::from_be_bytes([bytes[pos], bytes[pos + 1]]));
        if length < 2 || pos + length > bytes.len() {
            return Err(corrupt("truncated JPEG segment"));
        }
        let segment = &bytes[pos + 2..pos + length];
        match marker {
            0xdb => {
                let mut off = 0;
                while off < segment.len() {
                    let (precision, id) = (segment[off] >> 4, usize::from(segment[off] & 15));
                    off += 1;
                    let size = if precision == 0 { 64 } else { 128 };
                    if id > 3 || off + size > segment.len() {
                        return Err(corrupt("bad DQT"));
                    }
                    let mut table = [0u16; 64];
                    for k in 0..64 {
                        table[ZIGZAG[k]] = if precision == 0 {
                            u16::from(segment[off + k])
                        } else {
                            u16::from_be_bytes([segment[off + 2 * k], segment[off + 2 * k + 1]])
                        };
                    }
                    off += size;
                    quant[id] = Some(table);
                }
            }
            0xc4 => {
                let mut off = 0;
                while off < segment.len() {
                    let (class, id) = (segment[off] >> 4, usize::from(segment[off] & 15));
                    off += 1;
                    if id > 3 || class > 1 || off + 16 > segment.len() {
                        return Err(corrupt("bad DHT"));
                    }
                    let counts: [u8; 16] = segment[off..off + 16].try_into().expect("16 counts");
                    off += 16;
                    let total: usize = counts.iter().map(|c| usize::from(*c)).sum();
                    if total > 256 || off + total > segment.len() {
                        return Err(corrupt("short DHT symbols"));
                    }
                    // jdhuff.c: DC categories above 15 are invalid.
                    if class == 0 && segment[off..off + total].iter().any(|s| *s > 15) {
                        return Err(corrupt("bad DC Huffman table"));
                    }
                    let table = Huffman::build(&counts, &segment[off..off + total])?;
                    off += total;
                    if class == 0 {
                        dc_tables[id] = Some(table);
                    } else {
                        ac_tables[id] = Some(table);
                    }
                }
            }
            0xdd if segment.len() >= 2 => {
                restart_interval = usize::from(u16::from_be_bytes([segment[0], segment[1]]));
            }
            0xe0 if segment.starts_with(b"JFIF\0") => jfif = true,
            0xe1 if segment.starts_with(b"Exif\0") => exif = true,
            0xee if segment.len() >= 12 && segment.starts_with(b"Adobe") => adobe = Some(segment[11]),
            0xc0..=0xc2 => {
                if frame.is_some() {
                    return Err(corrupt("duplicate SOF"));
                }
                if segment.len() < 6 {
                    return Err(corrupt("short SOF"));
                }
                if segment[0] != 8 {
                    return Err(ImageSchemaError::UnsupportedFormat(format!(
                        "JPEG sample precision {} (only 8-bit supported)",
                        segment[0]
                    )));
                }
                let height = usize::from(u16::from_be_bytes([segment[1], segment[2]]));
                let width = usize::from(u16::from_be_bytes([segment[3], segment[4]]));
                let count = usize::from(segment[5]);
                if width == 0 || height == 0 {
                    return Err(corrupt("empty JPEG image"));
                }
                if !matches!(count, 1 | 3 | 4) {
                    return Err(ImageSchemaError::UnsupportedFormat(format!("JPEG with {count} components")));
                }
                if segment.len() < 6 + count * 3 {
                    return Err(corrupt("short SOF components"));
                }
                // Per component: i16 coefficients and two sample planes over
                // MCU-rounded sizes, plus the output pixels.
                check_pixel_budget(width as i32 + 64, height as i32 + 64, count as u64 * 4 + 4)?;
                let mut comps = Vec::with_capacity(count);
                for i in 0..count {
                    let base = 6 + i * 3;
                    let (h, v) = (usize::from(segment[base + 1] >> 4), usize::from(segment[base + 1] & 15));
                    if !(1..=4).contains(&h) || !(1..=4).contains(&v) {
                        return Err(corrupt("bad sampling factors"));
                    }
                    comps.push(Component {
                        id: segment[base],
                        h,
                        v,
                        quant: usize::from(segment[base + 2] & 3),
                        dc: 0,
                        ac: 0,
                        pred: 0,
                        blocks_w: 0,
                        blocks_h: 0,
                        stride: 0,
                        width: 0,
                        height: 0,
                        coef: Vec::new(),
                    });
                }
                let h_max = comps.iter().map(|c| c.h).max().unwrap_or(1);
                let v_max = comps.iter().map(|c| c.v).max().unwrap_or(1);
                let mcus_x = width.div_ceil(8 * h_max);
                let mcus_y = height.div_ceil(8 * v_max);
                for c in &mut comps {
                    c.width = (width * c.h).div_ceil(h_max);
                    c.height = (height * c.v).div_ceil(v_max);
                    c.blocks_w = c.width.div_ceil(8);
                    c.blocks_h = c.height.div_ceil(8);
                    c.stride = mcus_x * c.h;
                    c.coef = vec![0; c.stride * mcus_y * c.v * 64];
                }
                frame = Some(Frame { width, height, progressive: marker == 0xc2, comps, mcus_x, mcus_y });
            }
            0xc3 | 0xc5..=0xc7 | 0xc9..=0xcb | 0xcd..=0xcf => {
                return Err(ImageSchemaError::UnsupportedFormat(format!(
                    "JPEG frame type 0x{marker:02x} (only Huffman SOF0/SOF1/SOF2 supported)"
                )));
            }
            0xda => {
                let Some(frame) = frame.as_mut() else {
                    return Err(corrupt("SOS before SOF"));
                };
                scans += 1;
                let n = usize::from(*segment.first().ok_or_else(|| corrupt("short SOS"))?);
                if n == 0 || n > 4 || n > frame.comps.len() || segment.len() < 4 + n * 2 {
                    return Err(corrupt("bad SOS"));
                }
                let mut comps = Vec::with_capacity(n);
                for i in 0..n {
                    let (id, tables) = (segment[1 + i * 2], segment[2 + i * 2]);
                    let index = frame
                        .comps
                        .iter()
                        .position(|c| c.id == id)
                        .ok_or_else(|| corrupt(format!("SOS component {id} not in frame")))?;
                    if comps.contains(&index) {
                        return Err(corrupt(format!("SOS repeats component {id}")));
                    }
                    frame.comps[index].dc = usize::from(tables >> 4) & 3;
                    frame.comps[index].ac = usize::from(tables & 15) & 3;
                    comps.push(index);
                }
                let blocks_in_mcu: usize = comps.iter().map(|&i| frame.comps[i].h * frame.comps[i].v).sum();
                if n > 1 && blocks_in_mcu > 10 {
                    return Err(corrupt("too many blocks in MCU"));
                }
                let ah_al = segment[3 + n * 2];
                let scan = Scan {
                    comps,
                    ss: usize::from(segment[1 + n * 2]),
                    se: usize::from(segment[2 + n * 2]),
                    ah: u32::from(ah_al >> 4),
                    al: u32::from(ah_al & 15),
                };
                let valid = if frame.progressive {
                    scan.se <= 63 && scan.ss <= scan.se && (scan.ss > 0 || scan.se == 0) && scan.al <= 13
                } else {
                    scan.ss == 0 && scan.se == 63 && scan.ah == 0 && scan.al == 0
                };
                if !valid {
                    return Err(corrupt("bad progression parameters"));
                }
                let start = pos + length;
                let mut bits = Bits { data: bytes, pos: start, buffer: 0, count: 0 };
                decode_scan(frame, &scan, &dc_tables, &ac_tables, restart_interval, &mut bits)?;
                pos = Bits::scan_end(bytes, bits.pos.max(start));
                continue;
            }
            _ => {}
        }
        pos += length;
    }
    let Some(frame) = frame else {
        return Err(corrupt("JPEG ended before start of frame"));
    };
    if scans == 0 {
        return Err(corrupt("JPEG ended before start of scan"));
    }
    finish(frame, &quant, jfif, exif, adobe, origin)
}

fn finish(
    frame: Frame,
    quant: &[Option<[u16; 64]>; 4],
    jfif: bool,
    exif: bool,
    adobe: Option<u8>,
    origin: Option<String>,
) -> Result<ImageData, ImageSchemaError> {
    let (width, height) = (frame.width, frame.height);
    let h_max = frame.comps.iter().map(|c| c.h).max().unwrap_or(1);
    let v_max = frame.comps.iter().map(|c| c.v).max().unwrap_or(1);
    let mut planes = Vec::with_capacity(frame.comps.len());
    for c in &frame.comps {
        let table = quant[c.quant]
            .as_ref()
            .ok_or_else(|| corrupt(format!("quantization table {} was not defined", c.quant)))?;
        let plane_w = c.blocks_w * 8;
        let mut plane = vec![0u8; plane_w * c.blocks_h * 8];
        for by in 0..c.blocks_h {
            for bx in 0..c.blocks_w {
                let base = (by * c.stride + bx) * 64;
                idct_islow(&c.coef[base..base + 64], table, &mut plane[by * 8 * plane_w + bx * 8..], plane_w);
            }
        }
        planes.push(upsample(&plane, plane_w, c, h_max, v_max, width, height)?);
    }
    let pixels = width * height;
    let (channels, data) = match planes.len() {
        1 => (1, planes.pop().expect("one plane")),
        3 => {
            // imageioJPEG.c: Adobe transform other than 1 means the samples
            // are used as they are; without JFIF/Exif, ids other than 1,2,3
            // with equal sampling mean RGB.
            let ids = [frame.comps[0].id, frame.comps[1].id, frame.comps[2].id];
            let same_sampling = frame.comps.iter().all(|c| c.h == frame.comps[0].h && c.v == frame.comps[0].v);
            let raw = match adobe {
                Some(transform) => transform != 1,
                None => !jfif && !exif && ids != [1, 2, 3] && same_sampling,
            };
            let mut data = Vec::with_capacity(pixels * 3);
            if raw {
                for i in 0..pixels {
                    data.extend_from_slice(&[planes[2][i], planes[1][i], planes[0][i]]);
                }
            } else {
                ycc_to_bgr(&planes[0], &planes[1], &planes[2], &mut data);
            }
            (3, data)
        }
        _ => (3, cmyk_to_bgr(&planes, adobe, pixels)),
    };
    let image = ImageData::new(origin, height as i32, width as i32, channels, data);
    image.validate()?;
    Ok(image)
}

/// Four components: libjpeg's `ycck_cmyk_convert` for Adobe transform 2,
/// ImageIO's inversion of Adobe samples, then `SimpleCMYKColorSpace.toRGB`
/// (CMYK to linear RGB to sRGB, in float) as `ComponentColorModel.getRGB`
/// rounds it.
fn cmyk_to_bgr(planes: &[Vec<u8>], adobe: Option<u8>, pixels: usize) -> Vec<u8> {
    const SCALEBITS: i64 = 16;
    const ONE_HALF: i64 = 1 << (SCALEBITS - 1);
    let fix = |x: f64| (x * (1i64 << SCALEBITS) as f64 + 0.5) as i64;
    let clamp = |v: i64| v.clamp(0, 255) as u8;
    let srgb = |v: f32| -> u8 {
        let v = v.max(0.0);
        let encoded = if v < 0.0031308 {
            12.92f32 * v
        } else {
            (1.055 * f64::from(v.min(1.0)).powf(1.0 / 2.4) - 0.055) as f32
        };
        (encoded * 255.0f32 + 0.5f32) as i32 as u8
    };
    let mut data = Vec::with_capacity(pixels * 3);
    for i in 0..pixels {
        let mut cmyk = [planes[0][i], planes[1][i], planes[2][i], planes[3][i]];
        if adobe == Some(2) {
            let (y, cb, cr) = (i64::from(cmyk[0]), i64::from(cmyk[1]) - 128, i64::from(cmyk[2]) - 128);
            let red = (fix(1.40200) * cr + ONE_HALF) >> SCALEBITS;
            let green = (-fix(0.34414) * cb + ONE_HALF - fix(0.71414) * cr) >> SCALEBITS;
            let blue = (fix(1.77200) * cb + ONE_HALF) >> SCALEBITS;
            cmyk[0] = clamp(255 - (y + red));
            cmyk[1] = clamp(255 - (y + green));
            cmyk[2] = clamp(255 - (y + blue));
        }
        if adobe.is_some() {
            for value in &mut cmyk {
                *value = 255 - *value;
            }
        }
        let [c, m, y, k] = cmyk.map(|v| f32::from(v) / 255.0f32);
        let k1 = 1.0f32 - k;
        data.extend_from_slice(&[
            srgb(k1 * (1.0f32 - y)),
            srgb(k1 * (1.0f32 - m)),
            srgb(k1 * (1.0f32 - c)),
        ]);
    }
    data
}
