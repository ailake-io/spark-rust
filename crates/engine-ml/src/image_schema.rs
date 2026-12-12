//! Local Spark `ImageSchema` core (Spark 4.3.0 schema).
//!
//! The image struct is
//! `origin STRING, height INT, width INT, nChannels INT, mode INT, data BINARY`
//! where `mode` is an OpenCV type code (`CV_8UC1`=0, `CV_8UC3`=16,
//! `CV_8UC4`=24, `Undefined`=-1) and `data` holds decoded pixels.
//! Spark decodes through OpenCV, so color images come out in BGR(A)
//! order; this module mirrors that. PNG (8-bit, non-interlaced) and
//! baseline JPEG (SOF0/SOF1 Huffman, sequential DCT) decoding are
//! implemented here; progressive JPEG and 16-bit/interlaced PNGs are
//! rejected as unsupported.

use std::fmt;
use std::io::Read;

/// OpenCV `CV_8UC1` (single channel).
pub const MODE_GRAYSCALE: i32 = 0;
/// OpenCV `CV_8UC3` (three channels, BGR order after Spark/OpenCV decode).
pub const MODE_BGR: i32 = 16;
/// OpenCV `CV_8UC4` (four channels, BGRA order).
pub const MODE_BGRA: i32 = 24;
/// OpenCV undefined type.
pub const MODE_UNDEFINED: i32 = -1;

/// Spark `ImageSchema.ocvTypes` mapping (mode name -> OpenCV type code).
pub fn ocv_types() -> Vec<(&'static str, i32)> {
    vec![
        ("CV_8UC1", MODE_GRAYSCALE),
        ("CV_8UC3", MODE_BGR),
        ("CV_8UC4", MODE_BGRA),
        ("Undefined", MODE_UNDEFINED),
    ]
}

/// OpenCV type code for a channel count, as Spark assigns on decode.
pub fn mode_for_channels(n_channels: i32) -> i32 {
    match n_channels {
        1 => MODE_GRAYSCALE,
        3 => MODE_BGR,
        4 => MODE_BGRA,
        _ => MODE_UNDEFINED,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ImageData {
    pub origin: Option<String>,
    pub height: i32,
    pub width: i32,
    pub n_channels: i32,
    pub mode: i32,
    pub data: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ImageSchemaError {
    InvalidDimensions { width: i32, height: i32 },
    InvalidChannelCount(i32),
    ModeMismatch { mode: i32, n_channels: i32 },
    DataLengthMismatch { expected: usize, actual: usize },
    UnsupportedFormat(String),
    Corrupt(String),
}

impl fmt::Display for ImageSchemaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidDimensions { width, height } => {
                write!(f, "invalid image dimensions: {width}x{height}")
            }
            Self::InvalidChannelCount(channels) => {
                write!(f, "unsupported channel count: {channels}")
            }
            Self::ModeMismatch { mode, n_channels } => write!(
                f,
                "mode {mode} does not match {n_channels} channels (expected {})",
                mode_for_channels(*n_channels)
            ),
            Self::DataLengthMismatch { expected, actual } => {
                write!(f, "image data has {actual} bytes, expected {expected}")
            }
            Self::UnsupportedFormat(detail) => write!(f, "unsupported image format: {detail}"),
            Self::Corrupt(detail) => write!(f, "corrupt image data: {detail}"),
        }
    }
}

impl std::error::Error for ImageSchemaError {}

impl ImageData {
    pub fn new(
        origin: Option<String>,
        height: i32,
        width: i32,
        n_channels: i32,
        data: Vec<u8>,
    ) -> Self {
        let mode = mode_for_channels(n_channels);
        Self {
            origin,
            height,
            width,
            n_channels,
            mode,
            data,
        }
    }

    /// Validate like Spark's `ImageSchema.validateSchema` checks on the
    /// decoded struct: positive dimensions, a supported OpenCV mode for
    /// the channel count, and `data.len() == height * width * nChannels`.
    pub fn validate(&self) -> Result<(), ImageSchemaError> {
        if self.width <= 0 || self.height <= 0 {
            return Err(ImageSchemaError::InvalidDimensions {
                width: self.width,
                height: self.height,
            });
        }
        if !matches!(self.n_channels, 1 | 3 | 4) {
            return Err(ImageSchemaError::InvalidChannelCount(self.n_channels));
        }
        if self.mode != mode_for_channels(self.n_channels) {
            return Err(ImageSchemaError::ModeMismatch {
                mode: self.mode,
                n_channels: self.n_channels,
            });
        }
        let expected = (self.width as usize)
            .checked_mul(self.height as usize)
            .and_then(|pixels| pixels.checked_mul(self.n_channels as usize))
            .ok_or_else(|| ImageSchemaError::Corrupt("dimension overflow".to_string()))?;
        if self.data.len() != expected {
            return Err(ImageSchemaError::DataLengthMismatch {
                expected,
                actual: self.data.len(),
            });
        }
        Ok(())
    }
}

/// Decode a PNG (8-bit, non-interlaced) the way Spark/OpenCV presents it:
/// color pixels in BGR(A) order, palette expanded to BGR, gray kept gray.
pub fn read_png(origin: Option<String>, bytes: &[u8]) -> Result<ImageData, ImageSchemaError> {
    const SIGNATURE: &[u8; 8] = b"\x89PNG\r\n\x1a\n";
    if !bytes.starts_with(SIGNATURE) {
        return Err(ImageSchemaError::Corrupt(
            "missing PNG signature".to_string(),
        ));
    }
    let mut pos = 8;
    let mut width = 0_i32;
    let mut height = 0_i32;
    let mut bit_depth = 0_u8;
    let mut color_type = 0_u8;
    let mut interlaced = 0_u8;
    let mut palette: Vec<[u8; 3]> = Vec::new();
    let mut idat: Vec<u8> = Vec::new();
    let mut seen_ihdr = false;
    while pos + 8 <= bytes.len() {
        let length = u32::from_be_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
        let tag = &bytes[pos + 4..pos + 8];
        let data_start = pos + 8;
        let data_end = data_start
            .checked_add(length)
            .ok_or_else(|| ImageSchemaError::Corrupt("chunk length overflow".to_string()))?;
        if data_end + 4 > bytes.len() {
            return Err(ImageSchemaError::Corrupt(format!(
                "truncated {} chunk",
                String::from_utf8_lossy(tag)
            )));
        }
        let data = &bytes[data_start..data_end];
        match tag {
            b"IHDR" => {
                if length != 13 {
                    return Err(ImageSchemaError::Corrupt("bad IHDR length".to_string()));
                }
                width = i32::from_be_bytes(data[0..4].try_into().unwrap());
                height = i32::from_be_bytes(data[4..8].try_into().unwrap());
                bit_depth = data[8];
                color_type = data[9];
                interlaced = data[12];
                seen_ihdr = true;
            }
            b"PLTE" => {
                for entry in data.chunks_exact(3) {
                    palette.push([entry[0], entry[1], entry[2]]);
                }
            }
            b"IDAT" => idat.extend_from_slice(data),
            b"IEND" => break,
            _ => {}
        }
        pos = data_end + 4;
    }
    if !seen_ihdr {
        return Err(ImageSchemaError::Corrupt("missing IHDR".to_string()));
    }
    if bit_depth != 8 {
        return Err(ImageSchemaError::UnsupportedFormat(format!(
            "PNG bit depth {bit_depth} (only 8-bit supported)"
        )));
    }
    if interlaced != 0 {
        return Err(ImageSchemaError::UnsupportedFormat(
            "interlaced PNG".to_string(),
        ));
    }
    let in_channels: usize = match color_type {
        0 => 1,
        2 => 3,
        3 => 1,
        4 => 2,
        6 => 4,
        other => {
            return Err(ImageSchemaError::UnsupportedFormat(format!(
                "PNG color type {other}"
            )));
        }
    };
    let mut decoder = flate2::read::ZlibDecoder::new(&idat[..]);
    let mut raw = Vec::new();
    decoder
        .read_to_end(&mut raw)
        .map_err(|e| ImageSchemaError::Corrupt(format!("IDAT inflate failed: {e}")))?;
    let width_usize = width as usize;
    let height_usize = height as usize;
    let stride = width_usize * in_channels;
    if raw.len() < height_usize * (stride + 1) {
        return Err(ImageSchemaError::Corrupt(
            "short decompressed data".to_string(),
        ));
    }
    // Undo scanline filters (None/Sub/Up/Average/Paeth), bpp = bytes per pixel.
    let mut pixels = vec![0_u8; height_usize * stride];
    let bpp = in_channels;
    for y in 0..height_usize {
        let row_start = y * (stride + 1);
        let filter = raw[row_start];
        let src = &raw[row_start + 1..row_start + 1 + stride];
        let dst_start = y * stride;
        for x in 0..stride {
            let left = if x >= bpp {
                pixels[dst_start + x - bpp]
            } else {
                0
            };
            let up = if y > 0 {
                pixels[dst_start - stride + x]
            } else {
                0
            };
            let up_left = if y > 0 && x >= bpp {
                pixels[dst_start - stride + x - bpp]
            } else {
                0
            };
            let predictor = match filter {
                0 => 0,
                1 => left,
                2 => up,
                3 => ((left as u16 + up as u16) / 2) as u8,
                4 => paeth(left, up, up_left),
                other => {
                    return Err(ImageSchemaError::Corrupt(format!(
                        "unknown PNG filter {other}"
                    )));
                }
            };
            pixels[dst_start + x] = src[x].wrapping_add(predictor);
        }
    }
    // Convert to OpenCV/Spark channel order and count.
    let (n_channels, data) = match color_type {
        0 => (1, pixels),
        2 => (3, swap_rb(&pixels, 3)),
        6 => (4, swap_rb(&pixels, 4)),
        3 => {
            let mut out = Vec::with_capacity(pixels.len() * 3);
            for &index in &pixels {
                let rgb = palette.get(index as usize).copied().unwrap_or([0, 0, 0]);
                out.extend_from_slice(&[rgb[2], rgb[1], rgb[0]]);
            }
            (3, out)
        }
        4 => {
            // Gray+alpha: OpenCV reports 2 channels, which Spark does not
            // accept (no CV_8UC2 mode); expand to BGRA like IMREAD_COLOR.
            let mut out = Vec::with_capacity(pixels.len() * 2);
            for px in pixels.chunks_exact(2) {
                out.extend_from_slice(&[px[0], px[0], px[0], px[1]]);
            }
            (4, out)
        }
        _ => unreachable!(),
    };
    let image = ImageData::new(origin, height, width, n_channels, data);
    image.validate()?;
    Ok(image)
}

fn paeth(a: u8, b: u8, c: u8) -> u8 {
    let a = i32::from(a);
    let b = i32::from(b);
    let c = i32::from(c);
    let p = a + b - c;
    let pa = (p - a).abs();
    let pb = (p - b).abs();
    let pc = (p - c).abs();
    if pa <= pb && pa <= pc {
        a as u8
    } else if pb <= pc {
        b as u8
    } else {
        c as u8
    }
}

fn swap_rb(pixels: &[u8], channels: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(pixels.len());
    for px in pixels.chunks_exact(channels) {
        out.push(px[2]);
        out.push(px[1]);
        out.push(px[0]);
        out.extend_from_slice(&px[3..]);
    }
    out
}

/// Parse JPEG dimensions/channels from SOF markers (header only).
pub fn jpeg_dimensions(bytes: &[u8]) -> Result<(i32, i32, i32), ImageSchemaError> {
    if !bytes.starts_with(&[0xff, 0xd8]) {
        return Err(ImageSchemaError::Corrupt("missing JPEG SOI".to_string()));
    }
    let mut pos = 2;
    while pos + 4 <= bytes.len() {
        if bytes[pos] != 0xff {
            return Err(ImageSchemaError::Corrupt(format!(
                "expected JPEG marker at offset {pos}"
            )));
        }
        let marker = bytes[pos + 1];
        // Standalone markers without a length field.
        if marker == 0xd8 || (0xd0..=0xd9).contains(&marker) {
            pos += 2;
            continue;
        }
        let length = u16::from_be_bytes([bytes[pos + 2], bytes[pos + 3]]) as usize;
        if length < 2 || pos + 2 + length > bytes.len() {
            return Err(ImageSchemaError::Corrupt(
                "truncated JPEG segment".to_string(),
            ));
        }
        let segment = &bytes[pos + 4..pos + 2 + length];
        // SOF0..SOF15 except DHT(0xC4), JPG(0xC8), DAC(0xCC).
        if (0xc0..=0xcf).contains(&marker) && !matches!(marker, 0xc4 | 0xc8 | 0xcc) {
            if segment.len() < 6 {
                return Err(ImageSchemaError::Corrupt("short SOF segment".to_string()));
            }
            let height = i32::from(u16::from_be_bytes(segment[1..3].try_into().unwrap()));
            let width = i32::from(u16::from_be_bytes(segment[3..5].try_into().unwrap()));
            let channels = i32::from(segment[5]);
            return Ok((width, height, channels));
        }
        pos += 2 + length;
    }
    Err(ImageSchemaError::Corrupt(
        "no JPEG start-of-frame found".to_string(),
    ))
}

/// Read an image from encoded bytes the way Spark's image datasource does
/// for the formats this module supports (PNG and baseline JPEG).
pub fn read_image(origin: Option<String>, bytes: &[u8]) -> Result<ImageData, ImageSchemaError> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        return read_png(origin, bytes);
    }
    if bytes.starts_with(&[0xff, 0xd8]) {
        return decode_jpeg(origin, bytes);
    }
    Err(ImageSchemaError::UnsupportedFormat(
        "unrecognized image signature".to_string(),
    ))
}

// ---------------------------------------------------------------------------
// Baseline JPEG decoding (SOF0/SOF1, Huffman, sequential DCT)
// ---------------------------------------------------------------------------

const ZIGZAG: [usize; 64] = [
    0, 1, 8, 16, 9, 2, 3, 10, 17, 24, 32, 25, 18, 11, 4, 5, 12, 19, 26, 33, 40, 48, 41, 34, 27, 20,
    13, 6, 7, 14, 21, 28, 35, 42, 49, 56, 57, 50, 43, 36, 29, 22, 15, 23, 30, 37, 44, 51, 58, 59,
    52, 45, 38, 31, 39, 46, 53, 60, 61, 54, 47, 55, 62, 63,
];

#[derive(Clone, Default)]
struct HuffTable {
    // Canonical decode map: (code length, code) -> symbol.
    codes: std::collections::HashMap<(u8, u32), u8>,
    max_len: u8,
}

impl HuffTable {
    fn build(counts: &[u8; 16], symbols: &[u8]) -> Self {
        let mut codes = std::collections::HashMap::new();
        let mut code: u32 = 0;
        let mut idx = 0usize;
        let mut max_len = 0_u8;
        for len in 1..=16_u8 {
            for _ in 0..counts[(len - 1) as usize] {
                if idx < symbols.len() {
                    codes.insert((len, code), symbols[idx]);
                    idx += 1;
                    max_len = len;
                }
                code += 1;
            }
            code <<= 1;
        }
        Self { codes, max_len }
    }
}

enum EntropyItem {
    Byte(u8),
    Restart(u8),
}

struct BitReader {
    items: std::rc::Rc<Vec<EntropyItem>>,
    pos: usize,
    bit_buf: u32,
    bit_cnt: u32,
}

impl BitReader {
    fn new(items: std::rc::Rc<Vec<EntropyItem>>) -> Self {
        Self {
            items,
            pos: 0,
            bit_buf: 0,
            bit_cnt: 0,
        }
    }

    fn next_byte(&mut self) -> Result<u8, ImageSchemaError> {
        match self.items.get(self.pos) {
            Some(EntropyItem::Byte(b)) => {
                self.pos += 1;
                Ok(*b)
            }
            _ => Err(ImageSchemaError::Corrupt(
                "unexpected restart/end in entropy data".to_string(),
            )),
        }
    }

    fn bit(&mut self) -> Result<u32, ImageSchemaError> {
        if self.bit_cnt == 0 {
            self.bit_buf = u32::from(self.next_byte()?);
            self.bit_cnt = 8;
        }
        self.bit_cnt -= 1;
        Ok((self.bit_buf >> self.bit_cnt) & 1)
    }

    fn bits(&mut self, count: u32) -> Result<u32, ImageSchemaError> {
        let mut value = 0_u32;
        for _ in 0..count {
            value = (value << 1) | self.bit()?;
        }
        Ok(value)
    }

    fn receive_extend(&mut self, size: u32) -> Result<i32, ImageSchemaError> {
        if size == 0 {
            return Ok(0);
        }
        let value = self.bits(size)? as i32;
        // Sign extension: values with high bit clear are negative.
        let threshold = 1 << (size - 1);
        if value < threshold {
            Ok(value - ((1 << size) - 1))
        } else {
            Ok(value)
        }
    }

    fn decode(&mut self, table: &HuffTable) -> Result<u8, ImageSchemaError> {
        let mut code: u32 = 0;
        for len in 1..=table.max_len.max(1) {
            code = (code << 1) | self.bit()?;
            if let Some(symbol) = table.codes.get(&(len, code)) {
                return Ok(*symbol);
            }
        }
        Err(ImageSchemaError::Corrupt(
            "invalid Huffman code".to_string(),
        ))
    }

    /// Align to the next byte boundary and consume a restart marker.
    fn expect_restart(&mut self, expected: u8) -> Result<(), ImageSchemaError> {
        self.bit_cnt = 0;
        match self.items.get(self.pos) {
            Some(EntropyItem::Restart(n)) if *n == expected => {
                self.pos += 1;
                Ok(())
            }
            _ => Err(ImageSchemaError::Corrupt(format!(
                "expected restart marker RST{expected}"
            ))),
        }
    }
}

struct JpegComponent {
    id: u8,
    h: usize,
    v: usize,
    quant_table: usize,
    dc_table: usize,
    ac_table: usize,
    dc_pred: i32,
    plane: Vec<u8>,
    plane_w: usize,
    plane_h: usize,
}

fn idct_block(coeffs: &[f32; 64], out: &mut [u8; 64]) {
    // Direct float IDCT with precomputed cosines.
    let mut cos_table = [[0.0_f32; 8]; 8];
    for (u, row) in cos_table.iter_mut().enumerate() {
        for (x, slot) in row.iter_mut().enumerate() {
            *slot = (((2 * x + 1) as f32) * (u as f32) * std::f32::consts::PI / 16.0).cos();
        }
    }
    let cu = |u: usize| {
        if u == 0 {
            std::f32::consts::FRAC_1_SQRT_2
        } else {
            1.0
        }
    };
    for y in 0..8 {
        for x in 0..8 {
            let mut sum = 0.0_f32;
            for v in 0..8 {
                for u in 0..8 {
                    let coeff = coeffs[v * 8 + u];
                    if coeff != 0.0 {
                        sum += cu(u) * cu(v) * coeff * cos_table[u][x] * cos_table[v][y];
                    }
                }
            }
            let value = sum / 4.0 + 128.0;
            out[y * 8 + x] = value.round().clamp(0.0, 255.0) as u8;
        }
    }
}

fn decode_block(
    reader: &mut BitReader,
    dc_table: &HuffTable,
    ac_table: &HuffTable,
    component: &mut JpegComponent,
    quant: &[u16; 64],
    block_origin: (usize, usize),
) -> Result<(), ImageSchemaError> {
    let category = reader.decode(dc_table)? as u32;
    let diff = reader.receive_extend(category)?;
    component.dc_pred += diff;
    let mut coeffs = [0.0_f32; 64];
    coeffs[0] = (component.dc_pred * quant[0] as i32) as f32;
    let mut k = 1_usize;
    while k < 64 {
        let rs = reader.decode(ac_table)?;
        let run = (rs >> 4) as usize;
        let size = (rs & 0x0f) as u32;
        if size == 0 {
            if run == 15 {
                k += 16;
                continue;
            }
            break;
        }
        k += run;
        if k >= 64 {
            return Err(ImageSchemaError::Corrupt(
                "AC coefficient run overflow".to_string(),
            ));
        }
        let value = reader.receive_extend(size)?;
        let raster = ZIGZAG[k];
        coeffs[raster] = (value * quant[raster] as i32) as f32;
        k += 1;
    }
    let mut block = [0_u8; 64];
    idct_block(&coeffs, &mut block);
    let (bx, by) = block_origin;
    for y in 0..8 {
        for x in 0..8 {
            let px = bx + x;
            let py = by + y;
            if px < component.plane_w && py < component.plane_h {
                component.plane[py * component.plane_w + px] = block[y * 8 + x];
            }
        }
    }
    Ok(())
}

/// Decode a baseline sequential Huffman JPEG (SOF0/SOF1) the way
/// Spark/OpenCV presents it: grayscale as-is, color as BGR bytes.
pub fn decode_jpeg(origin: Option<String>, bytes: &[u8]) -> Result<ImageData, ImageSchemaError> {
    if !bytes.starts_with(&[0xff, 0xd8]) {
        return Err(ImageSchemaError::Corrupt("missing JPEG SOI".to_string()));
    }
    let mut quant_tables: std::collections::HashMap<usize, [u16; 64]> =
        std::collections::HashMap::new();
    let mut dc_tables: std::collections::HashMap<usize, HuffTable> =
        std::collections::HashMap::new();
    let mut ac_tables: std::collections::HashMap<usize, HuffTable> =
        std::collections::HashMap::new();
    let mut restart_interval: usize = 0;
    let mut sof: Option<(i32, i32, Vec<JpegComponent>)> = None;
    let mut pos = 2_usize;
    loop {
        if pos >= bytes.len() {
            return Err(ImageSchemaError::Corrupt(
                "truncated JPEG before SOS".to_string(),
            ));
        }
        if bytes[pos] != 0xff {
            return Err(ImageSchemaError::Corrupt(format!(
                "expected JPEG marker at offset {pos}"
            )));
        }
        while pos < bytes.len() && bytes[pos] == 0xff {
            pos += 1;
        }
        if pos >= bytes.len() {
            return Err(ImageSchemaError::Corrupt(
                "truncated JPEG marker".to_string(),
            ));
        }
        let marker = bytes[pos];
        pos += 1;
        match marker {
            0xd8 => continue,
            0xd9 => {
                return Err(ImageSchemaError::Corrupt(
                    "JPEG ended before start of scan".to_string(),
                ));
            }
            0x01 | 0xd0..=0xd7 => continue,
            _ => {}
        }
        if pos + 2 > bytes.len() {
            return Err(ImageSchemaError::Corrupt(
                "truncated JPEG segment".to_string(),
            ));
        }
        let length = u16::from_be_bytes([bytes[pos], bytes[pos + 1]]) as usize;
        if length < 2 || pos + length > bytes.len() {
            return Err(ImageSchemaError::Corrupt(
                "truncated JPEG segment".to_string(),
            ));
        }
        let segment = &bytes[pos + 2..pos + length];
        match marker {
            0xdb => {
                let mut off = 0;
                while off < segment.len() {
                    let precision = segment[off] >> 4;
                    let table_id = (segment[off] & 0x0f) as usize;
                    off += 1;
                    // DQT entries are stored in zigzag order; remap to
                    // raster order so dequantization can index by raster.
                    let mut table = [0_u16; 64];
                    if precision == 0 {
                        if off + 64 > segment.len() {
                            return Err(ImageSchemaError::Corrupt("short DQT".to_string()));
                        }
                        for (k, value) in segment[off..off + 64].iter().enumerate() {
                            table[ZIGZAG[k]] = u16::from(*value);
                        }
                        off += 64;
                    } else {
                        if off + 128 > segment.len() {
                            return Err(ImageSchemaError::Corrupt("short DQT".to_string()));
                        }
                        for k in 0..64 {
                            table[ZIGZAG[k]] = u16::from_be_bytes([
                                segment[off + 2 * k],
                                segment[off + 2 * k + 1],
                            ]);
                        }
                        off += 128;
                    }
                    quant_tables.insert(table_id, table);
                }
            }
            0xc4 => {
                let mut off = 0;
                while off < segment.len() {
                    let class = segment[off] >> 4;
                    let table_id = (segment[off] & 0x0f) as usize;
                    off += 1;
                    if off + 16 > segment.len() {
                        return Err(ImageSchemaError::Corrupt("short DHT".to_string()));
                    }
                    let counts: [u8; 16] = segment[off..off + 16].try_into().unwrap();
                    off += 16;
                    let total: usize = counts.iter().map(|c| *c as usize).sum();
                    if off + total > segment.len() {
                        return Err(ImageSchemaError::Corrupt("short DHT symbols".to_string()));
                    }
                    let table = HuffTable::build(&counts, &segment[off..off + total]);
                    off += total;
                    if class == 0 {
                        dc_tables.insert(table_id, table);
                    } else {
                        ac_tables.insert(table_id, table);
                    }
                }
            }
            0xdd => {
                if segment.len() >= 2 {
                    restart_interval = u16::from_be_bytes([segment[0], segment[1]]) as usize;
                }
            }
            0xc0 | 0xc1 => {
                if segment.len() < 6 {
                    return Err(ImageSchemaError::Corrupt("short SOF".to_string()));
                }
                let precision = segment[0];
                if precision != 8 {
                    return Err(ImageSchemaError::UnsupportedFormat(format!(
                        "JPEG sample precision {precision} (only 8-bit supported)"
                    )));
                }
                let height = i32::from(u16::from_be_bytes(segment[1..3].try_into().unwrap()));
                let width = i32::from(u16::from_be_bytes(segment[3..5].try_into().unwrap()));
                let count = segment[5] as usize;
                if segment.len() < 6 + count * 3 {
                    return Err(ImageSchemaError::Corrupt(
                        "short SOF components".to_string(),
                    ));
                }
                let mut comps = Vec::with_capacity(count);
                for i in 0..count {
                    let base = 6 + i * 3;
                    let sampling = segment[base + 1];
                    comps.push(JpegComponent {
                        id: segment[base],
                        h: (sampling >> 4) as usize,
                        v: (sampling & 0x0f) as usize,
                        quant_table: segment[base + 2] as usize,
                        dc_table: 0,
                        ac_table: 0,
                        dc_pred: 0,
                        plane: Vec::new(),
                        plane_w: 0,
                        plane_h: 0,
                    });
                }
                sof = Some((width, height, comps));
            }
            0xc2 | 0xc3 | 0xc5..=0xcf => {
                return Err(ImageSchemaError::UnsupportedFormat(format!(
                    "JPEG frame type 0x{marker:02x} (only baseline Huffman SOF0/SOF1 supported)"
                )));
            }
            0xda => {
                let Some((width, height, comps)) = sof.take() else {
                    return Err(ImageSchemaError::Corrupt("SOS before SOF".to_string()));
                };
                return decode_entropy(
                    bytes,
                    pos,
                    width,
                    height,
                    comps,
                    &quant_tables,
                    &dc_tables,
                    &ac_tables,
                    restart_interval,
                    origin,
                );
            }
            _ => {}
        }
        pos += length;
    }
}

fn decode_entropy(
    bytes: &[u8],
    pos: usize,
    width: i32,
    height: i32,
    mut components: Vec<JpegComponent>,
    quant_tables: &std::collections::HashMap<usize, [u16; 64]>,
    dc_tables: &std::collections::HashMap<usize, HuffTable>,
    ac_tables: &std::collections::HashMap<usize, HuffTable>,
    restart_interval: usize,
    origin: Option<String>,
) -> Result<ImageData, ImageSchemaError> {
    if pos + 2 > bytes.len() {
        return Err(ImageSchemaError::Corrupt("truncated SOS".to_string()));
    }
    let length = u16::from_be_bytes([bytes[pos], bytes[pos + 1]]) as usize;
    if length < 4 || pos + length > bytes.len() {
        return Err(ImageSchemaError::Corrupt(
            "truncated SOS segment".to_string(),
        ));
    }
    let sos = &bytes[pos + 2..pos + length];
    let scan_count = sos[0] as usize;
    if sos.len() < 1 + scan_count * 2 + 3 {
        return Err(ImageSchemaError::Corrupt("short SOS".to_string()));
    }
    for i in 0..scan_count {
        let id = sos[1 + i * 2];
        let tables = sos[2 + i * 2];
        if let Some(comp) = components.iter_mut().find(|c| c.id == id) {
            comp.dc_table = (tables >> 4) as usize;
            comp.ac_table = (tables & 0x0f) as usize;
        } else {
            return Err(ImageSchemaError::Corrupt(format!(
                "SOS component {id} not in frame"
            )));
        }
    }
    if scan_count != components.len() {
        return Err(ImageSchemaError::UnsupportedFormat(
            "multi-scan JPEG not supported by baseline decoder".to_string(),
        ));
    }
    let entropy_start = pos + length;
    // Collect entropy stream: unstuff FF00, split at restart/next markers.
    let mut items: Vec<EntropyItem> = Vec::new();
    let mut i = entropy_start;
    while i < bytes.len() {
        let byte = bytes[i];
        if byte == 0xff {
            if i + 1 >= bytes.len() {
                break;
            }
            let next = bytes[i + 1];
            if next == 0x00 {
                items.push(EntropyItem::Byte(0xff));
                i += 2;
                continue;
            }
            if (0xd0..=0xd7).contains(&next) {
                items.push(EntropyItem::Restart(next - 0xd0));
                i += 2;
                continue;
            }
            // Any other marker ends the entropy data.
            break;
        }
        items.push(EntropyItem::Byte(byte));
        i += 1;
    }

    let h_max = components.iter().map(|c| c.h).max().unwrap_or(1).max(1);
    let v_max = components.iter().map(|c| c.v).max().unwrap_or(1).max(1);
    let width_usize = width.max(0) as usize;
    let height_usize = height.max(0) as usize;
    for comp in &mut components {
        if comp.h == 0 || comp.v == 0 {
            return Err(ImageSchemaError::Corrupt(
                "zero sampling factor".to_string(),
            ));
        }
        comp.plane_w = ((width_usize * comp.h + h_max - 1) / h_max + 7) / 8 * 8;
        comp.plane_h = ((height_usize * comp.v + v_max - 1) / v_max + 7) / 8 * 8;
        comp.plane = vec![0_u8; comp.plane_w * comp.plane_h];
    }
    let mcus_x = (width_usize + h_max * 8 - 1) / (h_max * 8);
    let mcus_y = (height_usize + v_max * 8 - 1) / (v_max * 8);
    let mut reader = BitReader::new(std::rc::Rc::new(items));
    let mut mcu_index = 0_usize;
    let mut restart_counter = 0_u8;
    for mcu_y in 0..mcus_y {
        for mcu_x in 0..mcus_x {
            if restart_interval > 0 && mcu_index > 0 && mcu_index % restart_interval == 0 {
                reader.expect_restart(restart_counter)?;
                restart_counter = (restart_counter + 1) % 8;
                for comp in &mut components {
                    comp.dc_pred = 0;
                }
            }
            for comp in &mut components {
                let dc_table = dc_tables.get(&comp.dc_table).ok_or_else(|| {
                    ImageSchemaError::Corrupt(format!("missing DC Huffman table {}", comp.dc_table))
                })?;
                let ac_table = ac_tables.get(&comp.ac_table).ok_or_else(|| {
                    ImageSchemaError::Corrupt(format!("missing AC Huffman table {}", comp.ac_table))
                })?;
                let quant = quant_tables.get(&comp.quant_table).ok_or_else(|| {
                    ImageSchemaError::Corrupt(format!("missing quant table {}", comp.quant_table))
                })?;
                for vy in 0..comp.v {
                    for hx in 0..comp.h {
                        let bx = (mcu_x * comp.h + hx) * 8;
                        let by = (mcu_y * comp.v + vy) * 8;
                        decode_block(&mut reader, dc_table, ac_table, comp, quant, (bx, by))?;
                    }
                }
            }
            mcu_index += 1;
        }
    }

    let sample = |comp: &JpegComponent, x: usize, y: usize| -> u8 {
        let cx = (x * comp.h / h_max).min(comp.plane_w.saturating_sub(1));
        let cy = (y * comp.v / v_max).min(comp.plane_h.saturating_sub(1));
        comp.plane[cy * comp.plane_w + cx]
    };
    let (n_channels, data) = match components.len() {
        1 => {
            let comp = &components[0];
            let mut data = Vec::with_capacity(width_usize * height_usize);
            for y in 0..height_usize {
                for x in 0..width_usize {
                    data.push(sample(comp, x, y));
                }
            }
            (1, data)
        }
        3 => {
            let mut data = Vec::with_capacity(width_usize * height_usize * 3);
            for y in 0..height_usize {
                for x in 0..width_usize {
                    let yy = f32::from(sample(&components[0], x, y));
                    let cb = f32::from(sample(&components[1], x, y)) - 128.0;
                    let cr = f32::from(sample(&components[2], x, y)) - 128.0;
                    let r = yy + 1.402 * cr;
                    let g = yy - 0.344136 * cb - 0.714136 * cr;
                    let b = yy + 1.772 * cb;
                    let (r, g, b) = (
                        r.round().clamp(0.0, 255.0) as u8,
                        g.round().clamp(0.0, 255.0) as u8,
                        b.round().clamp(0.0, 255.0) as u8,
                    );
                    // OpenCV/Spark order: BGR.
                    data.extend_from_slice(&[b, g, r]);
                }
            }
            (3, data)
        }
        other => {
            return Err(ImageSchemaError::UnsupportedFormat(format!(
                "JPEG with {other} components (only grayscale and YCbCr supported)"
            )));
        }
    };
    let image = ImageData::new(origin, height, width, n_channels, data);
    image.validate()?;
    Ok(image)
}
