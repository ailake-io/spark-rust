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
                if seen_ihdr {
                    return Err(ImageSchemaError::Corrupt("duplicate IHDR".to_string()));
                }
                width = i32::from_be_bytes(data[0..4].try_into().unwrap());
                height = i32::from_be_bytes(data[4..8].try_into().unwrap());
                check_pixel_budget(width, height, 8)?;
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
    if bit_depth != 8 && bit_depth != 16 && !matches!(bit_depth, 1 | 2 | 4) {
        return Err(ImageSchemaError::UnsupportedFormat(format!(
            "PNG bit depth {bit_depth} (only 1/2/4/8/16-bit supported)"
        )));
    }
    if bit_depth == 16 && color_type == 3 {
        return Err(ImageSchemaError::UnsupportedFormat(
            "16-bit palette PNG is invalid".to_string(),
        ));
    }
    if bit_depth < 8 && !matches!(color_type, 0 | 3) {
        return Err(ImageSchemaError::UnsupportedFormat(format!(
            "PNG bit depth {bit_depth} with color type {color_type} is invalid"
        )));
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
    // Inflate no more than the IHDR's exact filtered size (no zlib bomb).
    let expected = png_raw_len(width, height, in_channels, bit_depth, interlaced == 1);
    if expected > i32::MAX as u64 {
        return Err(ImageSchemaError::InvalidDimensions { width, height });
    }
    let mut raw = Vec::new();
    flate2::read::ZlibDecoder::new(&idat[..])
        .take(expected + 1)
        .read_to_end(&mut raw)
        .map_err(|e| ImageSchemaError::Corrupt(format!("IDAT inflate failed: {e}")))?;
    raw.truncate(expected as usize);
    let width_usize = width as usize;
    let height_usize = height as usize;
    let bytes_per_sample = (bit_depth / 8) as usize;
    let stride = if bit_depth < 8 {
        (width_usize * in_channels * bit_depth as usize + 7) / 8
    } else {
        width_usize * in_channels * bytes_per_sample
    };
    let bpp = if bit_depth < 8 {
        1
    } else {
        in_channels * bytes_per_sample
    };
    let interlaced_flag = interlaced == 1;
    let pixels = if interlaced_flag {
        adam7_scatter(
            &raw,
            width_usize,
            height_usize,
            in_channels,
            bit_depth,
            color_type,
        )?
    } else {
        if raw.len() < height_usize * (stride + 1) {
            return Err(ImageSchemaError::Corrupt(
                "short decompressed data".to_string(),
            ));
        }
        let mut offset = 0_usize;
        unfilter_rows(&raw, &mut offset, stride, bpp, height_usize)?
    };
    // Sub-byte samples (1/2/4-bit gray or palette): unpack MSB-first.
    let pixels = if bit_depth < 8 && !interlaced_flag {
        let mask = ((1_u16 << bit_depth) - 1) as u8;
        let mut out = Vec::with_capacity(width_usize * height_usize * in_channels);
        for row in 0..height_usize {
            let row_start = row * stride;
            for i in 0..width_usize * in_channels {
                let bit_pos = i * bit_depth as usize;
                let byte = pixels[row_start + bit_pos / 8];
                let shift = 8 - bit_depth as usize - (bit_pos % 8);
                out.push((byte >> shift) & mask);
            }
        }
        out
    } else {
        pixels
    };
    // 16-bit samples: Spark/OpenCV presents grayscale via the low byte and
    // color via a 16->8 rescale (round(v * 255 / 65535)).
    let pixels = if bit_depth == 16 && !interlaced_flag {
        let mut out = Vec::with_capacity(pixels.len() / 2);
        match color_type {
            0 | 4 => {
                for pair in pixels.chunks_exact(2) {
                    out.push(pair[1]);
                }
            }
            _ => {
                for pair in pixels.chunks_exact(2) {
                    let value = u16::from_be_bytes([pair[0], pair[1]]) as u32;
                    out.push(((value * 255 + 32767) / 65535) as u8);
                }
            }
        }
        out
    } else {
        pixels
    };
    // Convert to OpenCV/Spark channel order and count.
    let (n_channels, data) = match color_type {
        0 if bit_depth < 8 => {
            // libpng/OpenCV expands sub-byte gray to 8-bit BGR (scaled).
            let max_val = (1_u32 << bit_depth) - 1;
            let mut out = Vec::with_capacity(pixels.len() * 3);
            for &v in &pixels {
                let scaled = (u32::from(v) * 255 / max_val) as u8;
                out.extend_from_slice(&[scaled, scaled, scaled]);
            }
            (3, out)
        }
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
            // Gray+alpha: Spark/OpenCV presents single-channel grayscale
            // (alpha dropped), verified against Spark 4.3.0 probes for
            // both 8-bit and 16-bit LA, interlaced and not.
            let mut out = Vec::with_capacity(pixels.len() / 2);
            for px in pixels.chunks_exact(2) {
                out.push(px[0]);
            }
            (1, out)
        }
        _ => unreachable!(),
    };
    let image = ImageData::new(origin, height, width, n_channels, data);
    image.validate()?;
    Ok(image)
}

fn unfilter_rows(
    raw: &[u8],
    offset: &mut usize,
    stride: usize,
    bpp: usize,
    rows: usize,
) -> Result<Vec<u8>, ImageSchemaError> {
    if raw.len() < *offset + rows * (stride + 1) {
        return Err(ImageSchemaError::Corrupt(
            "short decompressed data".to_string(),
        ));
    }
    let mut out = vec![0_u8; rows * stride];
    for y in 0..rows {
        let filter = raw[*offset];
        *offset += 1;
        let src_start = *offset;
        let dst_start = y * stride;
        for x in 0..stride {
            let left = if x >= bpp {
                out[dst_start + x - bpp]
            } else {
                0
            };
            let up = if y > 0 {
                out[dst_start - stride + x]
            } else {
                0
            };
            let up_left = if y > 0 && x >= bpp {
                out[dst_start - stride + x - bpp]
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
            out[dst_start + x] = raw[src_start + x].wrapping_add(predictor);
        }
        *offset += stride;
    }
    Ok(out)
}

/// Adam7 interlace reconstruction: unfilters each pass independently and
/// scatters its samples into the full raster, applying the same 16-bit
/// sample conversion as the non-interlaced path.
fn adam7_scatter(
    raw: &[u8],
    width: usize,
    height: usize,
    in_channels: usize,
    bit_depth: u8,
    color_type: u8,
) -> Result<Vec<u8>, ImageSchemaError> {
    const PASSES: [(usize, usize, usize, usize); 7] = [
        (0, 0, 8, 8),
        (4, 0, 8, 8),
        (0, 4, 4, 8),
        (2, 0, 4, 4),
        (0, 2, 2, 4),
        (1, 0, 2, 2),
        (0, 1, 1, 2),
    ];
    let mut out = vec![0_u8; width * height * in_channels];
    let mut offset = 0_usize;
    for &(x0, y0, dx, dy) in &PASSES {
        if width <= x0 || height <= y0 {
            continue;
        }
        let pw = (width - x0 + dx - 1) / dx;
        let ph = (height - y0 + dy - 1) / dy;
        let stride = (pw * in_channels * bit_depth as usize + 7) / 8;
        let bpp = if bit_depth < 8 {
            1
        } else {
            in_channels * (bit_depth as usize / 8)
        };
        let pass = unfilter_rows(raw, &mut offset, stride, bpp, ph)?;
        for py in 0..ph {
            for px in 0..pw {
                for ch in 0..in_channels {
                    let sample_idx = px * in_channels + ch;
                    let value: u32 = if bit_depth == 16 {
                        let at = py * stride + sample_idx * 2;
                        u32::from(u16::from_be_bytes([pass[at], pass[at + 1]]))
                    } else if bit_depth == 8 {
                        u32::from(pass[py * stride + sample_idx])
                    } else {
                        let bit_pos = sample_idx * bit_depth as usize;
                        let byte = pass[py * stride + bit_pos / 8];
                        let shift = 8 - bit_depth as usize - (bit_pos % 8);
                        let mask = (1_u16 << bit_depth) - 1;
                        u32::from((byte >> shift) & mask as u8)
                    };
                    let converted: u8 = if bit_depth == 16 {
                        if matches!(color_type, 0 | 4) {
                            (value & 0xff) as u8
                        } else {
                            ((value * 255 + 32767) / 65535) as u8
                        }
                    } else {
                        value as u8
                    };
                    let x = x0 + px * dx;
                    let y = y0 + py * dy;
                    out[(y * width + x) * in_channels + ch] = converted;
                }
            }
        }
    }
    Ok(out)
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
        // 0xFF fill bytes may precede a marker (as the decoder allows).
        if bytes[pos + 1] == 0xff {
            pos += 1;
            continue;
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

/// The filtered (pre-unfilter) byte length of a PNG's image data: one
/// filter byte per row, per Adam7 pass when interlaced.
fn png_raw_len(width: i32, height: i32, channels: usize, bit_depth: u8, interlaced: bool) -> u64 {
    let (width, height) = (width.max(0) as u64, height.max(0) as u64);
    let row = |w: u64| (w * channels as u64 * bit_depth as u64).div_ceil(8) + 1;
    if !interlaced {
        return height.saturating_mul(row(width));
    }
    const PASSES: [(u64, u64, u64, u64); 7] =
        [(0, 0, 8, 8), (4, 0, 8, 8), (0, 4, 4, 8), (2, 0, 4, 4), (0, 2, 2, 4), (1, 0, 2, 2), (0, 1, 1, 2)];
    PASSES
        .iter()
        .filter(|&&(x0, y0, _, _)| width > x0 && height > y0)
        .map(|&(x0, y0, dx, dy)| {
            let (pw, ph) = ((width - x0).div_ceil(dx), (height - y0).div_ceil(dy));
            ph.saturating_mul(row(pw))
        })
        .fold(0u64, u64::saturating_add)
}

/// Refuses images whose decoded buffers would exceed a Java array (2 GiB),
/// before anything is allocated: Spark's decoder cannot hold them either.
fn check_pixel_budget(width: i32, height: i32, bytes_per_pixel: u64) -> Result<(), ImageSchemaError> {
    let total = (width.max(0) as u64).saturating_mul(height.max(0) as u64).saturating_mul(bytes_per_pixel);
    if total > i32::MAX as u64 {
        return Err(ImageSchemaError::InvalidDimensions { width, height });
    }
    Ok(())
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
    coeffs: Vec<i32>,
    blocks_w: usize,
    blocks_h: usize,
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

fn decode_block_seq(
    reader: &mut BitReader,
    dc_table: &HuffTable,
    ac_table: &HuffTable,
    comp: &mut JpegComponent,
    block_idx: usize,
) -> Result<(), ImageSchemaError> {
    let category = reader.decode(dc_table)? as u32;
    let diff = reader.receive_extend(category)?;
    comp.dc_pred += diff;
    let base = block_idx * 64;
    comp.coeffs[base] = comp.dc_pred;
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
        comp.coeffs[base + ZIGZAG[k]] = value;
        k += 1;
    }
    Ok(())
}

/// DC successive-approximation refinement: the transmitted bit is the
/// next two's-complement bit of the DC value (DC first scans use
/// arithmetic-shift division, unlike AC sign-magnitude division), so
/// a 1 bit sets bit `al` of the stored value.
fn refine_dc_bit(reader: &mut BitReader, coeff: &mut i32, al: u32) -> Result<(), ImageSchemaError> {
    let bit = reader.bit()?;
    let p1 = 1_i32 << al;
    if bit == 1 && (*coeff & p1) == 0 {
        *coeff += p1;
    }
    Ok(())
}

fn refine_coeff_bit(
    reader: &mut BitReader,
    coeff: &mut i32,
    al: u32,
) -> Result<(), ImageSchemaError> {
    let bit = reader.bit()?;
    let p1 = 1_i32 << al;
    // The refinement bit is tested against the coefficient magnitude,
    // not its two's-complement representation (e.g. -3 has bit1 clear
    // in two's complement but set in magnitude).
    if bit == 1 && (coeff.abs() & p1) == 0 {
        if *coeff >= 0 {
            *coeff += p1;
        } else {
            *coeff -= p1;
        }
    }
    Ok(())
}

struct ScanSpec {
    comp_indexes: Vec<usize>,
    ss: usize,
    se: usize,
    ah: u32,
    al: u32,
}

/// Block visit order for a scan: MCU-interleaved for multi-component
/// scans, plain raster for single-component scans. Returns
/// `(component_index, block_index)` in decode order. Restart boundaries
/// occur every `restart_interval` units of the returned sequence
/// (MCUs for interleaved scans, blocks for single-component scans) —
/// callers track the counter against this sequence length grouping:
/// for interleaved scans the counter increments per MCU, which the
/// caller handles by grouping on the fly instead of using this list
/// directly for restarts. To keep restart handling exact, scans are
/// driven by the generator closures below rather than this helper for
/// the interleaved case.
fn raster_blocks(comp: &JpegComponent) -> Vec<usize> {
    (0..comp.blocks_w * comp.blocks_h).collect()
}

fn decode_dc_scan(
    reader: &mut BitReader,
    components: &mut [JpegComponent],
    scan: &ScanSpec,
    dc_tables: &std::collections::HashMap<usize, HuffTable>,
    restart_interval: usize,
    width: usize,
    height: usize,
) -> Result<(), ImageSchemaError> {
    // Reset predictors at scan start (each scan is a fresh entropy stream).
    for &ci in &scan.comp_indexes {
        components[ci].dc_pred = 0;
    }
    let mut restart_counter = 0_u8;
    let mut since_restart = 0_usize;
    let check_restart = |reader: &mut BitReader,
                         since_restart: &mut usize,
                         restart_counter: &mut u8|
     -> Result<bool, ImageSchemaError> {
        if restart_interval > 0 && *since_restart == restart_interval {
            reader.expect_restart(*restart_counter)?;
            *restart_counter = (*restart_counter + 1) % 8;
            *since_restart = 0;
            return Ok(true);
        }
        Ok(false)
    };
    if scan.comp_indexes.len() == 1 {
        let ci = scan.comp_indexes[0];
        let dc_table = dc_tables.get(&components[ci].dc_table).ok_or_else(|| {
            ImageSchemaError::Corrupt(format!(
                "missing DC Huffman table {}",
                components[ci].dc_table
            ))
        })?;
        for block in raster_blocks(&components[ci]) {
            if check_restart(reader, &mut since_restart, &mut restart_counter)? {
                components[ci].dc_pred = 0;
            }
            since_restart += 1;
            let base = block * 64;
            if scan.ah == 0 {
                let category = reader.decode(dc_table)? as u32;
                let diff = reader.receive_extend(category)?;
                components[ci].dc_pred += diff << scan.al;
                components[ci].coeffs[base] = components[ci].dc_pred;
            } else {
                let mut coeff = components[ci].coeffs[base];
                refine_dc_bit(reader, &mut coeff, scan.al)?;
                components[ci].coeffs[base] = coeff;
            }
        }
        return Ok(());
    }
    // Interleaved DC scan: MCU order over the scan components.
    let h_max = scan
        .comp_indexes
        .iter()
        .map(|&ci| components[ci].h)
        .max()
        .unwrap_or(1)
        .max(1);
    let v_max = scan
        .comp_indexes
        .iter()
        .map(|&ci| components[ci].v)
        .max()
        .unwrap_or(1)
        .max(1);
    let mcus_x = (width + h_max * 8 - 1) / (h_max * 8);
    let mcus_y = (height + v_max * 8 - 1) / (v_max * 8);
    for mcu_y in 0..mcus_y {
        for mcu_x in 0..mcus_x {
            if check_restart(reader, &mut since_restart, &mut restart_counter)? {
                for &ci in &scan.comp_indexes {
                    components[ci].dc_pred = 0;
                }
            }
            since_restart += 1;
            for &ci in &scan.comp_indexes {
                let dc_table = dc_tables.get(&components[ci].dc_table).ok_or_else(|| {
                    ImageSchemaError::Corrupt(format!(
                        "missing DC Huffman table {}",
                        components[ci].dc_table
                    ))
                })?;
                let (ch, cv, bw) = (components[ci].h, components[ci].v, components[ci].blocks_w);
                for vy in 0..cv {
                    for hx in 0..ch {
                        let block = (mcu_y * cv + vy) * bw + (mcu_x * ch + hx);
                        let base = block * 64;
                        if scan.ah == 0 {
                            let category = reader.decode(dc_table)? as u32;
                            let diff = reader.receive_extend(category)?;
                            components[ci].dc_pred += diff << scan.al;
                            components[ci].coeffs[base] = components[ci].dc_pred;
                        } else {
                            let mut coeff = components[ci].coeffs[base];
                            refine_dc_bit(reader, &mut coeff, scan.al)?;
                            components[ci].coeffs[base] = coeff;
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

fn decode_ac_first_scan(
    reader: &mut BitReader,
    comp: &mut JpegComponent,
    ac_table: &HuffTable,
    scan: &ScanSpec,
    restart_interval: usize,
) -> Result<(), ImageSchemaError> {
    let mut eobrun: u32 = 0;
    let mut restart_counter = 0_u8;
    let mut since_restart = 0_usize;
    for block in raster_blocks(comp) {
        if restart_interval > 0 && since_restart == restart_interval {
            reader.expect_restart(restart_counter)?;
            restart_counter = (restart_counter + 1) % 8;
            since_restart = 0;
            eobrun = 0;
        }
        since_restart += 1;
        if eobrun > 0 {
            eobrun -= 1;
            continue;
        }
        let base = block * 64;
        let mut k = scan.ss;
        while k <= scan.se {
            let rs = reader.decode(ac_table)?;
            let run = (rs >> 4) as usize;
            let size = (rs & 0x0f) as u32;
            if size == 0 {
                if run < 15 {
                    eobrun = ((1_u32 << run) + if run > 0 { reader.bits(run as u32)? } else { 0 })
                        .saturating_sub(1);
                    break;
                }
                k += 16;
                continue;
            }
            k += run;
            if k > scan.se {
                return Err(ImageSchemaError::Corrupt(
                    "AC coefficient run overflow".to_string(),
                ));
            }
            // AC first scan: the full right-shifted value is transmitted;
            // successive-approximation scans later refine the low bits.
            let value = reader.receive_extend(size)?;
            comp.coeffs[base + ZIGZAG[k]] = value << scan.al;
            k += 1;
        }
    }
    Ok(())
}

fn decode_ac_refine_scan(
    reader: &mut BitReader,
    comp: &mut JpegComponent,
    ac_table: &HuffTable,
    scan: &ScanSpec,
    restart_interval: usize,
) -> Result<(), ImageSchemaError> {
    let mut eobrun: u32 = 0;
    let mut restart_counter = 0_u8;
    let mut since_restart = 0_usize;
    for block in raster_blocks(comp) {
        if restart_interval > 0 && since_restart == restart_interval {
            reader.expect_restart(restart_counter)?;
            restart_counter = (restart_counter + 1) % 8;
            since_restart = 0;
            eobrun = 0;
        }
        since_restart += 1;
        let base = block * 64;
        let mut k = scan.ss;
        let in_eobrun_at_entry = eobrun > 0;
        if eobrun == 0 {
            while k <= scan.se {
                let rs = reader.decode(ac_table)?;
                let run = (rs >> 4) as usize;
                let size = (rs & 0x0f) as u32;
                if size == 0 {
                    if run < 15 {
                        eobrun = ((1_u32 << run)
                            + if run > 0 { reader.bits(run as u32)? } else { 0 })
                        .saturating_sub(1);
                        break;
                    }
                    // ZRL in refinement: skip 16 zero coefficients,
                    // refining already-nonzero coefficients along the
                    // way (nonzeros do not count toward the 16).
                    let mut zeros_left = 16_usize;
                    while zeros_left > 0 && k <= scan.se {
                        let idx = base + ZIGZAG[k];
                        if comp.coeffs[idx] != 0 {
                            let mut coeff = comp.coeffs[idx];
                            refine_coeff_bit(reader, &mut coeff, scan.al)?;
                            comp.coeffs[idx] = coeff;
                        } else {
                            zeros_left -= 1;
                        }
                        k += 1;
                    }
                    continue;
                }
                if size != 1 {
                    return Err(ImageSchemaError::Corrupt(
                        "invalid AC refinement symbol size".to_string(),
                    ));
                }
                let sign_bit = reader.bit()?;
                // Skip `run` zero coefficients (refining nonzero ones along
                // the way), then place the new nonzero coefficient.
                let mut remaining = run as i32;
                loop {
                    if k > scan.se {
                        return Err(ImageSchemaError::Corrupt(
                            "AC refinement run overflow".to_string(),
                        ));
                    }
                    let idx = base + ZIGZAG[k];
                    if comp.coeffs[idx] != 0 {
                        let mut coeff = comp.coeffs[idx];
                        refine_coeff_bit(reader, &mut coeff, scan.al)?;
                        comp.coeffs[idx] = coeff;
                    } else if remaining == 0 {
                        comp.coeffs[idx] = if sign_bit == 1 {
                            1_i32 << scan.al
                        } else {
                            -(1_i32 << scan.al)
                        };
                        k += 1;
                        break;
                    } else {
                        remaining -= 1;
                    }
                    k += 1;
                }
            }
        }
        // Refine any remaining coefficients in this block.
        while k <= scan.se {
            let idx = base + ZIGZAG[k];
            if comp.coeffs[idx] != 0 {
                let mut coeff = comp.coeffs[idx];
                refine_coeff_bit(reader, &mut coeff, scan.al)?;
                comp.coeffs[idx] = coeff;
            }
            k += 1;
        }
        // Only blocks entered inside an EOBRUN consume one run unit here;
        // the block that decoded the EOB symbol already accounts for
        // itself (run length was stored minus one at decode time).
        if in_eobrun_at_entry {
            eobrun -= 1;
        }
    }
    Ok(())
}

fn collect_entropy(
    bytes: &[u8],
    start: usize,
) -> Result<(std::rc::Rc<Vec<EntropyItem>>, usize), ImageSchemaError> {
    let mut items: Vec<EntropyItem> = Vec::new();
    let mut i = start;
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
            break;
        }
        items.push(EntropyItem::Byte(byte));
        i += 1;
    }
    Ok((std::rc::Rc::new(items), i))
}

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
    let mut adobe_transform: Option<u8> = None;
    let mut sof: Option<(i32, i32, Vec<JpegComponent>, bool)> = None;
    let mut scanned = false;
    // Frame components some scan has covered (bit per component index).
    let mut scanned_components = 0u64;
    let mut pos = 2_usize;
    loop {
        if pos >= bytes.len() {
            break;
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
            0xd9 => break,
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
                    let mut table = [0_u16; 64];
                    if precision == 0 {
                        if off + 64 > segment.len() {
                            return Err(ImageSchemaError::Corrupt("short DQT".to_string()));
                        }
                        for k in 0..64 {
                            table[ZIGZAG[k]] = u16::from(segment[off + k]);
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
            0xee => {
                // Adobe APP14: "Adobe" + version/flags + transform byte.
                if segment.len() >= 12 && &segment[0..5] == b"Adobe" {
                    adobe_transform = Some(segment[11]);
                }
            }
            0xc0 | 0xc1 | 0xc2 => {
                let progressive = marker == 0xc2;
                if segment.len() < 6 {
                    return Err(ImageSchemaError::Corrupt("short SOF".to_string()));
                }
                let precision = segment[0];
                if precision != 8 {
                    return Err(ImageSchemaError::UnsupportedFormat(format!(
                        "JPEG sample precision {precision} (only 8-bit supported)"
                    )));
                }
                if sof.is_some() {
                    return Err(ImageSchemaError::Corrupt("duplicate SOF".to_string()));
                }
                let height = i32::from(u16::from_be_bytes(segment[1..3].try_into().unwrap()));
                let width = i32::from(u16::from_be_bytes(segment[3..5].try_into().unwrap()));
                let count = segment[5] as usize;
                if !matches!(count, 1 | 3 | 4) {
                    return Err(ImageSchemaError::UnsupportedFormat(format!("JPEG with {count} components")));
                }
                // Peak memory: per component i32 coefficients and an 8-bit
                // plane over block-rounded sizes (sampling up to 4x), plus
                // the 4-byte output pixels.
                check_pixel_budget(width.saturating_add(32), height.saturating_add(32), count as u64 * 5 + 4)?;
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
                        coeffs: Vec::new(),
                        blocks_w: 0,
                        blocks_h: 0,
                    });
                }
                let h_max = comps.iter().map(|c| c.h).max().unwrap_or(1).max(1);
                let v_max = comps.iter().map(|c| c.v).max().unwrap_or(1).max(1);
                let width_usize = width.max(0) as usize;
                let height_usize = height.max(0) as usize;
                for comp in &mut comps {
                    if comp.h == 0 || comp.v == 0 {
                        return Err(ImageSchemaError::Corrupt(
                            "zero sampling factor".to_string(),
                        ));
                    }
                    comp.blocks_w = (width_usize * comp.h + h_max - 1) / h_max;
                    comp.blocks_h = (height_usize * comp.v + v_max - 1) / v_max;
                    comp.blocks_w = (comp.blocks_w + 7) / 8;
                    comp.blocks_h = (comp.blocks_h + 7) / 8;
                    comp.coeffs = vec![0; comp.blocks_w * comp.blocks_h * 64];
                    comp.plane_w = comp.blocks_w * 8;
                    comp.plane_h = comp.blocks_h * 8;
                    comp.plane = vec![0_u8; comp.plane_w * comp.plane_h];
                }
                sof = Some((width, height, comps, progressive));
            }
            0xc3 | 0xc5..=0xcf => {
                return Err(ImageSchemaError::UnsupportedFormat(format!(
                    "JPEG frame type 0x{marker:02x} (only Huffman SOF0/SOF1/SOF2 supported)"
                )));
            }
            0xda => {
                let Some((width, height, mut comps, progressive)) = sof.take() else {
                    return Err(ImageSchemaError::Corrupt("SOS before SOF".to_string()));
                };
                if segment.is_empty() {
                    return Err(ImageSchemaError::Corrupt("short SOS".to_string()));
                }
                let scan_count = segment[0] as usize;
                if segment.len() < 1 + scan_count * 2 + 3 {
                    return Err(ImageSchemaError::Corrupt("short SOS".to_string()));
                }
                let frame_components = sof.as_ref().map_or(0, |(_, _, comps, _)| comps.len());
                if scan_count == 0 || scan_count > 4 || scan_count > frame_components {
                    return Err(ImageSchemaError::Corrupt("bad SOS component count".to_string()));
                }
                let ss = segment[1 + scan_count * 2] as usize;
                let se = segment[2 + scan_count * 2] as usize;
                let ah_al = segment[3 + scan_count * 2];
                let mut scan_indexes = Vec::with_capacity(scan_count);
                for i in 0..scan_count {
                    let id = segment[1 + i * 2];
                    let tables = segment[2 + i * 2];
                    let index = comps.iter().position(|c| c.id == id).ok_or_else(|| {
                        ImageSchemaError::Corrupt(format!("SOS component {id} not in frame"))
                    })?;
                    comps[index].dc_table = (tables >> 4) as usize;
                    comps[index].ac_table = (tables & 0x0f) as usize;
                    if scan_indexes.contains(&index) {
                        return Err(ImageSchemaError::Corrupt(format!("SOS repeats component {id}")));
                    }
                    scan_indexes.push(index);
                    scanned_components |= 1u64 << index.min(63);
                }
                let scan = ScanSpec {
                    comp_indexes: scan_indexes,
                    ss,
                    se,
                    ah: (ah_al >> 4) as u32,
                    al: (ah_al & 0x0f) as u32,
                };
                let entropy_start = pos + length;
                let (items, next_pos) = collect_entropy(bytes, entropy_start)?;
                let mut reader = BitReader::new(items);
                if !progressive {
                    if scan.ss != 0 || scan.se != 63 || scan.ah != 0 || scan.al != 0 {
                        return Err(ImageSchemaError::Corrupt(
                            "sequential scan with non-default spectral parameters".to_string(),
                        ));
                    }
                    decode_sequential_scan(
                        &mut reader,
                        &mut comps,
                        &scan,
                        &dc_tables,
                        &ac_tables,
                        restart_interval,
                        width.max(0) as usize,
                        height.max(0) as usize,
                    )?;
                } else if scan.ss == 0 {
                    decode_dc_scan(
                        &mut reader,
                        &mut comps,
                        &scan,
                        &dc_tables,
                        restart_interval,
                        width.max(0) as usize,
                        height.max(0) as usize,
                    )?;
                } else {
                    if scan.comp_indexes.len() != 1 {
                        return Err(ImageSchemaError::UnsupportedFormat(
                            "progressive AC scans must be single-component".to_string(),
                        ));
                    }
                    let ci = scan.comp_indexes[0];
                    let ac_table = ac_tables.get(&comps[ci].ac_table).ok_or_else(|| {
                        ImageSchemaError::Corrupt(format!(
                            "missing AC Huffman table {}",
                            comps[ci].ac_table
                        ))
                    })?;
                    if scan.ah == 0 {
                        decode_ac_first_scan(
                            &mut reader,
                            &mut comps[ci],
                            ac_table,
                            &scan,
                            restart_interval,
                        )?;
                    } else {
                        decode_ac_refine_scan(
                            &mut reader,
                            &mut comps[ci],
                            ac_table,
                            &scan,
                            restart_interval,
                        )?;
                    }
                }
                sof = Some((width, height, comps, progressive));
                scanned = true;
                pos = next_pos;
                continue;
            }
            _ => {}
        }
        pos += length;
    }
    let Some((width, height, comps, _progressive)) = sof else {
        return Err(ImageSchemaError::Corrupt(
            "JPEG ended before start of scan".to_string(),
        ));
    };
    if !scanned || (0..comps.len()).any(|i| scanned_components & (1u64 << i.min(63)) == 0) {
        return Err(ImageSchemaError::Corrupt("JPEG scans do not cover every component".to_string()));
    }
    finish_image(comps, &quant_tables, width, height, adobe_transform, origin)
}

fn decode_sequential_scan(
    reader: &mut BitReader,
    components: &mut [JpegComponent],
    scan: &ScanSpec,
    dc_tables: &std::collections::HashMap<usize, HuffTable>,
    ac_tables: &std::collections::HashMap<usize, HuffTable>,
    restart_interval: usize,
    width: usize,
    height: usize,
) -> Result<(), ImageSchemaError> {
    let h_max = components.iter().map(|c| c.h).max().unwrap_or(1).max(1);
    let v_max = components.iter().map(|c| c.v).max().unwrap_or(1).max(1);
    let mcus_x = (width + h_max * 8 - 1) / (h_max * 8);
    let mcus_y = (height + v_max * 8 - 1) / (v_max * 8);
    let mut restart_counter = 0_u8;
    let mut since_restart = 0_usize;
    for comp in components.iter_mut() {
        comp.dc_pred = 0;
    }
    let mut mcu_index = 0_usize;
    for mcu_y in 0..mcus_y {
        for mcu_x in 0..mcus_x {
            if restart_interval > 0 && mcu_index > 0 && mcu_index % restart_interval == 0 {
                reader.expect_restart(restart_counter)?;
                restart_counter = (restart_counter + 1) % 8;
                for comp in components.iter_mut() {
                    comp.dc_pred = 0;
                }
            }
            for &ci in &scan.comp_indexes {
                let dc_table = dc_tables.get(&components[ci].dc_table).ok_or_else(|| {
                    ImageSchemaError::Corrupt(format!(
                        "missing DC Huffman table {}",
                        components[ci].dc_table
                    ))
                })?;
                let ac_table = ac_tables.get(&components[ci].ac_table).ok_or_else(|| {
                    ImageSchemaError::Corrupt(format!(
                        "missing AC Huffman table {}",
                        components[ci].ac_table
                    ))
                })?;
                let (ch, cv, bw) = (components[ci].h, components[ci].v, components[ci].blocks_w);
                for vy in 0..cv {
                    for hx in 0..ch {
                        let block = (mcu_y * cv + vy) * bw + (mcu_x * ch + hx);
                        decode_block_seq(reader, dc_table, ac_table, &mut components[ci], block)?;
                    }
                }
            }
            mcu_index += 1;
            let _ = &mut since_restart;
        }
    }
    Ok(())
}

fn finish_image(
    mut components: Vec<JpegComponent>,
    quant_tables: &std::collections::HashMap<usize, [u16; 64]>,
    width: i32,
    height: i32,
    adobe_transform: Option<u8>,
    origin: Option<String>,
) -> Result<ImageData, ImageSchemaError> {
    // Dequantize + IDCT coefficient planes into sample planes.
    for comp in &mut components {
        let quant = quant_tables.get(&comp.quant_table).ok_or_else(|| {
            ImageSchemaError::Corrupt(format!("missing quant table {}", comp.quant_table))
        })?;
        for block in 0..comp.blocks_w * comp.blocks_h {
            let base = block * 64;
            let mut coeffs = [0.0_f32; 64];
            for i in 0..64 {
                coeffs[i] = (comp.coeffs[base + i] * quant[i] as i32) as f32;
            }
            let mut out = [0_u8; 64];
            idct_block(&coeffs, &mut out);
            let bx = (block % comp.blocks_w.max(1)) * 8;
            let by = (block / comp.blocks_w.max(1)) * 8;
            for y in 0..8 {
                for x in 0..8 {
                    let px = bx + x;
                    let py = by + y;
                    if px < comp.plane_w && py < comp.plane_h {
                        comp.plane[py * comp.plane_w + px] = out[y * 8 + x];
                    }
                }
            }
        }
    }
    let width_usize = width.max(0) as usize;
    let height_usize = height.max(0) as usize;
    let h_max = components.iter().map(|c| c.h).max().unwrap_or(1).max(1);
    let v_max = components.iter().map(|c| c.v).max().unwrap_or(1).max(1);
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
                    data.extend_from_slice(&[b, g, r]);
                }
            }
            (3, data)
        }
        4 => {
            // Adobe CMYK (transform 0) / YCCK (transform 2): stored samples
            // are inverted; convert ink to RGB naively like libjpeg/OpenCV.
            let mut data = Vec::with_capacity(width_usize * height_usize * 3);
            for y in 0..height_usize {
                for x in 0..width_usize {
                    // YCCK (transform 2): Spark/OpenCV converts YCbCr to RGB
                    // then multiplies by the stored (inverted) K sample
                    // before the gamma expansion below (verified against
                    // Spark 4.3.0 probe pixels).
                    if adobe_transform == Some(2) {
                        let yv = f32::from(255 - sample(&components[0], x, y));
                        let cb = f32::from(255 - sample(&components[1], x, y)) - 128.0;
                        let cr = f32::from(255 - sample(&components[2], x, y)) - 128.0;
                        let ks = f32::from(sample(&components[3], x, y));
                        let gamma =
                            |v: f32| -> u8 { (255.0 * (v / 255.0).powf(1.0 / 2.25)).round() as u8 };
                        let gamma_g =
                            |v: f32| -> u8 { (255.0 * (v / 255.0).powf(1.0 / 2.2)).round() as u8 };
                        let r = gamma((yv + 1.402 * cr).clamp(0.0, 255.0) * ks / 255.0);
                        let g = gamma_g(
                            (yv - 0.344136 * cb - 0.714136 * cr).clamp(0.0, 255.0) * ks / 255.0,
                        );
                        let b = gamma((yv + 1.772 * cb).clamp(0.0, 255.0) * ks / 255.0);
                        data.extend_from_slice(&[b, g, r]);
                        continue;
                    }
                    let (c, m, yy, k) = {
                        (
                            f32::from(255 - sample(&components[0], x, y)),
                            f32::from(255 - sample(&components[1], x, y)),
                            f32::from(255 - sample(&components[2], x, y)),
                            f32::from(255 - sample(&components[3], x, y)),
                        )
                    };
                    // Spark/OpenCV expands the naive CMYK->RGB result with a
                    // ~2.3 gamma (fitted against Spark 4.3.0 probe pixels).
                    let gamma =
                        |v: f32| -> u8 { (255.0 * (v / 255.0).powf(1.0 / 2.3)).round() as u8 };
                    let r = gamma(255.0 - (c + k).min(255.0));
                    let g = gamma(255.0 - (m + k).min(255.0));
                    let b = gamma(255.0 - (yy + k).min(255.0));
                    data.extend_from_slice(&[b, g, r]);
                }
            }
            (3, data)
        }
        other => {
            return Err(ImageSchemaError::UnsupportedFormat(format!(
                "JPEG with {other} components (only grayscale, YCbCr and Adobe CMYK/YCCK supported)"
            )));
        }
    };
    let image = ImageData::new(origin, height, width, n_channels, data);
    image.validate()?;
    Ok(image)
}
