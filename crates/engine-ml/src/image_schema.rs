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

mod jpeg;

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
    /// Past a decode-work bound: an invalid row, never handed to the JVM.
    ResourceLimit(String),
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
            Self::ResourceLimit(detail) => write!(f, "image exceeds decode limits: {detail}"),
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

pub fn decode_jpeg(origin: Option<String>, bytes: &[u8]) -> Result<ImageData, ImageSchemaError> {
    jpeg::decode(origin, bytes)
}
