//! Local Spark `ImageSchema` core (Spark 4.3.0 schema).
//!
//! The image struct is
//! `origin STRING, height INT, width INT, nChannels INT, mode INT, data BINARY`
//! where `mode` is an OpenCV type code (`CV_8UC1`=0, `CV_8UC3`=16,
//! `CV_8UC4`=24, `Undefined`=-1) and `data` holds decoded pixels.
//! Spark decodes through OpenCV, so color PNGs come out in BGR(A) order;
//! this module mirrors that. PNG decoding (8-bit, non-interlaced) is
//! implemented here; JPEG pixel decoding is not (only dimensions are
//! parsed), and 16-bit/interlaced PNGs are rejected.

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

/// Parse JPEG dimensions/channels from SOF markers (no pixel decode).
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
/// for the formats this module supports. PNG is fully decoded; JPEG
/// pixel decoding is not implemented (dimensions only, see
/// [`jpeg_dimensions`]).
pub fn read_image(origin: Option<String>, bytes: &[u8]) -> Result<ImageData, ImageSchemaError> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        return read_png(origin, bytes);
    }
    if bytes.starts_with(&[0xff, 0xd8]) {
        let (width, height, channels) = jpeg_dimensions(bytes)?;
        return Err(ImageSchemaError::UnsupportedFormat(format!(
            "JPEG pixel decoding not implemented ({width}x{height}x{channels} header only)"
        )));
    }
    Err(ImageSchemaError::UnsupportedFormat(
        "unrecognized image signature".to_string(),
    ))
}
