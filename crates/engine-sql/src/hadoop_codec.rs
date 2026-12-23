//! Hadoop text codecs DataFusion lacks: `deflate` (zlib stream), `lz4` and
//! `snappy` (Hadoop's block stream: per block the big-endian uncompressed
//! length, then big-endian length-prefixed compressed chunks).

use std::io::{Read, Write};

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Codec {
    /// Only decoded here (for the `text` reader); DataFusion writes it.
    Gzip,
    Bzip2,
    Deflate,
    Lz4,
    Snappy,
}

/// Hadoop's default buffer size for the lz4 and snappy codecs.
const BLOCK: usize = 256 * 1024;

impl Codec {
    pub(crate) fn from_name(name: &str) -> Option<Self> {
        match name.to_ascii_lowercase().as_str() {
            "deflate" => Some(Self::Deflate),
            "lz4" => Some(Self::Lz4),
            "snappy" => Some(Self::Snappy),
            _ => None,
        }
    }

    /// The Hadoop-only codec of a file, by suffix; with `standard`, gzip
    /// and bzip2 too.
    pub(crate) fn of_path(path: &str, standard: bool) -> Option<Self> {
        let lower = path.to_ascii_lowercase();
        [
            (".deflate", Self::Deflate),
            (".lz4", Self::Lz4),
            (".snappy", Self::Snappy),
            (".gz", Self::Gzip),
            (".bz2", Self::Bzip2),
        ]
        .into_iter()
        .filter(|(_, codec)| standard || !matches!(codec, Self::Gzip | Self::Bzip2))
        .find_map(|(suffix, codec)| lower.ends_with(suffix).then_some(codec))
    }

    pub(crate) fn suffix(self) -> &'static str {
        match self {
            Self::Gzip => ".gz",
            Self::Bzip2 => ".bz2",
            Self::Deflate => ".deflate",
            Self::Lz4 => ".lz4",
            Self::Snappy => ".snappy",
        }
    }

    pub(crate) fn compress(self, data: &[u8]) -> std::io::Result<Vec<u8>> {
        if matches!(self, Self::Gzip | Self::Bzip2) {
            return Err(std::io::Error::other(format!("{self:?} is written by DataFusion")));
        }
        if self == Self::Deflate {
            let mut encoder =
                flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
            encoder.write_all(data)?;
            return encoder.finish();
        }
        let mut out = Vec::with_capacity(data.len() / 2 + 16);
        for block in data.chunks(BLOCK) {
            let compressed = match self {
                Self::Lz4 => lz4_flex::block::compress(block),
                _ => snap::raw::Encoder::new()
                    .compress_vec(block)
                    .map_err(std::io::Error::other)?,
            };
            out.extend_from_slice(&(block.len() as u32).to_be_bytes());
            out.extend_from_slice(&(compressed.len() as u32).to_be_bytes());
            out.extend_from_slice(&compressed);
        }
        Ok(out)
    }

    /// Refuses output above `max_bytes`.
    pub(crate) fn decompress(self, data: &[u8], max_bytes: usize) -> std::io::Result<Vec<u8>> {
        let too_big = || std::io::Error::other(format!("decompressed data over {max_bytes} bytes"));
        let stream: Option<Box<dyn Read + '_>> = match self {
            Self::Deflate => Some(Box::new(flate2::read::ZlibDecoder::new(data))),
            Self::Gzip => Some(Box::new(flate2::read::MultiGzDecoder::new(data))),
            Self::Bzip2 => Some(Box::new(bzip2::read::MultiBzDecoder::new(data))),
            _ => None,
        };
        if let Some(stream) = stream {
            let mut out = Vec::new();
            stream.take(max_bytes as u64 + 1).read_to_end(&mut out)?;
            return if out.len() > max_bytes { Err(too_big()) } else { Ok(out) };
        }
        let corrupt = || std::io::Error::other(format!("corrupt {self:?} block stream"));
        let int = |at: usize| -> std::io::Result<usize> {
            let bytes = data.get(at..at + 4).ok_or_else(corrupt)?;
            Ok(u32::from_be_bytes(bytes.try_into().expect("4 bytes")) as usize)
        };
        let mut out = Vec::new();
        let mut at = 0;
        while at < data.len() {
            let block_len = int(at)?;
            at += 4;
            let block_end = out.len() + block_len;
            if block_end > max_bytes {
                return Err(too_big());
            }
            while out.len() < block_end {
                let chunk_len = int(at)?;
                at += 4;
                let chunk = data.get(at..at + chunk_len).ok_or_else(corrupt)?;
                at += chunk_len;
                let room = block_end - out.len();
                let decoded = match self {
                    Self::Lz4 => lz4_flex::block::decompress(chunk, room)
                        .map_err(|_| corrupt())?,
                    _ => {
                        let size = snap::raw::decompress_len(chunk).map_err(|_| corrupt())?;
                        if size > room {
                            return Err(corrupt());
                        }
                        snap::raw::Decoder::new().decompress_vec(chunk).map_err(|_| corrupt())?
                    }
                };
                if decoded.is_empty() || decoded.len() > room {
                    return Err(corrupt());
                }
                out.extend_from_slice(&decoded);
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codecs_round_trip() {
        let data: Vec<u8> = (0..600_000u32).flat_map(|i| (i % 251).to_le_bytes()).collect();
        for codec in [Codec::Deflate, Codec::Lz4, Codec::Snappy] {
            let packed = codec.compress(&data).unwrap();
            assert_eq!(codec.decompress(&packed, data.len()).unwrap(), data, "{codec:?}");
            assert!(codec.decompress(&packed, data.len() - 1).is_err());
        }
        assert_eq!(Codec::of_path("a/part-0.csv.snappy", false), Some(Codec::Snappy));
        assert_eq!(Codec::of_path("a/part-0.txt.gz", false), None);
        assert_eq!(Codec::of_path("a/part-0.txt.gz", true), Some(Codec::Gzip));
    }
}
