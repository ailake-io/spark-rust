//! Spark's `st_asbinary`, `st_geomfromwkb`, `st_geogfromwkb`, `st_setsrid`
//! and `st_srid`.
//!
//! The geometry value travels as WKB bytes with the SRID embedded as EWKB
//! (flag `0x20000000` after the type code). `st_asbinary` strips the SRID
//! and writes plain WKB in NDR (little-endian, the default) or XDR
//! (big-endian) order, matching Spark/JTS. `st_srid` reads the embedded
//! SRID, or 0 when there is none; geography values created without an
//! explicit SRID get Spark's default 4326, geometry values get 0.

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryBuilder, Int32Builder, StringArray,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result, ScalarValue, exec_err, plan_err};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

const EWKB_SRID_FLAG: u32 = 0x2000_0000;
const EWKB_Z_FLAG: u32 = 0x8000_0000;
const EWKB_M_FLAG: u32 = 0x4000_0000;
const MAX_DEPTH: usize = 64;

#[derive(Clone, Debug)]
enum Geom {
    Point(Vec<f64>),
    LineString(Vec<Vec<f64>>),
    Polygon(Vec<Vec<Vec<f64>>>),
    Collection(Vec<Geometry>),
}

#[derive(Clone, Debug)]
struct Geometry {
    little_endian: bool,
    base_type: u32,
    /// 0 = XY, 1 = XYZ, 2 = XYM, 3 = XYZM.
    dim_code: u8,
    srid: Option<u32>,
    geom: Geom,
}

fn dim(dim_code: u8) -> usize {
    match dim_code {
        0 => 2,
        1 | 2 => 3,
        _ => 4,
    }
}

struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let Some(end) = self.pos.checked_add(n) else {
            return exec_err!("invalid WKB: size overflow");
        };
        if end > self.bytes.len() {
            return exec_err!("invalid WKB: truncated geometry");
        }
        let slice = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self, little_endian: bool) -> Result<u32> {
        let b = self.take(4)?;
        Ok(if little_endian {
            u32::from_le_bytes(b.try_into().unwrap())
        } else {
            u32::from_be_bytes(b.try_into().unwrap())
        })
    }

    fn f64(&mut self, little_endian: bool) -> Result<f64> {
        let b = self.take(8)?;
        let bits = if little_endian {
            u64::from_le_bytes(b.try_into().unwrap())
        } else {
            u64::from_be_bytes(b.try_into().unwrap())
        };
        Ok(f64::from_bits(bits))
    }

    fn count(&mut self, little_endian: bool) -> Result<usize> {
        let n = self.u32(little_endian)? as usize;
        // Each counted item needs at least one byte; this bounds lying counts.
        if n > self.bytes.len() - self.pos {
            return exec_err!("invalid WKB: count exceeds remaining bytes");
        }
        Ok(n)
    }

    fn point_coords(&mut self, little_endian: bool, dim_code: u8) -> Result<Vec<f64>> {
        let mut coords = Vec::with_capacity(dim(dim_code));
        for _ in 0..dim(dim_code) {
            coords.push(self.f64(little_endian)?);
        }
        Ok(coords)
    }

    fn line(&mut self, little_endian: bool, dim_code: u8) -> Result<Vec<Vec<f64>>> {
        let n = self.count(little_endian)?;
        let mut line = Vec::with_capacity(n);
        for _ in 0..n {
            line.push(self.point_coords(little_endian, dim_code)?);
        }
        Ok(line)
    }

    fn geometry(&mut self, depth: usize) -> Result<Geometry> {
        if depth > MAX_DEPTH {
            return exec_err!("invalid WKB: geometry nested too deep");
        }
        let order = self.u8()?;
        let little_endian = match order {
            0 => false,
            1 => true,
            _ => return exec_err!("invalid WKB: unknown byte order {order}"),
        };
        let raw_type = self.u32(little_endian)?;
        let has_srid = raw_type & EWKB_SRID_FLAG != 0;
        let (base_type, dim_code) =
            if raw_type & 0xe000_0000 == 0 && (1000..4000).contains(&raw_type) {
                let code = raw_type % 1000;
                let dim_part = raw_type / 1000 % 10;
                let dim_code = match dim_part {
                    1 => 1,
                    2 => 2,
                    3 => 3,
                    _ => 0,
                };
                (code, dim_code)
            } else {
                let dim_code = match (raw_type & EWKB_Z_FLAG != 0, raw_type & EWKB_M_FLAG != 0) {
                    (false, false) => 0,
                    (true, false) => 1,
                    (false, true) => 2,
                    (true, true) => 3,
                };
                (raw_type & 0x1fff_ffff, dim_code)
            };
        let srid = if has_srid {
            Some(self.u32(little_endian)?)
        } else {
            None
        };
        let geom = match base_type {
            1 => Geom::Point(self.point_coords(little_endian, dim_code)?),
            2 => Geom::LineString(self.line(little_endian, dim_code)?),
            3 => {
                let rings = self.count(little_endian)?;
                let mut polygon = Vec::with_capacity(rings);
                for _ in 0..rings {
                    polygon.push(self.line(little_endian, dim_code)?);
                }
                Geom::Polygon(polygon)
            }
            4..=7 => {
                let n = self.count(little_endian)?;
                let mut children = Vec::with_capacity(n);
                for _ in 0..n {
                    children.push(self.geometry(depth + 1)?);
                }
                Geom::Collection(children)
            }
            _ => return exec_err!("invalid WKB: unsupported geometry type {base_type}"),
        };
        Ok(Geometry {
            little_endian,
            base_type,
            dim_code,
            srid,
            geom,
        })
    }
}

fn parse(bytes: &[u8]) -> Result<Geometry> {
    if bytes.is_empty() {
        return exec_err!("invalid WKB: empty geometry");
    }
    let mut reader = Reader { bytes, pos: 0 };
    let geometry = reader.geometry(0)?;
    if reader.pos != bytes.len() {
        return exec_err!("invalid WKB: trailing bytes");
    }
    Ok(geometry)
}

fn write_u32(out: &mut Vec<u8>, value: u32, little_endian: bool) {
    if little_endian {
        out.extend_from_slice(&value.to_le_bytes());
    } else {
        out.extend_from_slice(&value.to_be_bytes());
    }
}

fn write_f64(out: &mut Vec<u8>, value: f64, little_endian: bool) {
    if little_endian {
        out.extend_from_slice(&value.to_bits().to_le_bytes());
    } else {
        out.extend_from_slice(&value.to_bits().to_be_bytes());
    }
}

fn write_line(out: &mut Vec<u8>, line: &[Vec<f64>], little_endian: bool) {
    write_u32(out, line.len() as u32, little_endian);
    for point in line {
        for coord in point {
            write_f64(out, *coord, little_endian);
        }
    }
}

/// Encode with the EWKB SRID flag set to `top_srid` at the top level only.
/// Nested geometries keep no SRID flag, matching how JTS writes EWKB.
fn encode(geometry: &Geometry, little_endian: bool, top_srid: Option<u32>) -> Vec<u8> {
    fn write(out: &mut Vec<u8>, geometry: &Geometry, little_endian: bool, srid: Option<u32>) {
        out.push(u8::from(little_endian));
        let mut raw_type = geometry.base_type;
        match geometry.dim_code {
            1 => raw_type |= EWKB_Z_FLAG,
            2 => raw_type |= EWKB_M_FLAG,
            3 => raw_type |= EWKB_Z_FLAG | EWKB_M_FLAG,
            _ => {}
        }
        if srid.is_some() {
            raw_type |= EWKB_SRID_FLAG;
        }
        write_u32(out, raw_type, little_endian);
        if let Some(srid) = srid {
            write_u32(out, srid, little_endian);
        }
        match &geometry.geom {
            Geom::Point(coords) => {
                for coord in coords {
                    write_f64(out, *coord, little_endian);
                }
            }
            Geom::LineString(line) => write_line(out, line, little_endian),
            Geom::Polygon(polygon) => {
                write_u32(out, polygon.len() as u32, little_endian);
                for ring in polygon {
                    write_line(out, ring, little_endian);
                }
            }
            Geom::Collection(children) => {
                write_u32(out, children.len() as u32, little_endian);
                for child in children {
                    write(out, child, little_endian, None);
                }
            }
        }
    }
    let mut out = Vec::new();
    write(&mut out, geometry, little_endian, top_srid);
    out
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum GeoKind {
    GeomFromWkb,
    GeogFromWkb,
    AsBinary,
    SetSrid,
    Srid,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkGeoFunction {
    kind: GeoKind,
    signature: Signature,
}

impl SparkGeoFunction {
    fn new(kind: GeoKind) -> Self {
        Self {
            kind,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    pub(crate) fn geom_from_wkb() -> Self {
        Self::new(GeoKind::GeomFromWkb)
    }

    pub(crate) fn geog_from_wkb() -> Self {
        Self::new(GeoKind::GeogFromWkb)
    }

    pub(crate) fn as_binary() -> Self {
        Self::new(GeoKind::AsBinary)
    }

    pub(crate) fn set_srid() -> Self {
        Self::new(GeoKind::SetSrid)
    }

    pub(crate) fn srid() -> Self {
        Self::new(GeoKind::Srid)
    }

    fn default_srid(&self) -> u32 {
        match self.kind {
            GeoKind::GeogFromWkb => 4326,
            _ => 0,
        }
    }

    fn from_wkb(&self, bytes: &[u8], srid_arg: Option<i32>) -> Result<Vec<u8>> {
        let geometry = parse(bytes)?;
        let srid = match srid_arg {
            Some(value) => value as u32,
            None => geometry.srid.unwrap_or_else(|| self.default_srid()),
        };
        Ok(encode(&geometry, geometry.little_endian, Some(srid)))
    }

    fn encode_as_binary(&self, bytes: &[u8], format: Option<&str>) -> Result<Vec<u8>> {
        let geometry = parse(bytes)?;
        let little_endian = match format {
            None => geometry.little_endian,
            Some(format) if format.eq_ignore_ascii_case("NDR") => true,
            Some(format) if format.eq_ignore_ascii_case("XDR") => false,
            Some(format) => {
                return exec_err!("unsupported WKB byte order '{format}', expected NDR or XDR");
            }
        };
        Ok(encode(&geometry, little_endian, None))
    }

    fn with_srid_value(&self, bytes: &[u8], srid: i32) -> Result<Vec<u8>> {
        let geometry = parse(bytes)?;
        Ok(encode(&geometry, geometry.little_endian, Some(srid as u32)))
    }

    fn invoke(&self, args: &[ColumnarValue], number_rows: usize) -> Result<ColumnarValue> {
        let binary = cast(&args[0].to_array(number_rows)?, &DataType::Binary)?;
        let binary = binary.as_binary::<i32>();
        let srids = if matches!(self.kind, GeoKind::GeomFromWkb | GeoKind::GeogFromWkb) {
            if args.len() == 2 {
                let array = cast(&args[1].to_array(number_rows)?, &DataType::Int32)?;
                Some(
                    array
                        .as_primitive::<datafusion::arrow::datatypes::Int32Type>()
                        .clone(),
                )
            } else {
                None
            }
        } else if self.kind == GeoKind::SetSrid {
            let array = cast(&args[1].to_array(number_rows)?, &DataType::Int32)?;
            Some(
                array
                    .as_primitive::<datafusion::arrow::datatypes::Int32Type>()
                    .clone(),
            )
        } else {
            None
        };
        let formats: Option<StringArray> = if self.kind == GeoKind::AsBinary && args.len() == 2 {
            let array = cast(&args[1].to_array(number_rows)?, &DataType::Utf8)?;
            Some(array.as_string::<i32>().clone())
        } else {
            None
        };
        let scalar = matches!(args[0], ColumnarValue::Scalar(_));
        match self.kind {
            GeoKind::Srid => {
                let mut builder = Int32Builder::new();
                for row in 0..binary.len() {
                    if binary.is_null(row) {
                        builder.append_null();
                    } else {
                        let srid = parse(binary.value(row))?.srid.unwrap_or(0);
                        builder.append_value(srid as i32);
                    }
                }
                let array: ArrayRef = Arc::new(builder.finish());
                if scalar {
                    ScalarValue::try_from_array(&array, 0).map(ColumnarValue::Scalar)
                } else {
                    Ok(ColumnarValue::Array(array))
                }
            }
            _ => {
                let mut builder = BinaryBuilder::new();
                for row in 0..binary.len() {
                    let null_second = match (&srids, &formats) {
                        (Some(values), _) => values.is_null(row),
                        (None, Some(values)) => values.is_null(row),
                        _ => false,
                    };
                    if binary.is_null(row) || null_second {
                        builder.append_null();
                        continue;
                    }
                    let bytes = binary.value(row);
                    let output = match self.kind {
                        GeoKind::GeomFromWkb | GeoKind::GeogFromWkb => {
                            let srid_arg = srids.as_ref().map(|values| values.value(row));
                            self.from_wkb(bytes, srid_arg)?
                        }
                        GeoKind::AsBinary => {
                            let format = formats.as_ref().map(|values| values.value(row));
                            self.encode_as_binary(bytes, format)?
                        }
                        GeoKind::SetSrid => {
                            let srid = srids.as_ref().unwrap().value(row);
                            self.with_srid_value(bytes, srid)?
                        }
                        GeoKind::Srid => unreachable!(),
                    };
                    builder.append_value(output);
                }
                let array: ArrayRef = Arc::new(builder.finish());
                if scalar {
                    ScalarValue::try_from_array(&array, 0).map(ColumnarValue::Scalar)
                } else {
                    Ok(ColumnarValue::Array(array))
                }
            }
        }
    }
}

impl ScalarUDFImpl for SparkGeoFunction {
    fn name(&self) -> &str {
        match self.kind {
            GeoKind::GeomFromWkb => "st_geomfromwkb",
            GeoKind::GeogFromWkb => "st_geogfromwkb",
            GeoKind::AsBinary => "st_asbinary",
            GeoKind::SetSrid => "st_setsrid",
            GeoKind::Srid => "st_srid",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let expected = match self.kind {
            GeoKind::Srid => (1..=1).contains(&arg_types.len()),
            GeoKind::SetSrid => (1..=2).contains(&arg_types.len()) && arg_types.len() == 2,
            _ => (1..=2).contains(&arg_types.len()),
        };
        if !expected {
            return plan_err!("{} expects a wrong number of arguments", self.name());
        }
        let mut coerced = vec![DataType::Binary];
        match self.kind {
            GeoKind::GeomFromWkb | GeoKind::GeogFromWkb | GeoKind::SetSrid => {
                if arg_types.len() == 2 {
                    coerced.push(DataType::Int32);
                }
            }
            GeoKind::AsBinary => {
                if arg_types.len() == 2 {
                    coerced.push(DataType::Utf8);
                }
            }
            GeoKind::Srid => {}
        }
        Ok(coerced)
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        // Never error here: a failing return_type breaks planning of other
        // functions (see COORDINATION.md, 2026-12-11 variant note).
        Ok(match self.kind {
            GeoKind::Srid => DataType::Int32,
            _ => DataType::Binary,
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        self.invoke(&args.args, args.number_rows)
    }
}
