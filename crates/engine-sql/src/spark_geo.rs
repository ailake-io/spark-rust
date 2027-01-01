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
    Array, ArrayRef, AsArray, BinaryBuilder, Int32Array, Int32Builder, StringArray, StructArray,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, Int32Type};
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
    #[allow(dead_code)]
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

    #[allow(dead_code)]
    fn default_srid(&self) -> u32 {
        match self.kind {
            GeoKind::GeogFromWkb => 4326,
            _ => 0,
        }
    }

    fn geography(&self) -> bool {
        self.kind == GeoKind::GeogFromWkb
    }

    fn invoke(&self, args: &[ColumnarValue], number_rows: usize, return_type: &DataType) -> Result<ColumnarValue> {
        let scalar = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let first = args[0].to_array(number_rows)?;
        let int_arg = |i: usize| -> Result<Option<Int32Array>> {
            match args.get(i) {
                Some(arg) => Ok(Some(cast(&arg.to_array(number_rows)?, &DataType::Int32)?.as_primitive::<Int32Type>().clone())),
                None => Ok(None),
            }
        };
        let array: ArrayRef = match self.kind {
            GeoKind::GeomFromWkb | GeoKind::GeogFromWkb => {
                let binary = cast(&first, &DataType::Binary)?;
                let binary = binary.as_binary::<i32>();
                let srids = int_arg(1)?;
                let default = if self.geography() { 4326 } else { 0 };
                let (mut srid_out, mut wkb_out, mut nulls) = (Vec::new(), BinaryBuilder::new(), Vec::new());
                for row in 0..binary.len() {
                    let srid = srids.as_ref().map(|s| (!s.is_null(row)).then(|| s.value(row)));
                    if binary.is_null(row) || srid == Some(None) {
                        srid_out.push(0);
                        wkb_out.append_value([]);
                        nulls.push(false);
                        continue;
                    }
                    let geometry = parse(binary.value(row))?;
                    srid_out.push(srid.flatten().unwrap_or(default));
                    wkb_out.append_value(encode(&geometry, geometry.little_endian, None));
                    nulls.push(true);
                }
                geo_array(return_type, srid_out, wkb_out.finish(), nulls)?
            }
            GeoKind::AsBinary | GeoKind::Srid | GeoKind::SetSrid => {
                let Some((geography, srids, wkbs, valid)) = geo_parts(&first) else {
                    return exec_err!("{} expects a GEOMETRY or GEOGRAPHY argument", self.name());
                };
                match self.kind {
                    GeoKind::Srid => {
                        let mut builder = Int32Builder::new();
                        for row in 0..wkbs.len() {
                            if valid(row) { builder.append_value(srids.value(row)) } else { builder.append_null() }
                        }
                        Arc::new(builder.finish())
                    }
                    GeoKind::AsBinary => {
                        let formats: Option<StringArray> = match args.get(1) {
                            Some(arg) => Some(cast(&arg.to_array(number_rows)?, &DataType::Utf8)?.as_string::<i32>().clone()),
                            None => None,
                        };
                        let mut builder = BinaryBuilder::new();
                        for row in 0..wkbs.len() {
                            if !valid(row) || formats.as_ref().is_some_and(|f| f.is_null(row)) {
                                builder.append_null();
                                continue;
                            }
                            let geometry = parse(wkbs.value(row))?;
                            let little_endian = match formats.as_ref().map(|f| f.value(row)) {
                                None => true,
                                Some(format) if format.eq_ignore_ascii_case("NDR") => true,
                                Some(format) if format.eq_ignore_ascii_case("XDR") => false,
                                Some(format) => {
                                    return exec_err!("unsupported WKB byte order '{format}', expected NDR or XDR");
                                }
                            };
                            builder.append_value(encode(&geometry, little_endian, None));
                        }
                        Arc::new(builder.finish())
                    }
                    _ => {
                        let new_srids = int_arg(1)?.expect("st_setsrid has two arguments");
                        let (mut srid_out, mut wkb_out, mut nulls) = (Vec::new(), BinaryBuilder::new(), Vec::new());
                        for row in 0..wkbs.len() {
                            if !valid(row) || new_srids.is_null(row) {
                                srid_out.push(0);
                                wkb_out.append_value([]);
                                nulls.push(false);
                                continue;
                            }
                            let srid = new_srids.value(row);
                            if geography && srid != 4326 {
                                return Err(datafusion::common::DataFusionError::Execution(format!(
                                    "[ST_INVALID_SRID_VALUE] Invalid or unsupported SRID (spatial reference identifier) value: {srid}. SQLSTATE: 22023"
                                )));
                            }
                            srid_out.push(srid);
                            wkb_out.append_value(wkbs.value(row));
                            nulls.push(true);
                        }
                        geo_array(return_type, srid_out, wkb_out.finish(), nulls)?
                    }
                }
            }
        };
        if scalar {
            ScalarValue::try_from_array(&array, 0).map(ColumnarValue::Scalar)
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}

/// Spark's GEOMETRY/GEOGRAPHY in Arrow, as PySpark reads it:
/// `struct<srid int32, wkb binary>` with `{"geometry"|"geography": "true",
/// "srid": "<type srid, -1 for ANY>"}` on the `wkb` field.
pub fn geo_type(geography: bool, srid: i32) -> DataType {
    let marker = if geography { "geography" } else { "geometry" };
    let metadata = std::collections::HashMap::from([
        (marker.to_string(), "true".to_string()),
        ("srid".to_string(), srid.to_string()),
    ]);
    DataType::Struct(Fields::from(vec![
        Field::new("srid", DataType::Int32, false),
        Field::new("wkb", DataType::Binary, false).with_metadata(metadata),
    ]))
}

/// `(geography, type srid)` of a GEOMETRY/GEOGRAPHY type; srid -1 = ANY.
pub fn geo_type_info(data_type: &DataType) -> Option<(bool, i32)> {
    let DataType::Struct(fields) = data_type else { return None };
    if fields.len() != 2 || fields[0].name() != "srid" || fields[1].name() != "wkb" {
        return None;
    }
    let metadata = fields[1].metadata();
    let geography = if metadata.get("geometry").map(String::as_str) == Some("true") {
        false
    } else if metadata.get("geography").map(String::as_str) == Some("true") {
        true
    } else {
        return None;
    };
    Some((geography, metadata.get("srid")?.parse().ok()?))
}

/// `geometry(4326)`, `GEOGRAPHY(ANY)`, bare `geometry` (SRID 0; 4326 for
/// geography), as Spark's DDL writes them.
pub fn parse_geo_type_name(text: &str) -> Option<DataType> {
    let text = text.trim().to_ascii_lowercase();
    let (geography, rest) = if let Some(rest) = text.strip_prefix("geography") {
        (true, rest)
    } else {
        (false, text.strip_prefix("geometry")?)
    };
    let rest = rest.trim();
    let srid = if rest.is_empty() {
        if geography { 4326 } else { 0 }
    } else {
        let inner = rest.strip_prefix('(')?.strip_suffix(')')?.trim();
        if inner == "any" { -1 } else { inner.parse().ok()? }
    };
    Some(geo_type(geography, srid))
}

/// SQL `GEOMETRY(4326)` / `GEOGRAPHY(ANY)` types.
#[derive(Debug)]
pub(crate) struct SparkGeoTypePlanner;

impl datafusion::logical_expr::planner::TypePlanner for SparkGeoTypePlanner {
    fn plan_type_field(&self, sql_type: &sqlparser::ast::DataType) -> Result<Option<FieldRef>> {
        let sqlparser::ast::DataType::Custom(name, modifiers) = sql_type else {
            return Ok(None);
        };
        let [sqlparser::ast::ObjectNamePart::Identifier(id)] = name.0.as_slice() else {
            return Ok(None);
        };
        let text = match modifiers.as_slice() {
            [] => id.value.clone(),
            [srid] => format!("{}({srid})", id.value),
            _ => return Ok(None),
        };
        Ok(parse_geo_type_name(&text).map(|data_type| Arc::new(Field::new("", data_type, true))))
    }
}

/// Spark's type name: `geometry(0)`, `geography(4326)`, `geometry(any)`.
pub fn geo_type_name(data_type: &DataType) -> Option<String> {
    let (geography, srid) = geo_type_info(data_type)?;
    let kind = if geography { "geography" } else { "geometry" };
    Some(if srid < 0 { format!("{kind}(any)") } else { format!("{kind}({srid})") })
}

type GeoParts<'a> = (bool, Int32Array, datafusion::arrow::array::BinaryArray, Box<dyn Fn(usize) -> bool + 'a>);

fn geo_parts(array: &ArrayRef) -> Option<GeoParts<'_>> {
    let (geography, _) = geo_type_info(array.data_type())?;
    let structs = array.as_struct();
    let srids = structs.column(0).as_primitive::<Int32Type>().clone();
    let wkbs = cast(structs.column(1), &DataType::Binary).ok()?.as_binary::<i32>().clone();
    Some((geography, srids, wkbs, Box::new(move |row| structs.is_valid(row))))
}

fn geo_array(
    return_type: &DataType,
    srids: Vec<i32>,
    wkbs: datafusion::arrow::array::BinaryArray,
    valid: Vec<bool>,
) -> Result<ArrayRef> {
    let DataType::Struct(fields) = return_type.clone() else {
        return exec_err!("geo function must return a GEOMETRY or GEOGRAPHY struct");
    };
    Ok(Arc::new(StructArray::try_new(
        fields,
        vec![Arc::new(Int32Array::from(srids)), Arc::new(wkbs)],
        Some(NullBuffer::from(valid)),
    )?))
}

/// Literal Int32 value of argument `i`, if it is one.
fn literal_srid(args: &datafusion::logical_expr::ReturnFieldArgs, i: usize) -> Option<Option<i32>> {
    match args.scalar_arguments.get(i)? {
        Some(value) => Some(match value.cast_to(&DataType::Int32).ok()? {
            ScalarValue::Int32(v) => v,
            _ => None,
        }),
        None => None,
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
        let mut coerced = match self.kind {
            GeoKind::GeomFromWkb | GeoKind::GeogFromWkb => vec![DataType::Binary],
            _ => {
                // A non-geo input fails in return_field_from_args, with
                // Spark's message (coercion errors get DataFusion's suffix).
                vec![if arg_types[0] == DataType::Null { geo_type(false, 0) } else { arg_types[0].clone() }]
            }
        };
        match self.kind {
            GeoKind::GeomFromWkb | GeoKind::GeogFromWkb | GeoKind::SetSrid => {
                // An integer SRID stays as is (a cast would hide the literal
                // that fixes the result type's SRID); invoke casts it.
                if let Some(srid) = arg_types.get(1) {
                    coerced.push(if srid.is_integer() { srid.clone() } else { DataType::Int32 });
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
            GeoKind::AsBinary => DataType::Binary,
            GeoKind::GeogFromWkb => geo_type(true, 4326),
            _ => geo_type(false, 0),
        })
    }

    fn return_field_from_args(&self, args: datafusion::logical_expr::ReturnFieldArgs) -> Result<FieldRef> {
        let input = args.arg_fields[0].data_type();
        if !matches!(self.kind, GeoKind::GeomFromWkb | GeoKind::GeogFromWkb)
            && geo_type_info(input).is_none()
        {
            // Names are placeholders: the SQL error rewriter puts the
            // call's and argument's SQL text in.
            let rest = if args.arg_fields.len() > 1 { ", _" } else { "" };
            return plan_err!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"{}(_{rest})\" due to data type mismatch: The first parameter requires the (\"GEOGRAPHY\" or \"GEOMETRY\") type, however \"_\" has the type \"{}\". SQLSTATE: 42K09",
                self.name(),
                crate::spark_error_sql::type_sql(input)
            );
        }
        let data_type = match self.kind {
            GeoKind::Srid => DataType::Int32,
            GeoKind::AsBinary => DataType::Binary,
            GeoKind::GeomFromWkb | GeoKind::GeogFromWkb => {
                let default = if self.geography() { 4326 } else { 0 };
                let srid = match literal_srid(&args, 1) {
                    Some(Some(srid)) => srid,
                    Some(None) => default,
                    None if args.arg_fields.len() > 1 => -1,
                    None => default,
                };
                geo_type(self.geography(), srid)
            }
            GeoKind::SetSrid => {
                let geography = geo_type_info(args.arg_fields[0].data_type()).is_some_and(|(g, _)| g);
                let srid = match literal_srid(&args, 1) {
                    Some(Some(srid)) => srid,
                    _ => -1,
                };
                geo_type(geography, srid)
            }
        };
        let nullable = args.arg_fields.iter().any(|field| field.is_nullable());
        Ok(Arc::new(Field::new(self.name(), data_type, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        self.invoke(&args.args, args.number_rows, args.return_field.data_type())
    }
}
