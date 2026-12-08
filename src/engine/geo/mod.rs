//! Database GIS adapters: SQL values/errors, admitted SRS lookup and storage constraints.

pub(crate) mod sql;
pub(crate) mod srs;
use crate::types::QueryError;
use std::cmp::Ordering;
pub(crate) use wodenbase_geo::types;
pub(crate) use wodenbase_geo::types::Mbr;
use wodenbase_geo::{algo, relate};
pub(crate) use wodenbase_geo::{write_wkb, write_wkt};

#[cfg(test)]
mod tests;

fn query_error(error: wodenbase_geo::Error) -> QueryError {
    use crate::error::catalog::*;
    use wodenbase_geo::ErrorKind;
    let spec = match error.kind() {
        ErrorKind::InvalidGisData => ER_GIS_INVALID_DATA,
        ErrorKind::InvalidGeoJson => ER_INVALID_GEOJSON_UNSPECIFIED,
        ErrorKind::GeoJsonCrsNotTopLevel => ER_INVALID_GEOJSON_CRS_NOT_TOP_LEVEL,
        ErrorKind::GeoJsonMissingMember => ER_INVALID_GEOJSON_MISSING_MEMBER,
        ErrorKind::DimensionUnsupported => ER_DIMENSION_UNSUPPORTED,
    };
    spec.error(error.into_message())
}

fn codec_error(error: wodenbase_geo::CodecError<QueryError>) -> QueryError {
    match error {
        wodenbase_geo::CodecError::Geometry(error) => query_error(error),
        wodenbase_geo::CodecError::Context(error) => error,
    }
}

#[inline]
pub(crate) fn parse_wkt(text: &str) -> Result<types::Geom, QueryError> {
    wodenbase_geo::parse_wkt(text).map_err(query_error)
}

#[inline]
pub(crate) fn read_wkb(bytes: &[u8]) -> Result<types::Geom, QueryError> {
    wodenbase_geo::read_wkb(bytes).map_err(query_error)
}

#[inline]
pub(crate) fn read_geometry(bytes: &[u8]) -> Result<types::Geometry, QueryError> {
    wodenbase_geo::read_geometry(bytes, internal_axis_swap).map_err(codec_error)
}

#[inline]
pub(crate) fn write_geometry(geometry: &types::Geometry) -> Result<Vec<u8>, QueryError> {
    wodenbase_geo::write_geometry(geometry, internal_axis_swap).map_err(codec_error)
}

// SQL algorithms use SRS-defined axes. MySQL's internal geographic bytes use longitude/latitude.
fn internal_axis_swap(srid: u32) -> Result<bool, QueryError> {
    if srid == 0 {
        return Ok(false);
    }
    Ok(srs::find(srid)?.is_some_and(|srs| {
        srs.kind == srs::SrsKind::Geographic && srs.axis_order == srs::AxisOrder::LatLong
    }))
}

mod geojson {
    use super::*;
    pub(super) use wodenbase_geo::geojson::geom_json;
    pub(super) fn from_geojson_sql(
        text: &str,
        explicit_srid: Option<u32>,
        strip_extra: bool,
    ) -> Result<Option<types::Geometry>, QueryError> {
        wodenbase_geo::geojson::from_geojson_sql(text, explicit_srid, strip_extra)
            .map_err(query_error)
    }
}

/// Build a [`QueryError`] for a GIS failure. Centralised so the SQLSTATE and
/// error-code conventions stay consistent with MySQL across the module.
#[inline]
pub(crate) fn geo_err(spec: crate::error::ErrorSpec, message: impl Into<String>) -> QueryError {
    spec.error(message)
}

/// MySQL error 3037: invalid GIS data passed to a spatial function.
pub(crate) fn invalid_gis_data(func: &str) -> QueryError {
    geo_err(
        crate::error::catalog::ER_GIS_INVALID_DATA,
        format!("Invalid GIS data provided to function {func}."),
    )
}

pub(super) fn validate_shape(geom: &types::Geom) -> Result<(), QueryError> {
    wodenbase_geo::validate_shape(geom).map_err(query_error)
}

/// MySQL error 3617: SRID mismatch between two geometry arguments.
pub(crate) fn srid_mismatch(func: &str, a: u32, b: u32) -> QueryError {
    geo_err(
        crate::error::catalog::ER_GIS_DIFFERENT_SRIDS,
        format!(
            "Binary geometry function {func} given two geometries of different srids: {a} and {b}, \
             which should have been identical."
        ),
    )
}

// ---------------------------------------------------------------------------
// Public facade — the surface the rest of the engine uses.
// ---------------------------------------------------------------------------

/// Validate and normalise an internal `SRID + WKB` byte string. Returns the
/// canonical little-endian re-encoding so heap storage is byte-stable
/// regardless of the byte order the value arrived in.
pub(crate) fn normalize_internal(bytes: &[u8]) -> Result<Vec<u8>, QueryError> {
    let g = read_geometry(bytes)?;
    write_geometry(&g)
}

/// Validate an internal geometry against a column's subtype / SRID
/// constraints. `allowed_type_code` is `Some(code)` for a typed column
/// (POINT/POLYGON/…) and `None` for the permissive base GEOMETRY;
/// `required_srid` is `Some(srid)` when the column declares `SRID n`.
pub(crate) fn validate_internal_constraints(
    internal: &[u8],
    allowed_type_code: Option<u32>,
    required_srid: Option<u32>,
) -> Result<(), QueryError> {
    let g = read_geometry(internal)?;
    sql::validate_geometry_srs(&g, "geometry column")?;
    if let Some(code) = allowed_type_code {
        if g.geom.type_code() != code
            && !(code == types::WKB_GEOMETRYCOLLECTION
                && matches!(
                    g.geom,
                    types::Geom::MultiPoint(_)
                        | types::Geom::MultiLineString(_)
                        | types::Geom::MultiPolygon(_)
                ))
        {
            return Err(geo_err(
                crate::error::catalog::ER_WRONG_SRID_FOR_COLUMN,
                format!(
                    "Cannot store a {} into a column of a different geometry type.",
                    g.geom.type_name()
                ),
            ));
        }
    }
    if let Some(srid) = required_srid {
        if g.srid != srid {
            return Err(geo_err(crate::error::catalog::ER_WRONG_SRID_FOR_COLUMN,
                format!(
                    "The SRID of the geometry is {}, but the SRID of the column is {}. \
                     Consider changing the SRID of the geometry or the SRID property of the column.",
                    g.srid, srid
                ),
            ));
        }
    }
    Ok(())
}

/// Parse WKT text into an internal `SRID + WKB` byte string.
#[cfg(test)]
pub(crate) fn parse_wkt_internal(text: &str, srid: u32) -> Result<Vec<u8>, QueryError> {
    let geom = parse_wkt(text)?;
    write_geometry(&types::Geometry::new(srid, geom))
}

/// Render an internal geometry as WKT (SRID dropped), used by
/// `Value::to_display_string` and as a fallback. Returns an empty string on
/// undecodable input (matching `json::to_text`'s lenient contract).
pub(crate) fn to_text(internal: &[u8]) -> String {
    match read_geometry(internal) {
        Ok(g) => write_wkt(&g.geom),
        Err(_) => String::new(),
    }
}

/// Minimum bounding rectangle of an internal geometry, `None` if empty or
/// undecodable. Used by the R-tree spatial index.
pub(crate) fn mbr_of(internal: &[u8]) -> Option<Mbr> {
    read_geometry(internal).ok().and_then(|g| g.geom.mbr())
}

/// Total ordering for `ORDER BY` / `DISTINCT` / `GROUP BY` on geometry
/// columns. MySQL has no geometrically meaningful order; it sorts by the
/// internal binary, which is what we do (deterministic and stable).
pub(crate) fn compare(a: &[u8], b: &[u8]) -> Ordering {
    a.cmp(b)
}

/// Convert valid internal geometry to its structured JSON representation.
pub(crate) fn json_value(bytes: &[u8]) -> serde_json::Value {
    read_geometry(bytes)
        .and_then(|geometry| geometry_json_value(&geometry))
        .unwrap_or(serde_json::Value::Null)
}

pub(super) fn geometry_json_value(
    geometry: &types::Geometry,
) -> Result<serde_json::Value, QueryError> {
    if matches!(
        srs::require(geometry.srid, "GeoJSON conversion")?.axis_order,
        srs::AxisOrder::LatLong
    ) {
        let mut geom = geometry.geom.clone();
        geom.for_each_coord_mut(&mut |coord| std::mem::swap(&mut coord.x, &mut coord.y));
        Ok(geojson::geom_json(&geom))
    } else {
        Ok(geojson::geom_json(&geometry.geom))
    }
}
