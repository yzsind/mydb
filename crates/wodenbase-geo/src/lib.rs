//! Geometry types, codecs, spatial algorithms and SRS metadata.
//! SQL conditions, registry admission and caching belong to the caller.

pub mod algo;
mod error;
pub mod geojson;
pub mod relate;
pub mod srs;
pub mod types;
pub mod wkb;
pub mod wkt;

pub use error::{CodecError, Error, ErrorKind};
pub use types::{Coord, Geom, Geometry, Mbr};
pub use wkb::{read_geometry, read_wkb, write_geometry, write_wkb};
pub use wkt::{parse_wkt, write_wkt};

fn geo_err(kind: ErrorKind, message: impl Into<String>) -> Error {
    Error::new(kind, message.into())
}

fn invalid_gis_data(function: &str) -> Error {
    geo_err(
        ErrorKind::InvalidGisData,
        format!("Invalid GIS data provided to function {function}."),
    )
}

/// Syntactic well-formedness shared by all geometry input codecs. Topological
/// validity (self intersections, hole placement) remains ST_IsValid's job.
pub fn validate_shape(geom: &types::Geom) -> Result<(), Error> {
    use types::Geom;
    let line_ok = |cs: &[types::Coord]| cs.len() >= 2;
    let polygon_ok = |rings: &[Vec<types::Coord>]| {
        rings
            .iter()
            .all(|ring| ring.len() >= 4 && ring.first() == ring.last())
    };
    let valid = match geom {
        Geom::Point(_) | Geom::MultiPoint(_) => true,
        Geom::LineString(cs) => cs.is_empty() || line_ok(cs),
        Geom::Polygon(rings) => polygon_ok(rings),
        Geom::MultiLineString(lines) => lines.iter().all(|cs| line_ok(cs)),
        Geom::MultiPolygon(polygons) => polygons.iter().all(|rings| polygon_ok(rings)),
        Geom::GeometryCollection(geoms) => {
            for child in geoms {
                validate_shape(child)?;
            }
            return Ok(());
        }
    };
    let mut finite = true;
    geom.for_each_coord(&mut |c| finite &= c.x.is_finite() && c.y.is_finite());
    if !valid || !finite {
        return Err(invalid_gis_data("geometry input"));
    }
    Ok(())
}

#[cfg(test)]
use algo::{
    area, centroid, convex_hull, distance, distance_sphere, envelope, length, DEFAULT_SPHERE_RADIUS,
};
#[cfg(test)]
use geojson::{from_geojson, to_geojson};
#[cfg(test)]
use relate::{mbr_predicate, st_predicate, MbrOp, StOp};
#[cfg(test)]
mod tests;
