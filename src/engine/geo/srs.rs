//! Admitted process-wide cache for the independent SRS metadata parser.
use crate::engine::executor::mem_budget::{ControlledMemoryCategory, ControlledMemoryCharge};
use crate::types::QueryError;
use std::sync::OnceLock;
use wodenbase_geo::srs::SRS_REGISTRY_RESERVATION_BYTES;
pub(crate) use wodenbase_geo::srs::{find_unit, units, AxisOrder, SrsDefinition, SrsKind};

struct SrsRegistry {
    definitions: Vec<SrsDefinition>,
    _charge: ControlledMemoryCharge,
}

static REGISTRY: OnceLock<Result<SrsRegistry, String>> = OnceLock::new();

pub(crate) fn all() -> Result<&'static [SrsDefinition], QueryError> {
    registry().map(|registry| registry.definitions.as_slice())
}

pub(crate) fn find(id: u32) -> Result<Option<&'static SrsDefinition>, QueryError> {
    let definitions = all()?;
    Ok(definitions
        .binary_search_by_key(&id, |definition| definition.id)
        .ok()
        .map(|index| &definitions[index]))
}

pub(crate) fn require(id: u32, function: &str) -> Result<&'static SrsDefinition, QueryError> {
    find(id)?.ok_or_else(|| {
        crate::engine::geo::geo_err(
            crate::error::catalog::ER_SRS_NOT_FOUND,
            format!("There is no spatial reference system with SRID {id} for function {function}."),
        )
    })
}

fn registry() -> Result<&'static SrsRegistry, QueryError> {
    match REGISTRY.get_or_init(load_registry) {
        Ok(registry) => Ok(registry),
        Err(message) => Err(crate::storage::error(
            crate::error::catalog::ER_OUTOFMEMORY,
            message.clone(),
        )),
    }
}

fn load_registry() -> Result<SrsRegistry, String> {
    let charge = ControlledMemoryCharge::try_new(
        ControlledMemoryCategory::DerivedCache,
        SRS_REGISTRY_RESERVATION_BYTES,
    )
    .map_err(|error| error.message().to_string())?;
    let definitions = wodenbase_geo::srs::load_definitions()?;
    Ok(SrsRegistry {
        definitions,
        _charge: charge,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mysql8046_seed_has_expected_cardinality_and_landmarks() {
        let definitions = all().unwrap();
        assert_eq!(definitions.len(), 5_152);
        assert_eq!(find(0).unwrap().unwrap().kind, SrsKind::Cartesian);
        let wgs84 = find(4326).unwrap().unwrap();
        assert_eq!(wgs84.name, "WGS 84");
        assert_eq!(wgs84.kind, SrsKind::Geographic);
        assert_eq!(wgs84.axis_order, AxisOrder::LatLong);
        assert_eq!(find(3857).unwrap().unwrap().kind, SrsKind::Projected);
    }

    #[test]
    fn spatial_srs_cache_retains_one_admitted_reservation() {
        use crate::engine::executor::mem_budget::controlled_memory_snapshot;
        let before = controlled_memory_snapshot().2[3];
        let definitions = all().unwrap();
        assert_eq!(controlled_memory_snapshot().2[3] - before, 12 * 1024 * 1024);
        let admitted = controlled_memory_snapshot().2[3];
        for id in [0, 3857, 4326] {
            assert!(find(id).unwrap().is_some());
        }
        assert!(std::ptr::eq(definitions, all().unwrap()));
        assert_eq!(controlled_memory_snapshot().2[3], admitted);
    }

    #[test]
    fn spatial_srs_admission_failure_is_cached_and_preserves_codec_errors() {
        use crate::engine::executor::mem_budget::{
            controlled_memory_snapshot, with_test_effective_memory_limit,
        };
        use crate::engine::geo::types::{Coord, Geom, Geometry};
        use crate::engine::geo::{read_geometry, write_geometry};
        let before = controlled_memory_snapshot().2[3];
        let failure = with_test_effective_memory_limit(8 * 1024 * 1024, || all().unwrap_err());
        assert_eq!(failure.code(), 1037);
        assert_eq!(failure.sql_state().as_str(), "HY001");
        assert_eq!(all().unwrap_err(), failure);
        assert_eq!(controlled_memory_snapshot().2[3], before);

        let geometry = Geometry::new(4326, Geom::Point(Coord { x: 3.0, y: 4.0 }));
        let mut bytes = 4326u32.to_le_bytes().to_vec();
        bytes.extend_from_slice(&wodenbase_geo::write_wkb(&geometry.geom));
        assert_eq!(read_geometry(&bytes).unwrap_err(), failure);
        assert_eq!(write_geometry(&geometry).unwrap_err(), failure);
        assert_eq!(read_geometry(&bytes[..5]).unwrap_err().code(), 3037);
        let cartesian = Geometry::new(0, geometry.geom);
        let bytes = write_geometry(&cartesian).unwrap();
        assert_eq!(read_geometry(&bytes).unwrap(), cartesian);
    }
}
