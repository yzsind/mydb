use std::cell::Cell;
use wodenbase_geo::{
    parse_wkt, read_geometry, read_wkb, write_geometry, CodecError, ErrorKind, Geometry,
};

#[test]
fn internal_axis_context_preserves_nested_geometries_and_wire_coordinates() {
    for text in [
        "POINT(3 4)",
        "LINESTRING(1 2,3 4)",
        "POLYGON((1 2,3 4,5 2,1 2))",
        "MULTIPOINT(1 2,3 4)",
        "MULTILINESTRING((1 2,3 4))",
        "MULTIPOLYGON(((1 2,3 4,5 2,1 2)))",
        "GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(3 4,5 6))",
        "GEOMETRYCOLLECTION EMPTY",
    ] {
        let geometry = Geometry::new(4326, parse_wkt(text).unwrap());
        for swap in [false, true] {
            let calls = Cell::new(0);
            let context = |srid| {
                assert_eq!(srid, 4326);
                calls.set(calls.get() + 1);
                Ok::<_, ()>(swap)
            };
            let bytes = write_geometry(&geometry, context).unwrap();
            assert_eq!(calls.get(), 1);
            assert_eq!(&bytes[..4], &4326u32.to_le_bytes());
            let mut wire_geom = geometry.geom.clone();
            if swap {
                wire_geom.for_each_coord_mut(&mut |c| std::mem::swap(&mut c.x, &mut c.y));
            }
            assert_eq!(read_wkb(&bytes[4..]).unwrap(), wire_geom);
            assert_eq!(read_geometry(&bytes, context).unwrap(), geometry);
            assert_eq!(calls.get(), 2);
        }
    }
}

#[test]
fn internal_codec_preserves_caller_failures_without_remapping() {
    #[derive(Debug, PartialEq, Eq)]
    struct Failure(u64);
    let geometry = Geometry::new(4326, parse_wkt("POINT(3 4)").unwrap());
    let bytes = write_geometry(&geometry, |_| Ok::<_, Failure>(false)).unwrap();
    assert_eq!(
        read_geometry(&bytes, |_| Err(Failure(17))),
        Err(CodecError::Context(Failure(17)))
    );
    assert_eq!(
        write_geometry(&geometry, |_| Err(Failure(23))),
        Err(CodecError::Context(Failure(23)))
    );
}

#[test]
fn malformed_internal_geometry_is_rejected_before_context_lookup() {
    let point = Geometry::new(4326, parse_wkt("POINT(3 4)").unwrap());
    let valid = write_geometry(&point, |_| Ok::<_, ()>(false)).unwrap();
    let mut trailing = valid.clone();
    trailing.push(0);
    let mut nonfinite = valid;
    nonfinite[9..17].copy_from_slice(&f64::NAN.to_le_bytes());
    for bytes in [vec![], vec![0; 4], trailing, nonfinite] {
        let result = read_geometry(&bytes, |_| -> Result<bool, ()> {
            panic!("malformed WKB must not trigger registry lookup")
        });
        let Err(CodecError::Geometry(error)) = result else {
            panic!("expected a geometry error")
        };
        assert_eq!(error.kind(), ErrorKind::InvalidGisData);
    }
}

#[test]
fn independent_srs_seed_retains_order_cardinality_axes_and_units() {
    use wodenbase_geo::srs::{self, AxisOrder, SrsKind};
    let definitions = srs::load_definitions().unwrap();
    assert_eq!(definitions.len(), 5_152);
    assert!(definitions.windows(2).all(|pair| pair[0].id < pair[1].id));
    let wgs84 = definitions.iter().find(|srs| srs.id == 4326).unwrap();
    assert_eq!(wgs84.name, "WGS 84");
    assert_eq!(wgs84.kind, SrsKind::Geographic);
    assert_eq!(wgs84.axis_order, AxisOrder::LatLong);
    assert_eq!(srs::find_unit("metre").unwrap().conversion_factor, 1.0);
}
