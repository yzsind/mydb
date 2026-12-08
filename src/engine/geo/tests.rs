//! Unit tests for the geometry codec and algorithms.

use super::types::*;
use super::*;

fn g(wkt: &str) -> Geom {
    parse_wkt(wkt).unwrap_or_else(|e| panic!("parse {wkt}: {}", e.message()))
}

#[test]
fn spatial_codec_errors_preserve_sql_codes_states_and_messages() {
    let cases = [
        (read_wkb(&[]).unwrap_err(), 3037, "22023", "Invalid GIS data provided (truncated WKB)."),
        (geojson::from_geojson_sql("{", None, true).unwrap_err(), 3072, "HY000", "Invalid GeoJSON data provided (invalid JSON)."),
        (geojson::from_geojson_sql(r#"{"type":"Feature","geometry":null}"#, None, true).unwrap_err(), 3070, "HY000", "Invalid GeoJSON data: missing required member 'properties'."),
        (geojson::from_geojson_sql(r#"{"type":"Point","coordinates":[1,2,3]}"#, None, false).unwrap_err(), 3073, "HY000", "GeoJSON coordinates have more than two dimensions."),
        (geojson::from_geojson_sql(r#"{"type":"GeometryCollection","geometries":[{"type":"Point","coordinates":[1,2],"crs":{}}]}"#, None, true).unwrap_err(), 3672, "HY000", "Member 'crs' must be specified in the top level GeoJSON object."),
    ];
    for (error, code, state, message) in cases {
        assert_eq!(error.code(), code);
        assert_eq!(error.sql_state().as_str(), state);
        assert_eq!(error.message(), message);
    }
}

#[test]
fn borrowed_spatial_predicates_preserve_owned_results_and_errors() {
    let mut values = [
        "POINT(1 1)",
        "POINT(0 0)",
        "MULTIPOINT(1 1,2 2)",
        "LINESTRING(0 0,4 4)",
        "POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,2 1,2 2,1 2,1 1))",
        "MULTIPOLYGON(((0 0,2 0,2 2,0 2,0 0)),((2 2,4 2,4 4,2 4,2 2)))",
        "GEOMETRYCOLLECTION(POINT(1 1),LINESTRING(0 0,4 4))",
        "GEOMETRYCOLLECTION EMPTY",
    ]
    .into_iter()
    .map(|wkt| {
        crate::types::Value::Geometry(
            write_geometry(&Geometry {
                srid: 0,
                geom: g(wkt),
            })
            .unwrap(),
        )
    })
    .collect::<Vec<_>>();
    for srid in [3857, 4326] {
        values.push(crate::types::Value::Geometry(
            write_geometry(&Geometry {
                srid,
                geom: g("POINT(1 1)"),
            })
            .unwrap(),
        ));
        values.push(crate::types::Value::Geometry(
            write_geometry(&Geometry {
                srid,
                geom: g("POLYGON((0 0,2 0,2 2,0 2,0 0))"),
            })
            .unwrap(),
        ));
    }
    values.extend([
        crate::types::Value::Null,
        crate::types::Value::Bytes(vec![0]),
        crate::types::Value::String("POINT(1 1)".into()),
    ]);
    for name in [
        "MBRCONTAINS",
        "MBRWITHIN",
        "MBRINTERSECTS",
        "MBRDISJOINT",
        "MBREQUALS",
        "MBRTOUCHES",
        "MBROVERLAPS",
        "MBRCOVEREDBY",
        "MBRCOVERS",
        "ST_INTERSECTS",
        "ST_DISJOINT",
        "ST_CONTAINS",
        "ST_WITHIN",
        "ST_EQUALS",
        "ST_TOUCHES",
        "ST_CROSSES",
        "ST_OVERLAPS",
    ] {
        let predicate = sql::function_spec(name)
            .unwrap()
            .binary_predicate()
            .unwrap();
        for left in &values {
            for right in &values {
                let expected = sql::eval(name, name, &[left.clone(), right.clone()]);
                let actual = predicate.eval(name, left, right);
                match (expected, actual) {
                    (Ok(expected), Ok(actual)) => {
                        assert_eq!(actual, expected, "{name}: {left:?} / {right:?}")
                    }
                    (Err(expected), Err(actual)) => {
                        assert_eq!(actual.code(), expected.code());
                        assert_eq!(actual.message(), expected.message());
                    }
                    (expected, actual) => panic!("{name}: owned {expected:?}, borrowed {actual:?}"),
                }
            }
        }
    }
}

#[test]
fn wkb_internal_roundtrip_with_srid() {
    let internal = parse_wkt_internal("POINT(3 4)", 4326).unwrap();
    // SRID prefix is little-endian 4326.
    assert_eq!(&internal[0..4], &4326u32.to_le_bytes());
    let parsed = read_geometry(&internal).unwrap();
    assert_eq!(parsed.srid, 4326);
    assert_eq!(parsed.geom, Geom::Point(Coord { x: 3.0, y: 4.0 }));
    // Re-encode is byte-stable.
    assert_eq!(write_geometry(&parsed).unwrap(), internal);
    assert_eq!(to_text(&internal), "POINT(3 4)");
}

#[test]
fn wkb_rejects_nan_coordinates_in_both_byte_orders_and_nested_geometries() {
    for little_endian in [true, false] {
        let mut point = vec![u8::from(little_endian)];
        if little_endian {
            point.extend_from_slice(&1u32.to_le_bytes());
            point.extend_from_slice(&f64::NAN.to_le_bytes());
            point.extend_from_slice(&1.0f64.to_le_bytes());
        } else {
            point.extend_from_slice(&1u32.to_be_bytes());
            point.extend_from_slice(&f64::NAN.to_be_bytes());
            point.extend_from_slice(&1.0f64.to_be_bytes());
        }
        let err = read_wkb(&point).unwrap_err();
        assert_eq!(
            err.code(),
            crate::error::catalog::ER_GIS_INVALID_DATA.code().get()
        );

        let mut internal = 0u32.to_le_bytes().to_vec();
        internal.extend_from_slice(&point);
        assert!(normalize_internal(&internal).is_err());

        let mut collection = vec![1u8];
        collection.extend_from_slice(&7u32.to_le_bytes());
        collection.extend_from_slice(&1u32.to_le_bytes());
        collection.extend_from_slice(&point);
        assert!(read_wkb(&collection).is_err());
    }
    let mut infinite = vec![1u8];
    infinite.extend_from_slice(&1u32.to_le_bytes());
    infinite.extend_from_slice(&f64::INFINITY.to_le_bytes());
    infinite.extend_from_slice(&1.0f64.to_le_bytes());
    // All constructors now reject non-finite coordinates consistently;
    // topology kernels must never receive infinities either.
    assert_eq!(
        read_wkb(&infinite).unwrap_err().code(),
        crate::error::catalog::ER_GIS_INVALID_DATA.code().get()
    );
    infinite[5..13].copy_from_slice(&f64::NEG_INFINITY.to_le_bytes());
    assert!(read_wkb(&infinite).is_err());
}
