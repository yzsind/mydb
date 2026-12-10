# `ST_POINTFROMGEOHASH`

## Description

Constructs a point from a geohash.

## Syntax

```sql
ST_POINTFROMGEOHASH(geohash, srid)
```

## Parameters

| Parameter | Required | Accepted Types | Description |
| --- | --- | --- | --- |
| `geohash` | Yes | String | The geohash to decode |
| `srid` | Yes | Non-negative integer | The SRID of the resulting point |

## Return Value

Returns a POINT with the requested SRID; returns `NULL` when any required argument is `NULL`. Longitude and latitude use the same cell-bounded decimal rounding as ST_LONGFROMGEOHASH and ST_LATFROMGEOHASH. Coordinate order follows the target SRS: SRID 0 uses longitude/latitude, while EPSG:4326 uses latitude/longitude. This assigns an SRS; it does not perform a projection transform.

## Examples

```sql
SELECT ST_ASTEXT(ST_POINTFROMGEOHASH('wx4fbxxf',0));
```

Result:

```text
POINT(116.4 39.9)
```

## Notes

- See [spatial inputs and diagnostics](README.md#spatial-inputs-and-diagnostics) for encoding, SRID, empty-geometry, and geometry-type rules.

## Related Functions

[`ST_GEOHASH`](st_geohash.md), [`ST_LATFROMGEOHASH`](st_latfromgeohash.md), [`ST_LONGFROMGEOHASH`](st_longfromgeohash.md).
