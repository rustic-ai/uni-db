// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

use anyhow::{Result, anyhow};
use std::collections::HashMap;
use uni_common::Value;

const EARTH_RADIUS_KM: f64 = 6371.0;

pub fn eval_spatial_function(name: &str, args: &[Value]) -> Result<Value> {
    match name {
        "POINT" => eval_point(args),
        "DISTANCE" => eval_distance(args),
        "POINT.WITHINBBOX" => eval_within_bbox(args),
        _ => Err(anyhow!("Unknown spatial function: {}", name)),
    }
}

fn eval_point(args: &[Value]) -> Result<Value> {
    if args.len() != 1 {
        return Err(anyhow!("point() requires exactly 1 map argument"));
    }

    let map = args[0]
        .as_object()
        .ok_or_else(|| anyhow!("point() requires a map argument"))?;
    check_point_keys(map)?;

    // Geographic point: {latitude, longitude}
    if map.contains_key("latitude") && map.contains_key("longitude") {
        let lat = map["latitude"]
            .as_f64()
            .ok_or_else(|| anyhow!("latitude must be a number"))?;
        let lon = map["longitude"]
            .as_f64()
            .ok_or_else(|| anyhow!("longitude must be a number"))?;

        if !(-90.0..=90.0).contains(&lat) {
            return Err(anyhow!("latitude must be between -90 and 90"));
        }
        if !(-180.0..=180.0).contains(&lon) {
            return Err(anyhow!("longitude must be between -180 and 180"));
        }

        return Ok(Value::Map(HashMap::from([
            ("type".to_string(), Value::String("Point".into())),
            ("crs".to_string(), Value::String("WGS84".into())),
            ("latitude".to_string(), Value::Float(lat)),
            ("longitude".to_string(), Value::Float(lon)),
        ])));
    }

    // Cartesian point: {x, y} or {x, y, z}
    if map.contains_key("x") && map.contains_key("y") {
        let x = map["x"]
            .as_f64()
            .ok_or_else(|| anyhow!("x must be a number"))?;
        let y = map["y"]
            .as_f64()
            .ok_or_else(|| anyhow!("y must be a number"))?;
        // A present-but-non-numeric `z` must error for parity with `x`/`y`,
        // rather than being silently dropped and downgrading the point to 2-D.
        // An absent or explicitly-null `z` legitimately yields a 2-D point.
        let z = match map.get("z") {
            Some(Value::Null) | None => None,
            Some(v) => Some(v.as_f64().ok_or_else(|| anyhow!("z must be a number"))?),
        };

        let crs = if z.is_some() {
            "Cartesian-3D"
        } else {
            "Cartesian"
        };

        let z_value = z.map_or(Value::Null, Value::Float);

        return Ok(Value::Map(HashMap::from([
            ("type".to_string(), Value::String("Point".into())),
            ("crs".to_string(), Value::String(crs.into())),
            ("x".to_string(), Value::Float(x)),
            ("y".to_string(), Value::Float(y)),
            ("z".to_string(), z_value),
        ])));
    }

    Err(anyhow!(
        "point() requires either {{latitude, longitude}} or {{x, y}}"
    ))
}

/// Refuses a key of `point()`'s map that the point it builds does not honour.
///
/// `{latitude, longitude}` builds a WGS-84 point and `{x, y[, z]}` a
/// Cartesian one; nothing else is read. `crs` and `srid` are accepted when
/// they name the CRS the coordinates build (`'cartesian'` / 7203,
/// `'cartesian-3d'` / 9157, `'wgs-84'` / 4326, any case), since that is
/// honoured; any other CRS (a 3-D WGS-84 point, `height`, a CRS that contradicts
/// the coordinates) is refused. Before this check every such key was dropped,
/// so `point({x: 1, y: 2, crs: 'wgs-84'})` built a Cartesian point.
fn check_point_keys(map: &HashMap<String, Value>) -> Result<()> {
    let geographic = map.contains_key("latitude") || map.contains_key("longitude");
    let (coordinates, built): (&[&str], (&str, i64)) = if geographic {
        (&["latitude", "longitude"], ("wgs-84", 4326))
    } else if map.get("z").is_some_and(|z| !z.is_null()) {
        (&["x", "y", "z"], ("cartesian-3d", 9157))
    } else {
        (&["x", "y", "z"], ("cartesian", 7203))
    };
    let mut keys: Vec<&String> = map.keys().collect();
    keys.sort();
    for key in keys {
        let value = &map[key];
        let honoured = match key.as_str() {
            k if coordinates.contains(&k) => true,
            "crs" => value
                .as_str()
                .is_some_and(|crs| crs.eq_ignore_ascii_case(built.0)),
            "srid" => value.as_i64() == Some(built.1),
            _ => false,
        };
        if !honoured {
            let detail = match key.as_str() {
                "crs" | "srid" => format!(
                    "key '{key}' ({}) does not name the CRS these coordinates build ({} / \
                     srid {}); point() builds WGS-84 2-D from {{latitude, longitude}} and \
                     Cartesian from {{x, y[, z]}}",
                    describe(value),
                    built.0,
                    built.1
                ),
                "height" => "key 'height' is not supported: a 3-D WGS-84 point is not \
                             supported; point() builds WGS-84 2-D from {latitude, longitude}"
                    .to_owned(),
                _ => format!(
                    "unknown key '{key}' in the map argument; this point reads {}, and \
                     optionally crs / srid",
                    coordinates.join(", ")
                ),
            };
            return Err(uni_common::options::OptionError::new(
                "point()",
                Some(key),
                uni_common::options::OptionErrorKind::Unknown,
                detail,
            )
            .into());
        }
    }
    Ok(())
}

/// A short rendering of a `crs` / `srid` value for an error message.
fn describe(value: &Value) -> String {
    match value {
        Value::String(s) => format!("'{s}'"),
        other => format!("{other:?}"),
    }
}

fn eval_distance(args: &[Value]) -> Result<Value> {
    if args.len() != 2 {
        return Err(anyhow!("distance() requires exactly 2 point arguments"));
    }

    let p1 = args[0]
        .as_object()
        .ok_or_else(|| anyhow!("First argument must be a point"))?;
    let p2 = args[1]
        .as_object()
        .ok_or_else(|| anyhow!("Second argument must be a point"))?;

    let crs1 = p1.get("crs").and_then(|v| v.as_str()).unwrap_or("");
    let crs2 = p2.get("crs").and_then(|v| v.as_str()).unwrap_or("");

    if crs1 != crs2 {
        return Err(anyhow!(
            "Cannot compute distance between points with different CRS"
        ));
    }

    match crs1 {
        "WGS84" => {
            let (lat1, lon1) = get_geo_coords(p1, "First point")?;
            let (lat2, lon2) = get_geo_coords(p2, "Second point")?;
            let (lat1, lon1) = (lat1.to_radians(), lon1.to_radians());
            let (lat2, lon2) = (lat2.to_radians(), lon2.to_radians());

            let dlat = lat2 - lat1;
            let dlon = lon2 - lon1;

            let a =
                (dlat / 2.0).sin().powi(2) + lat1.cos() * lat2.cos() * (dlon / 2.0).sin().powi(2);
            let c = 2.0 * a.sqrt().asin();

            Ok(Value::Float(EARTH_RADIUS_KM * c * 1000.0)) // Return meters
        }
        // The 2D "Cartesian" case is the 3D formula with z defaulting to 0 in both
        // points, so the two CRS variants share a single Euclidean computation.
        "Cartesian" | "Cartesian-3D" => {
            let (x1, y1) = get_cartesian_coords(p1, "First point")?;
            let (x2, y2) = get_cartesian_coords(p2, "Second point")?;
            let z1 = p1.get("z").and_then(|v| v.as_f64()).unwrap_or(0.0);
            let z2 = p2.get("z").and_then(|v| v.as_f64()).unwrap_or(0.0);

            Ok(Value::Float(
                ((x2 - x1).powi(2) + (y2 - y1).powi(2) + (z2 - z1).powi(2)).sqrt(),
            ))
        }
        _ => Err(anyhow!("Unknown coordinate reference system: {}", crs1)),
    }
}

/// Extract geographic coordinates (latitude, longitude) from a point object.
fn get_geo_coords(point: &HashMap<String, Value>, name: &str) -> Result<(f64, f64)> {
    let lat = point
        .get("latitude")
        .and_then(|v| v.as_f64())
        .ok_or_else(|| anyhow!("{} latitude must be a number", name))?;
    let lon = point
        .get("longitude")
        .and_then(|v| v.as_f64())
        .ok_or_else(|| anyhow!("{} longitude must be a number", name))?;
    Ok((lat, lon))
}

/// Extract Cartesian coordinates (x, y) from a point object.
fn get_cartesian_coords(point: &HashMap<String, Value>, name: &str) -> Result<(f64, f64)> {
    let x = point
        .get("x")
        .and_then(|v| v.as_f64())
        .ok_or_else(|| anyhow!("{} x must be a number", name))?;
    let y = point
        .get("y")
        .and_then(|v| v.as_f64())
        .ok_or_else(|| anyhow!("{} y must be a number", name))?;
    Ok((x, y))
}

/// Check if a point is within a bounding box defined by lower-left and upper-right corners.
/// Usage: point.withinBBox(point, lowerLeft, upperRight)
fn eval_within_bbox(args: &[Value]) -> Result<Value> {
    if args.len() != 3 {
        return Err(anyhow!(
            "point.withinBBox() requires 3 arguments: point, lowerLeft, upperRight"
        ));
    }

    let point = args[0]
        .as_object()
        .ok_or_else(|| anyhow!("First argument must be a point"))?;
    let lower_left = args[1]
        .as_object()
        .ok_or_else(|| anyhow!("Second argument must be a point (lower-left corner)"))?;
    let upper_right = args[2]
        .as_object()
        .ok_or_else(|| anyhow!("Third argument must be a point (upper-right corner)"))?;

    // For geographic points (WGS84)
    if point.contains_key("latitude") {
        let (lat, lon) = get_geo_coords(point, "Point")?;
        let (min_lat, min_lon) = get_geo_coords(lower_left, "Lower-left")?;
        let (max_lat, max_lon) = get_geo_coords(upper_right, "Upper-right")?;

        // When the box crosses the antimeridian its lower-left longitude is
        // greater than its upper-right longitude (e.g. 170E -> -170E). A plain
        // inclusive range would be empty and match nothing, so treat that case
        // as the union of the two wrapped intervals.
        let lon_in = if min_lon <= max_lon {
            (min_lon..=max_lon).contains(&lon)
        } else {
            lon >= min_lon || lon <= max_lon
        };
        return Ok(Value::Bool((min_lat..=max_lat).contains(&lat) && lon_in));
    }

    // For Cartesian points
    if point.contains_key("x") {
        let (x, y) = get_cartesian_coords(point, "Point")?;
        let (min_x, min_y) = get_cartesian_coords(lower_left, "Lower-left")?;
        let (max_x, max_y) = get_cartesian_coords(upper_right, "Upper-right")?;

        return Ok(Value::Bool(
            (min_x..=max_x).contains(&x) && (min_y..=max_y).contains(&y),
        ));
    }

    Err(anyhow!(
        "Point must have either latitude/longitude or x/y coordinates"
    ))
}
