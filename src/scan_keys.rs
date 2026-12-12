//! Bind explicit primary-key selectors to owned Read API keys in catalog order.
use duckdb_neo::value::Value;
use google_cloud_spanner::key::{Key, KeyRange, KeySet};
use google_cloud_spanner::types::TypeCode;
use google_cloud_spanner::value::Value as SpannerValue;

use crate::duck::{CallbackResult, LogicalTypeHandle, LogicalTypeId as Id};
use crate::schema::ColumnInfo;

pub(crate) fn build(
    points: Option<&Value>,
    ranges: Option<&Value>,
    names: &[String],
    columns: &[ColumnInfo],
) -> CallbackResult<KeySet> {
    let pk = names
        .iter()
        .map(|name| {
            columns
                .iter()
                .find(|column| &column.name == name)
                .ok_or_else(|| {
                    format!("Primary-key column {name:?} absent from scan schema").into()
                })
        })
        .collect::<CallbackResult<Vec<_>>>()?;
    let mut builder = KeySet::builder();
    if let Some(points) = points {
        for i in indices(points, "keys")? {
            builder = builder.add_key(key(&points.get_child(i)?, &pk)?);
        }
    }
    if let Some(ranges) = ranges {
        for i in indices(ranges, "key_ranges")? {
            builder = builder.add_range(range(&ranges.get_child(i)?, &pk)?);
        }
    }
    Ok(builder.build())
}

fn indices(value: &Value, name: &str) -> CallbackResult<std::ops::Range<usize>> {
    let ty = LogicalTypeHandle::from_neo(&value.logical_type()?)?;
    if !matches!(ty.id(), Id::List | Id::Array) {
        return Err(format!("{name} requires a LIST or fixed ARRAY").into());
    }
    Ok(0..value.child_count()?)
}

fn range(entry: &Value, pk: &[&ColumnInfo]) -> CallbackResult<KeyRange> {
    let ty = LogicalTypeHandle::from_neo(&entry.logical_type()?)?;
    if entry.is_null()? || ty.id() != Id::Struct {
        return Err("key_ranges entries require a non-NULL STRUCT with start and end".into());
    }
    let (mut start, mut end) = (None, None);
    let (mut start_closed, mut end_closed) = (true, false);
    for i in 0..ty.num_children() {
        let name = ty.child_name(i);
        let child = entry.get_child(i)?;
        match name.as_str() {
            "start" => start = Some(key(&child, pk)?),
            "end" => end = Some(key(&child, pk)?),
            "start_closed" | "end_closed" => {
                if ty.child(i).id() != Id::Boolean || child.is_null()? {
                    return Err(format!("{name} requires a non-NULL BOOLEAN").into());
                }
                let closed = child.get::<bool>()?.ok_or("missing range boundary flag")?;
                if name == "start_closed" {
                    start_closed = closed;
                } else {
                    end_closed = closed;
                }
            }
            _ => return Err(format!("Unknown key_ranges field {name:?}").into()),
        }
    }
    let start = start.ok_or("key_ranges requires start")?;
    let end = end.ok_or("key_ranges requires end")?;
    Ok(match (start_closed, end_closed) {
        (true, false) => KeyRange::closed_open(start, end),
        (true, true) => KeyRange::closed_closed(start, end),
        (false, false) => KeyRange::open_open(start, end),
        (false, true) => KeyRange::open_closed(start, end),
    })
}

fn key(value: &Value, pk: &[&ColumnInfo]) -> CallbackResult<Key> {
    let ty = LogicalTypeHandle::from_neo(&value.logical_type()?)?;
    if ty.id() != Id::Struct {
        let [column] = pk else {
            return Err("Composite keys require a named STRUCT".into());
        };
        return Ok(Key::new(vec![component(value, &ty, column)?]));
    }
    if value.is_null()? {
        return Err("A composite key requires a STRUCT value".into());
    }
    if ty.num_children() != pk.len() {
        return Err("Expected one STRUCT field per primary-key column".into());
    }
    let ordered = pk
        .iter()
        .map(|column| {
            let index = (0..ty.num_children())
                .find(|&i| ty.child_name(i) == column.name)
                .ok_or_else(|| format!("Missing primary-key field {:?}", column.name))?;
            component(&value.get_child(index)?, &ty.child(index), column)
        })
        .collect::<CallbackResult<Vec<_>>>()?;
    Ok(Key::new(ordered))
}

fn component(
    value: &Value,
    ty: &LogicalTypeHandle,
    column: &ColumnInfo,
) -> CallbackResult<SpannerValue> {
    // Spanner permits nullable primary-key columns. A NULL inside a selector
    // identifies that key; only the outer optional argument means "omitted".
    if value.is_null()? {
        return Ok(SpannerValue::null());
    }
    let code = column.spanner_type.code();
    let compatible = match code {
        TypeCode::Bool => ty.id() == Id::Boolean,
        TypeCode::Int64 | TypeCode::Enum => matches!(
            ty.id(),
            Id::Tinyint
                | Id::Smallint
                | Id::Integer
                | Id::Bigint
                | Id::UTinyint
                | Id::USmallint
                | Id::UInteger
                | Id::UBigint
        ),
        TypeCode::String => ty.id() == Id::Varchar && ty.get_alias().is_none(),
        TypeCode::Bytes => ty.id() == Id::Blob,
        TypeCode::Date => ty.id() == Id::Date,
        TypeCode::Timestamp => matches!(
            ty.id(),
            Id::Timestamp | Id::TimestampTZ | Id::TimestampS | Id::TimestampMs | Id::TimestampNs
        ),
        TypeCode::Numeric => ty.id() == Id::Decimal,
        TypeCode::Uuid => ty.id() == Id::Uuid,
        _ => false,
    };
    if !compatible {
        return Err(format!(
            "Primary-key field {:?} expects {code:?}, got {:?}",
            column.name,
            ty.id()
        )
        .into());
    }
    let json = crate::scalars::copy_scalar_json(value, ty)?;
    Ok(match json {
        serde_json::Value::String(s) => s.into(),
        serde_json::Value::Bool(b) => b.into(),
        serde_json::Value::Number(n) => {
            let integer = n.as_i64().ok_or("Primary-key integer exceeds INT64")?;
            if code == TypeCode::Enum && i32::try_from(integer).is_err() {
                return Err("Primary-key ENUM exceeds its signed 32-bit range".into());
            }
            SpannerValue::from(integer)
        }
        _ => return Err(format!("Invalid primary-key value for {:?}", column.name).into()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_key_components_preserve_wire_values() {
        let conn = crate::test_support::connection();
        for (ty, expression, expected) in [
            ("STRING", "'Grüße'", SpannerValue::from("Grüße")),
            ("BYTES", "from_hex('00ff')", SpannerValue::from("AP8=")),
            ("BOOL", "false", SpannerValue::from(false)),
            (
                "DATE",
                "DATE '1969-12-31'",
                SpannerValue::from("1969-12-31"),
            ),
            (
                "TIMESTAMP",
                "TIMESTAMP_NS '2000-01-01 00:00:00.000000001'",
                SpannerValue::from("2000-01-01T00:00:00.000000001Z"),
            ),
            (
                "NUMERIC",
                "-1.500::DECIMAL(8,3)",
                SpannerValue::from("-1.5"),
            ),
            (
                "UUID",
                "'12345678-1234-4321-8765-123456789abc'::UUID",
                SpannerValue::from("12345678-1234-4321-8765-123456789abc"),
            ),
            (
                "INT64",
                "9223372036854775807::UBIGINT",
                SpannerValue::from(i64::MAX),
            ),
            ("ENUM<pkg.Status>", "-1", SpannerValue::from(-1_i64)),
        ] {
            let sql = format!("SELECT {expression}");
            let mut rows = conn.query(&sql, duckdb_neo::Parameters::None).unwrap();
            let chunk = rows.next_chunk().unwrap().unwrap();
            let raw = chunk
                .get_vector_at::<duckdb_neo::vector::Unknown>(0)
                .unwrap()
                .get_value_slow(0)
                .unwrap();
            let native = LogicalTypeHandle::from_neo(&raw.logical_type().unwrap()).unwrap();
            let column = ColumnInfo {
                name: "K".into(),
                spanner_type: crate::types::parse_spanner_type(ty).unwrap(),
                is_generated: false,
            };
            assert_eq!(
                component(&raw, &native, &column).unwrap(),
                expected,
                "{ty} {sql}"
            );
        }
    }
}
