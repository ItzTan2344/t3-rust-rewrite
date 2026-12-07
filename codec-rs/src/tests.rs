use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{js, schema::*};

#[test]
fn js_bridge_values() {
    let undefined = js::undefined();
    let lone = js::encode_utf16(&[0xd800]);
    assert_eq!(js::utf16_units(&lone), Some(vec![0xd800]));
    assert_eq!(
        js::js_string(&json!([null, undefined, [true, 1e21], lone])),
        ",,true,1e+21,\u{fffd}"
    );
    assert!(
        js::num_marker(&js::float_value(-0.0))
            .unwrap()
            .is_sign_negative()
    );
    assert_eq!(js::js_string(&js::float_value(-0.0)), "0");
    assert_eq!(js::js_trim("\u{feff}\u{a0}\u{3000}a\u{85}"), "a\u{85}");
    let mut sum = js::Sum::Num(2.0);
    sum.add(&json!(true));
    sum.add(&json!(["x", 1]));
    sum.add(&Value::Null);
    sum.add(&json!(false));
    sum.add(&js::undefined());
    assert_eq!(sum.to_value(), json!("3x,1nullfalseundefined"));
}

#[test]
fn schema_presence_and_forward_compatibility() {
    #[derive(Debug, Deserialize, Serialize)]
    struct Fields {
        #[serde(deserialize_with = "required_nullable")]
        required: Option<String>,
        #[serde(
            default,
            deserialize_with = "optional",
            skip_serializing_if = "Option::is_none"
        )]
        optional: Option<String>,
        #[serde(
            default,
            deserialize_with = "optional_nullable",
            skip_serializing_if = "Option::is_none"
        )]
        either: Option<Option<String>>,
        #[serde(
            default,
            deserialize_with = "forward_compatible",
            skip_serializing_if = "Option::is_none"
        )]
        omitted: Option<String>,
        #[serde(default, deserialize_with = "forward_compatible")]
        neutral: Option<String>,
        #[serde(default, with = "forward_array")]
        values: Vec<String>,
        #[serde(default)]
        defaulted: String,
    }

    assert!(serde_json::from_value::<Fields>(json!({})).is_err());
    assert!(serde_json::from_value::<Fields>(json!({"required": null, "optional": null})).is_err());
    assert!(
        serde_json::from_value::<Fields>(json!({"required": null, "defaulted": null})).is_err()
    );
    let fields: Fields = serde_json::from_value(json!({
        "required": null, "either": null, "omitted": 42, "neutral": false, "values": ["ok", 0], "extra": 1,
    })).unwrap();
    assert_eq!(
        serde_json::to_value(fields).unwrap(),
        json!({
            "required": null, "either": null, "neutral": null, "values": ["ok"], "defaulted": "",
        })
    );

    #[derive(Debug, Deserialize, Serialize, PartialEq)]
    #[serde(tag = "_tag")]
    enum Known {
        A { count: i32 },
    }
    let decode = |value| ForwardUnion::<Known>::decode(value, "_tag", &["A"]);
    assert!(decode(json!({"_tag": "A"})).is_err());
    assert_eq!(
        decode(json!({"_tag":"A", "count": 3})).unwrap(),
        ForwardUnion::Known(Known::A { count: 3 })
    );
    let unknown = decode(json!({"_tag":"B"})).unwrap();
    assert_eq!(
        unknown,
        ForwardUnion::Unknown {
            tag: "_tag".into(),
            value: "B".into()
        }
    );
    assert!(serde_json::to_value(unknown).is_err());
}

#[test]
fn schema_numbers_strings_and_defects() {
    #[derive(Debug, Deserialize, Serialize)]
    struct Fields {
        #[serde(with = "number")]
        number: f64,
        #[serde(with = "int")]
        int: i64,
        #[serde(with = "trimmed_non_blank")]
        id: String,
        #[serde(with = "git_ref_name")]
        git: String,
        #[serde(with = "cli_args_string")]
        args: String,
        defect: Defect,
    }

    let mut input = json!({
        "number": "-Infinity", "int": 1.0, "id": "\u{feff}x\u{3000}", "git": " \u{a0}ref ", "args": " a\\  ",
        "defect": {"message": "outer", "stack": "private", "cause": {"name": "TypeError", "message": "inner", "cause": null}},
    });
    let mut fields: Fields = serde_json::from_value(input.clone()).unwrap();
    assert_eq!(fields.number, f64::NEG_INFINITY);
    fields.id = " x\t".into();
    assert_eq!(
        serde_json::to_value(&fields).unwrap(),
        json!({
            "number": "-Infinity", "int": 1, "id": "x", "git": "\u{a0}ref", "args": "a\\ ",
            "defect": {"name": "Error", "message": "outer", "cause": {"name": "TypeError", "message": "inner", "cause": null}},
        })
    );
    input["int"] = json!(9_007_199_254_740_992_u64);
    assert!(serde_json::from_value::<Fields>(input).is_err());
    fields.int = i64::MAX;
    assert!(serde_json::to_value(fields).is_err());
}

#[test]
fn dates_match_effect_date_time_examples() {
    #[derive(Debug, Deserialize, Serialize)]
    struct Date(#[serde(with = "date_time_utc")] i64);

    for (input, expected) in [
        ("2024", "2024-01-01T00:00:00.000Z"),
        ("2024-02-30", "2024-03-01T00:00:00.000Z"),
        ("2024-01-01T12:00:00.123456", "2024-01-01T12:00:00.123Z"),
        ("2024-01-01T12:00+0130", "2024-01-01T10:30:00.000Z"),
        ("2024-01-01 12:00+01", "2024-01-01T11:00:00.000Z"),
        ("2/3/24", "2024-02-03T00:00:00.000Z"),
        ("Tue, 02 Jan 2024 15:04:05 GMT", "2024-01-02T15:04:05.000Z"),
        ("+275760-09-13", "+275760-09-13T00:00:00.000Z"),
        ("-271821-04-20", "-271821-04-20T00:00:00.000Z"),
    ] {
        let date: Date = serde_json::from_value(json!(input)).unwrap();
        assert_eq!(
            serde_json::to_value(date).unwrap(),
            json!(expected),
            "{input}"
        );
    }
    for input in [
        "2024-13-01",
        "2024-01-01T24:00:00.0001",
        "2024-01-01T12:00+01",
        "+275760-09-14",
    ] {
        assert!(
            serde_json::from_value::<Date>(json!(input)).is_err(),
            "{input}"
        );
    }
}
