// Cases checked against fastest-validator 1.19.1 (the values are what it answers).

use super::*;

fn compile_err(schema: Value) -> String {
    match Check::new(Some(&schema), "action", &"t.a".into()) {
        Err(e) => e.message.clone(),
        Ok(_) => "compiled".into(),
    }
}

/// What `verify` leaves in `params`, and its errors without the message.
fn verify(schema: Value, mut params: Value) -> (Value, Vec<Value>) {
    let check = Check::new(Some(&schema), "action", &"t.a".into())
        .unwrap()
        .unwrap();
    let errors = check.verify(&mut params);
    (params, errors)
}

fn kinds(errors: &[Value]) -> Vec<&str> {
    errors.iter().map(|e| e["type"].as_str().unwrap()).collect()
}

#[test]
fn schemas_that_do_not_compile_in_js_are_refused() {
    for (schema, reason) in [
        (json!({ "a": "strng" }), "Invalid 'strng' type"),
        (json!({ "a": [] }), "Invalid schema."),
        (
            json!({ "a": { "type": "tuple", "items": [] } }),
            "must not be an empty array",
        ),
        (
            json!({ "a": { "type": "enum" } }),
            "'values' field must be an array",
        ),
        (
            json!({ "a": { "type": "string", "pattern": "(" } }),
            "Unterminated group",
        ),
        (
            json!({ "a": { "type": "string", "pattern": "a", "patternFlags": "gg" } }),
            "Invalid flags",
        ),
        (
            json!({ "a": { "type": "string", "contains": "a\"b" } }),
            "Invalid or unexpected token",
        ),
    ] {
        assert!(compile_err(schema.clone()).contains(reason), "{schema}");
    }
}

#[test]
fn options_pasted_into_generated_code_read_as_numbers() {
    let (_, errors) = verify(
        json!({ "a": { "type": "number", "min": "5" } }),
        json!({ "a": 1 }),
    );
    assert_eq!(errors[0]["expected"], json!(5));
}

#[test]
fn a_label_names_the_field_and_is_kept_in_the_error() {
    let (_, errors) = verify(
        json!({ "a": { "type": "string", "label": "Alpha" } }),
        json!({}),
    );
    assert_eq!(errors[0]["message"], "The 'Alpha' field is required.");
    assert_eq!(errors[0]["label"], "Alpha");
}

#[test]
fn a_root_that_is_not_an_object_changes_nothing() {
    let schema = json!({ "$$root": true, "type": "string", "trim": true });
    assert_eq!(verify(schema, json!(" a ")), (json!(" a "), vec![]));
}

#[test]
fn errors_show_an_array_as_its_items_leave_it() {
    let schema = json!({ "a": { "type": "array", "contains": "z", "items": "string|convert" } });
    let (_, errors) = verify(schema, json!({ "a": [1, 2] }));
    assert_eq!(errors[0]["actual"], json!(["1", "2"]));
}

#[test]
fn multi_removes_what_a_forbidden_rule_removes() {
    let schema =
        json!({ "a": { "type": "multi", "rules": [{ "type": "forbidden", "remove": true }] } });
    assert_eq!(verify(schema, json!({ "a": 1 })).0, json!({}));
}

#[test]
fn regexes_work_on_utf16_units_without_u_and_code_points_with_it() {
    let pattern = |p: &str, flags: &str, text: &str| {
        let schema = json!({ "a": { "type": "string", "pattern": p, "patternFlags": flags } });
        verify(schema, json!({ "a": text })).1.is_empty()
    };
    assert!(!pattern("^.$", "", "😀") && pattern("^.$", "u", "😀"));
    assert!(pattern("^(a*)*$", "", "") && pattern("^(a)\\1$", "", "aa"));
    assert!(pattern("(?<=a)b", "", "ab") && !pattern("(?<!a)b", "", "ab"));
    assert!(pattern("(?<n>a)\\k<n>", "", "aa") && !pattern("^[^]$", "", "😀"));
    assert!(!pattern("k", "i", "\u{212a}") && pattern("k", "iu", "\u{212a}"));
    assert!(pattern("^\\w+$", "i", "ab_1") && !pattern("^\\w+$", "", "é"));
    // Catastrophic backtracking gives up instead of hanging.
    assert!(!pattern("^(a+)+$", "", &("a".repeat(40) + "!")));
}

#[test]
fn currency_separators_are_regex_source_as_in_js() {
    let schema = json!({ "a": { "type": "currency", "currencySymbol": "$", "thousandSeparator": ".", "decimalSeparator": "," } });
    assert!(verify(schema, json!({ "a": "$1,000.000" })).1.is_empty());
}

#[test]
fn date_conversion_reads_arrays_and_rejects_broken_iso_forms() {
    let date = |v: Value| kinds(&verify(json!({ "a": "date|convert" }), json!({ "a": v })).1).len();
    assert_eq!(date(json!([1])), 0);
    assert_eq!(date(json!("2020-01-01T10:00:00.Z")), 1);
    assert_eq!(date(json!("2020-01-01T10:00:00+24:00")), 1);
}
