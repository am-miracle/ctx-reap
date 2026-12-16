use ctx_reap_core::compact_json;
use serde::Deserialize;
use serde_json::Value;

#[derive(Deserialize)]
struct Fixtures {
    valid: Vec<ValidCase>,
    invalid: Vec<InvalidCase>,
}

#[derive(Deserialize)]
struct ValidCase {
    name: String,
    request: Value,
    expected: Value,
}

#[derive(Deserialize)]
struct InvalidCase {
    name: String,
    request: String,
}

#[test]
fn compaction_matches_shared_fixtures() {
    let fixtures: Fixtures =
        serde_json::from_str(include_str!("fixtures/compaction.json")).unwrap();

    for case in fixtures.valid {
        let result = compact_json(&case.request.to_string())
            .unwrap_or_else(|error| panic!("{}: {error}", case.name));
        let actual: Value = serde_json::from_str(&result).unwrap();
        assert_eq!(actual, case.expected, "{}", case.name);
    }

    for case in fixtures.invalid {
        assert!(compact_json(&case.request).is_err(), "{}", case.name);
    }
}
