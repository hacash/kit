//! Node response contract shared by v1 and v2. Only v2 applies HTTP statuses.
use serde_json::{json, Value};
use server::http::{ResponsePolicy, StatusCode as S};

pub(super) const POLICY: ResponsePolicy = ResponsePolicy {
    failure,
    status,
    submission_timeout,
    next_header: "x-next-height",
};

fn failure(e: &sys::Error, retry: bool) -> Value {
    if e.is("history_index_building") {
        return json!({"ret":2,"code":"history_index_building","retry":true,"err":e.to_string()});
    }
    let mut v = json!({"ret":1,"err":e.to_string()});
    // Application classes live in Error's additional class slot. Expose only
    // our documented API classes, keeping the original protocol class otherwise.
    let public = [
        "transaction_not_found",
        "receipt_corrupt",
        "history_index_failed",
        "invalid_parameter",
        "invalid_selector",
        "cursor_invalidated",
        "status_conflict",
        "response_too_large",
        "not_found",
    ];
    if let Some(code) = public.into_iter().find(|c| e.is(c)).or_else(|| e.class()) {
        v["code"] = json!(code);
    }
    if retry {
        v["ret"] = json!(2);
        v["retry"] = json!(true);
        v["category"] = json!("read_conflict");
    }
    v
}

fn status(v: &mut Value) -> S {
    if v["ret"] != 0 && v.get("code").is_none() {
        v["code"] = match v["status"].as_str() {
            Some("stale" | "already_known" | "side_branch" | "deferred" | "bid_window") => {
                v["status"].clone()
            }
            _ => json!("request_failed"),
        };
    }
    match (v["ret"].as_u64(), v["code"].as_str(), v["status"].as_str()) {
        (Some(2), _, Some("unknown" | "deferred")) => S::ACCEPTED,
        (Some(2), _, _) => S::SERVICE_UNAVAILABLE,
        (Some(1), Some("receipt_corrupt" | "history_index_failed"), _) => S::INTERNAL_SERVER_ERROR,
        (Some(1), Some("transaction_not_found" | "not_found"), _) => S::NOT_FOUND,
        (
            Some(1),
            Some(
                "ambiguous_transaction"
                | "cursor_invalidated"
                | "stale"
                | "side_branch"
                | "already_known"
                | "pool_rejected",
            ),
            _,
        ) => S::CONFLICT,
        (Some(1), Some("response_too_large"), _) => S::PAYLOAD_TOO_LARGE,
        (Some(1), _, _) => S::BAD_REQUEST,
        _ => S::OK,
    }
}

fn submission_timeout(hint: Option<&str>) -> Value {
    let check_by = hint.unwrap_or("hash");
    json!({"ret":2,"status":"unknown","retry":false,"code":"submission_unknown",
        "check_by":check_by,"err":if check_by=="height" {"submission timed out; check by height"}else{"submission timed out; check by hash"}})
}
