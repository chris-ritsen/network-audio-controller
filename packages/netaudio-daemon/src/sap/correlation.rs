use serde_json::{json, Value};
use std::sync::Arc;

const BY_DESTINATION: &str = "destination";
const BY_SESSION: &str = "session_id";

fn text(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => Some(text.clone()),
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

fn received_at(flow: &Value, endpoints: &Value) -> bool {
    ["primary_destination", "secondary_destination"]
        .iter()
        .map(|field| &flow[*field])
        .filter(|destination| destination.is_object())
        .any(|destination| {
            endpoints.as_array().is_some_and(|endpoints| {
                endpoints.iter().any(|endpoint| {
                    endpoint["ipv4_address"].is_string()
                        && endpoint["ipv4_address"] == destination["address"]
                        && text(&endpoint["udp_port"]).is_some()
                        && text(&endpoint["udp_port"]) == text(&destination["port"])
                })
            })
        })
}

pub fn announced_session(
    flows: &Value,
    source: &Value,
    session: &Value,
    endpoints: &Value,
) -> Option<(String, &'static str)> {
    let source = source.as_str()?;
    let session = text(session)?;

    if flows.get(format!("{source}/{session}")).is_some() {
        return Some((session, BY_SESSION));
    }

    let mut candidates = flows
        .as_object()?
        .values()
        .filter(|flow| flow["source_ipv4"] == source && received_at(flow, endpoints));
    let candidate = candidates.next()?;

    if candidates.next().is_some() {
        return None;
    }

    Some((text(&candidate["session_id"])?, BY_DESTINATION))
}

fn correlation(flow: &Value, flows: &Value) -> Option<Value> {
    let identity = flow.get("external_identity")?;

    if identity.is_null() {
        return None;
    }

    Some(
        match announced_session(
            flows,
            &identity["source_ipv4"],
            &identity["session_id"],
            &flow["interface_endpoints"],
        ) {
            Some((session, basis)) => {
                json!({"matched": true, "session_id": session, "basis": basis})
            }
            None => json!({"matched": false}),
        },
    )
}

pub fn annotate(record: &mut Arc<Value>, flows: &Value) {
    let Some(receiver_flows) = record["receiver_flows"].as_array() else {
        return;
    };
    let correlations: Vec<_> = receiver_flows
        .iter()
        .map(|flow| correlation(flow, flows))
        .collect();

    if receiver_flows
        .iter()
        .zip(&correlations)
        .all(|(flow, correlation)| flow.get("sdp_correlation") == correlation.as_ref())
    {
        return;
    }

    let Some(receiver_flows) = Arc::make_mut(record)["receiver_flows"].as_array_mut() else {
        return;
    };

    for (flow, correlation) in receiver_flows.iter_mut().zip(correlations) {
        let Some(fields) = flow.as_object_mut() else {
            continue;
        };

        match correlation {
            Some(correlation) => {
                fields.insert("sdp_correlation".to_owned(), correlation);
            }
            None => {
                fields.remove("sdp_correlation");
            }
        }
    }
}
