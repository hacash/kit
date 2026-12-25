//! Read-only node console. The host can supply additional panels as trusted static JS.
use node::network::PeerInfo;
use serde_json::json;
use server::http::{Output, Routes};

pub fn register(
    routes: &mut Routes,
    peers: impl Fn() -> Vec<PeerInfo> + Send + Sync + 'static,
    chain: &'static str,
    panels: &'static str,
) {
    let title = chain
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;");
    let page = include_str!("console.html")
        .replace("/* host panels */", panels)
        .replace("{{chain}}", &title);
    routes.register("/", false, move |_, _| Ok(Output::Html(page.clone())));
    routes.register("/peers", false, move |_, _| {
        let mut snapshot = peers();
        snapshot.sort_unstable_by_key(|p| p.source);
        let list: Vec<_> = snapshot
            .into_iter()
            .map(|p| {
                json!({
                    "id": p.source.0.to_string(),
                    "name": p.name,
                    "address": p.address,
                    "public": p.address.is_some(),
                    "direction": if p.outbound { "outbound" } else { "inbound" },
                    "group": if p.backbone { "backbone" } else { "offshoot" },
                    "connected_seconds": p.connected.as_secs(),
                    "idle_seconds": p.idle.as_secs()
                })
            })
            .collect();
        Ok(Output::Json(json!({"count":list.len(),"list":list})))
    });
}
