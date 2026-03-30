pub mod visualize;

use q_common::{core::rule::AlertRules, ApiEndpoint};
use reqwest::blocking::Client;
use rerun::RecordingStream;

pub fn refresh_if_changed(
    client: &Client,
    endpoint: &ApiEndpoint,
    rec: &RecordingStream,
    wh: (u32, u32),
    last_rules: &mut Option<AlertRules>,
) {
    let url = endpoint.http_url();

    match client.get(&url).send() {
        Ok(resp) if resp.status().is_success() => {
            if let Ok(rules) = resp.json::<AlertRules>() {
                // redraw only if JSON changed
                if last_rules.as_ref() != Some(&rules) {
                    visualize::emit_rule_overlay(rec, &rules, wh.0 as f32, wh.1 as f32);
                    *last_rules = Some(rules);
                    spdlog::info!("Overlay updated from {}", url);
                }
            }
        }
        Err(e) => spdlog::warn!("Failed to fetch rules: {e:?}"),
        _ => (),
    }
}
