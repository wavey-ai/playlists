//! Strict RFC 8216bis / Apple HLS Authoring Specification / CoreMedia
//! compliance validator for LL-HLS Media Playlists, live reload transitions,
//! and Multivariant Playlists.

use crate::m3u8_manifest::parse_seconds_us;
use chrono::DateTime;
use std::collections::HashSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ComplianceSeverity {
    /// Hard RFC 8216bis / Apple CoreMedia rejection (causes `AVPlayer` error
    /// `-12642`, `-12646`, or `-12880`).
    Error,
    /// Apple HLS Authoring Specification / `mediastreamvalidator` warning.
    Warning,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ComplianceIssue {
    pub severity: ComplianceSeverity,
    pub rule: &'static str,
    pub message: String,
}

impl ComplianceIssue {
    fn error(rule: &'static str, message: impl Into<String>) -> Self {
        Self {
            severity: ComplianceSeverity::Error,
            rule,
            message: message.into(),
        }
    }

    fn warning(rule: &'static str, message: impl Into<String>) -> Self {
        Self {
            severity: ComplianceSeverity::Warning,
            rule,
            message: message.into(),
        }
    }
}

pub fn has_errors(issues: &[ComplianceIssue]) -> bool {
    issues
        .iter()
        .any(|issue| issue.severity == ComplianceSeverity::Error)
}

#[derive(Default)]
struct ParsedHeaders {
    version: Option<u32>,
    target_duration: Option<u64>,
    media_sequence: Option<u64>,
    part_target_us: Option<u64>,
    hold_back_us: Option<u64>,
    part_hold_back_us: Option<u64>,
    can_skip_until_us: Option<u64>,
    can_block_reload: bool,
    independent_segments: bool,
    has_skip: bool,
    has_part: bool,
    has_preload_hint: bool,
}

fn parse_attribute<'a>(attrs: &'a str, key: &str) -> Option<&'a str> {
    let mut rest = attrs;
    while !rest.is_empty() {
        let eq = rest.find('=')?;
        let name = rest[..eq].trim();
        let after_eq = &rest[eq + 1..];
        let (val, next) = if let Some(quoted) = after_eq.strip_prefix('"') {
            let end = quoted.find('"')?;
            let val = &quoted[..end];
            let rem = quoted[end + 1..].strip_prefix(',').unwrap_or("");
            (val, rem)
        } else if let Some(comma) = after_eq.find(',') {
            (&after_eq[..comma], &after_eq[comma + 1..])
        } else {
            (after_eq.trim(), "")
        };
        if name == key {
            return Some(val);
        }
        rest = next;
    }
    None
}

fn parse_media_headers(playlist: &str, issues: &mut Vec<ComplianceIssue>) -> ParsedHeaders {
    let mut h = ParsedHeaders::default();
    let mut lines = playlist.lines();
    if lines.next() != Some("#EXTM3U") {
        issues.push(ComplianceIssue::error(
            "RFC8216bis-4.4.1.1",
            "playlist must begin with #EXTM3U on line 1",
        ));
    }
    for line in playlist.lines() {
        if let Some(v) = line.strip_prefix("#EXT-X-VERSION:") {
            match v.trim().parse::<u32>() {
                Ok(n) => h.version = Some(n),
                Err(_) => issues.push(ComplianceIssue::error(
                    "RFC8216bis-4.4.1.2",
                    format!("invalid #EXT-X-VERSION: {v}"),
                )),
            }
        } else if let Some(v) = line.strip_prefix("#EXT-X-TARGETDURATION:") {
            match v.trim().parse::<u64>() {
                Ok(n) if n > 0 => h.target_duration = Some(n),
                _ => issues.push(ComplianceIssue::error(
                    "RFC8216bis-4.4.3.1",
                    format!("invalid #EXT-X-TARGETDURATION: {v}"),
                )),
            }
        } else if let Some(v) = line.strip_prefix("#EXT-X-MEDIA-SEQUENCE:") {
            match v.trim().parse::<u64>() {
                Ok(n) => h.media_sequence = Some(n),
                Err(_) => issues.push(ComplianceIssue::error(
                    "RFC8216bis-4.4.3.2",
                    format!("invalid #EXT-X-MEDIA-SEQUENCE: {v}"),
                )),
            }
        } else if line == "#EXT-X-INDEPENDENT-SEGMENTS" {
            h.independent_segments = true;
        } else if let Some(attrs) = line.strip_prefix("#EXT-X-PART-INF:") {
            h.part_target_us = parse_attribute(attrs, "PART-TARGET").and_then(parse_seconds_us);
            if h.part_target_us.unwrap_or(0) == 0 {
                issues.push(ComplianceIssue::error(
                    "RFC8216bis-4.4.3.7",
                    format!("missing or zero PART-TARGET in {line}"),
                ));
            }
        } else if let Some(attrs) = line.strip_prefix("#EXT-X-SERVER-CONTROL:") {
            h.can_block_reload = parse_attribute(attrs, "CAN-BLOCK-RELOAD") == Some("YES");
            if let Some(hb) = parse_attribute(attrs, "HOLD-BACK") {
                h.hold_back_us = parse_seconds_us(hb);
            }
            if let Some(phb) = parse_attribute(attrs, "PART-HOLD-BACK") {
                h.part_hold_back_us = parse_seconds_us(phb);
            }
            if let Some(csu) = parse_attribute(attrs, "CAN-SKIP-UNTIL") {
                h.can_skip_until_us = parse_seconds_us(csu);
            }
        } else if line.starts_with("#EXT-X-SKIP:") {
            h.has_skip = true;
        } else if line.starts_with("#EXT-X-PART:") {
            h.has_part = true;
        } else if line.starts_with("#EXT-X-PRELOAD-HINT:") {
            h.has_preload_hint = true;
        }
    }
    h
}

/// Validate an LL-HLS Media Playlist against RFC 8216bis and Apple CoreMedia
/// (`AVPlayer` / `mediastreamvalidator`) requirements.
pub fn validate_ll_hls_media_playlist(playlist: &str) -> Vec<ComplianceIssue> {
    let mut issues = Vec::new();
    let h = parse_media_headers(playlist, &mut issues);

    if h.target_duration.is_none() {
        issues.push(ComplianceIssue::error(
            "RFC8216bis-4.4.3.1",
            "missing #EXT-X-TARGETDURATION",
        ));
    }
    if h.has_skip && h.version.unwrap_or(0) < 9 {
        issues.push(ComplianceIssue::error(
            "RFC8216bis-4.4.5.2",
            "#EXT-X-SKIP requires #EXT-X-VERSION >= 9",
        ));
    }
    if !h.independent_segments {
        issues.push(ComplianceIssue::warning(
            "Apple-HLS-7.7",
            "missing #EXT-X-INDEPENDENT-SEGMENTS (recommended/required by Apple for LL-HLS ABR)",
        ));
    }

    if let Some(td) = h.target_duration {
        let td_us = td.saturating_mul(1_000_000);
        if let Some(hb) = h.hold_back_us {
            if hb < td_us.saturating_mul(3) {
                issues.push(ComplianceIssue::error(
                    "CoreMedia-12646",
                    format!("HOLD-BACK ({hb} us) is less than 3 * TARGETDURATION ({td} s)"),
                ));
            }
            if let Some(phb) = h.part_hold_back_us {
                if hb < phb {
                    issues.push(ComplianceIssue::error(
                        "CoreMedia-12646",
                        format!("HOLD-BACK ({hb} us) is less than PART-HOLD-BACK ({phb} us)"),
                    ));
                }
            }
        }
        if let Some(csu) = h.can_skip_until_us {
            if csu < td_us.saturating_mul(6) {
                issues.push(ComplianceIssue::error(
                    "RFC8216bis-4.4.3.8",
                    format!("CAN-SKIP-UNTIL ({csu} us) is less than 6 * TARGETDURATION ({td} s)"),
                ));
            }
        }
    }

    if let Some(pt) = h.part_target_us {
        if let Some(phb) = h.part_hold_back_us {
            if phb < pt.saturating_mul(2) {
                issues.push(ComplianceIssue::error(
                    "RFC8216bis-4.4.3.8",
                    format!("PART-HOLD-BACK ({phb} us) is less than 2 * PART-TARGET ({pt} us)"),
                ));
            } else if phb < pt.saturating_mul(3) {
                issues.push(ComplianceIssue::warning(
                    "Apple-LL-HLS-PartHoldBack",
                    format!(
                        "PART-HOLD-BACK ({phb} us) is less than Apple recommended 3 * PART-TARGET ({pt} us)"
                    ),
                ));
            }
        } else if h.has_part {
            issues.push(ComplianceIssue::error(
                "RFC8216bis-4.4.3.8",
                "playlist contains #EXT-X-PART without PART-HOLD-BACK in #EXT-X-SERVER-CONTROL",
            ));
        }
    } else if h.has_part {
        issues.push(ComplianceIssue::error(
            "RFC8216bis-4.4.3.7",
            "playlist contains #EXT-X-PART without #EXT-X-PART-INF",
        ));
    }

    let mut current_parts: Vec<(u64, String)> = Vec::new();
    let mut pending_extinf: Option<u64> = None;
    let mut last_pdt: Option<DateTime<chrono::FixedOffset>> = None;
    let mut seen_rendition_report = false;
    let mut seen_report_uris: HashSet<String> = HashSet::new();

    for line in playlist.lines() {
        if let Some(attrs) = line.strip_prefix("#EXT-X-RENDITION-REPORT:") {
            seen_rendition_report = true;
            match parse_attribute(attrs, "URI") {
                None | Some("") => issues.push(ComplianceIssue::error(
                    "RFC8216bis-4.4.5.4",
                    format!("missing or empty URI in {line}"),
                )),
                Some(uri) => {
                    if uri.contains("://") {
                        issues.push(ComplianceIssue::error(
                            "RFC8216bis-4.4.5.4",
                            format!("EXT-X-RENDITION-REPORT URI must be relative: {uri}"),
                        ));
                    }
                    if !seen_report_uris.insert(uri.to_owned()) {
                        issues.push(ComplianceIssue::error(
                            "RFC8216bis-4.4.5.4",
                            format!("duplicate EXT-X-RENDITION-REPORT URI: {uri}"),
                        ));
                    }
                }
            }
            if parse_attribute(attrs, "LAST-PART").is_some()
                && parse_attribute(attrs, "LAST-MSN").is_none()
            {
                issues.push(ComplianceIssue::error(
                    "RFC8216bis-4.4.5.4",
                    format!("LAST-PART present without LAST-MSN in {line}"),
                ));
            }
            continue;
        }

        if seen_rendition_report && !line.is_empty() {
            issues.push(ComplianceIssue::error(
                "RFC8216bis-4.4.5.4",
                format!("tag/URI appears after #EXT-X-RENDITION-REPORT: {line}"),
            ));
        }

        if let Some(pdt_str) = line.strip_prefix("#EXT-X-PROGRAM-DATE-TIME:") {
            let trimmed = pdt_str.trim();
            if trimmed.starts_with('+') || trimmed.starts_with('-') {
                issues.push(ComplianceIssue::error(
                    "RFC8216bis-4.4.4.1",
                    format!("non-4-digit extended year in EXT-X-PROGRAM-DATE-TIME: {trimmed}"),
                ));
            } else {
                match DateTime::parse_from_rfc3339(trimmed) {
                    Ok(dt) => {
                        let year = chrono::Datelike::year(&dt);
                        if !(1970..=2099).contains(&year) {
                            issues.push(ComplianceIssue::warning(
                                "Apple-PDT-Range",
                                format!(
                                    "suspicious EXT-X-PROGRAM-DATE-TIME year {year}: {trimmed}"
                                ),
                            ));
                        }
                        if let Some(prev) = last_pdt {
                            if dt < prev {
                                issues.push(ComplianceIssue::error(
                                    "RFC8216bis-4.4.4.1",
                                    format!(
                                        "EXT-X-PROGRAM-DATE-TIME went backwards ({trimmed} < {prev})"
                                    ),
                                ));
                            }
                        }
                        last_pdt = Some(dt);
                    }
                    Err(_) => issues.push(ComplianceIssue::error(
                        "RFC8216bis-4.4.4.1",
                        format!("invalid RFC 3339 EXT-X-PROGRAM-DATE-TIME: {trimmed}"),
                    )),
                }
            }
        } else if let Some(attrs) = line.strip_prefix("#EXT-X-PART:") {
            let Some(dur) = parse_attribute(attrs, "DURATION").and_then(parse_seconds_us) else {
                issues.push(ComplianceIssue::error(
                    "RFC8216bis-4.4.4.9",
                    format!("missing or invalid DURATION in {line}"),
                ));
                continue;
            };
            if dur == 0 {
                issues.push(ComplianceIssue::error(
                    "RFC8216bis-4.4.4.9",
                    format!("zero DURATION in {line}"),
                ));
            }
            if let Some(pt) = h.part_target_us {
                if dur > pt {
                    issues.push(ComplianceIssue::error(
                        "RFC8216bis-4.4.3.7",
                        format!("EXT-X-PART duration ({dur} us) exceeds PART-TARGET ({pt} us): {line}"),
                    ));
                }
            }
            if parse_attribute(attrs, "URI").unwrap_or("").is_empty() {
                issues.push(ComplianceIssue::error(
                    "RFC8216bis-4.4.4.9",
                    format!("missing URI in {line}"),
                ));
            }
            current_parts.push((dur, line.to_owned()));
        } else if let Some(v) = line.strip_prefix("#EXTINF:") {
            let raw = v.split(',').next().unwrap_or("");
            match parse_seconds_us(raw) {
                Some(dur) if dur > 0 => {
                    if let Some(td) = h.target_duration {
                        if (dur + 500_000) / 1_000_000 > td {
                            issues.push(ComplianceIssue::error(
                                "RFC8216bis-4.4.3.1",
                                format!(
                                    "EXTINF ({dur} us) rounds above EXT-X-TARGETDURATION ({td} s)"
                                ),
                            ));
                        }
                    }
                    pending_extinf = Some(dur);
                }
                _ => issues.push(ComplianceIssue::error(
                    "RFC8216bis-4.4.4.1",
                    format!("invalid #EXTINF duration: {line}"),
                )),
            }
        } else if let Some(attrs) = line.strip_prefix("#EXT-X-PRELOAD-HINT:") {
            if parse_attribute(attrs, "TYPE") != Some("PART")
                && parse_attribute(attrs, "TYPE") != Some("MAP")
            {
                issues.push(ComplianceIssue::error(
                    "RFC8216bis-4.4.5.3",
                    format!("invalid TYPE in {line}"),
                ));
            }
            if parse_attribute(attrs, "URI").unwrap_or("").is_empty() {
                issues.push(ComplianceIssue::error(
                    "RFC8216bis-4.4.5.3",
                    format!("missing URI in {line}"),
                ));
            }
        } else if !line.is_empty() && !line.starts_with('#') {
            if let Some(seg_dur) = pending_extinf.take() {
                if !current_parts.is_empty() {
                    let sum: u64 = current_parts.iter().map(|(d, _)| *d).sum();
                    if sum != seg_dur {
                        issues.push(ComplianceIssue::error(
                            "RFC8216bis-4.4.4.9",
                            format!(
                                "sum of EXT-X-PART durations ({sum} us) != EXTINF ({seg_dur} us) for {line}"
                            ),
                        ));
                    }
                    if let Some(pt) = h.part_target_us {
                        // Every part EXCEPT the last (terminal) part of the segment
                        // MUST be >= 85% of PART-TARGET (Apple CoreMedia -12642),
                        // including INDEPENDENT=YES parts.
                        for (dur, part_line) in &current_parts[..current_parts.len() - 1] {
                            if u128::from(*dur) * 100 < u128::from(pt) * 85 {
                                issues.push(ComplianceIssue::error(
                                    "CoreMedia-12642",
                                    format!(
                                        "non-terminal EXT-X-PART duration ({dur} us) < 85% of PART-TARGET ({pt} us): {part_line}"
                                    ),
                                ));
                            }
                        }
                    }
                    current_parts.clear();
                }
            }
        }
    }

    // Check open (trailing) segment's non-terminal parts too: every part before
    // the newest part in the open segment is already guaranteed non-terminal.
    if let Some(pt) = h.part_target_us {
        if current_parts.len() > 1 {
            for (dur, part_line) in &current_parts[..current_parts.len() - 1] {
                if u128::from(*dur) * 100 < u128::from(pt) * 85 {
                    issues.push(ComplianceIssue::error(
                        "CoreMedia-12642",
                        format!(
                            "non-terminal open-segment EXT-X-PART duration ({dur} us) < 85% of PART-TARGET ({pt} us): {part_line}"
                        ),
                    ));
                }
            }
        }
    }

    issues
}

/// Validate that a live LL-HLS playlist reload transition obeys Apple CoreMedia
/// immutability rules (`-12642` / `-12646` / RFC 8216bis §6.2.1):
/// `EXT-X-TARGETDURATION`, `PART-TARGET`, `PART-HOLD-BACK`, and `HOLD-BACK`
/// MUST NOT change between reloads, and `EXT-X-MEDIA-SEQUENCE` MUST NOT
/// decrease.
pub fn validate_ll_hls_reload_transition(previous: &str, current: &str) -> Vec<ComplianceIssue> {
    let mut issues = Vec::new();
    let prev = parse_media_headers(previous, &mut Vec::new());
    let curr = parse_media_headers(current, &mut Vec::new());

    if prev.target_duration != curr.target_duration {
        issues.push(ComplianceIssue::error(
            "CoreMedia-12642",
            format!(
                "EXT-X-TARGETDURATION changed across reload ({:?} -> {:?})",
                prev.target_duration, curr.target_duration
            ),
        ));
    }
    if prev.part_target_us != curr.part_target_us {
        issues.push(ComplianceIssue::error(
            "CoreMedia-12642",
            format!(
                "PART-TARGET changed across reload ({:?} -> {:?})",
                prev.part_target_us, curr.part_target_us
            ),
        ));
    }
    if prev.part_hold_back_us != curr.part_hold_back_us {
        issues.push(ComplianceIssue::error(
            "CoreMedia-12642",
            format!(
                "illegal PART-HOLD-BACK change across reload ({:?} -> {:?})",
                prev.part_hold_back_us, curr.part_hold_back_us
            ),
        ));
    }
    if prev.hold_back_us != curr.hold_back_us {
        issues.push(ComplianceIssue::error(
            "CoreMedia-12646",
            format!(
                "HOLD-BACK changed across reload ({:?} -> {:?})",
                prev.hold_back_us, curr.hold_back_us
            ),
        ));
    }
    if let (Some(p), Some(c)) = (prev.media_sequence, curr.media_sequence) {
        if c < p {
            issues.push(ComplianceIssue::error(
                "RFC8216bis-6.2.1",
                format!("EXT-X-MEDIA-SEQUENCE regressed ({p} -> {c})"),
            ));
        }
    }

    issues
}

/// Validate a Multivariant Playlist against RFC 8216bis and Apple's HLS
/// Authoring Specification.
pub fn validate_multivariant_playlist(playlist: &str) -> Vec<ComplianceIssue> {
    let mut issues = Vec::new();
    let lines: Vec<&str> = playlist.lines().collect();
    if lines.first().copied() != Some("#EXTM3U") {
        issues.push(ComplianceIssue::error(
            "RFC8216bis-4.4.1.1",
            "multivariant playlist must begin with #EXTM3U",
        ));
    }

    let mut version: Option<u32> = None;
    let mut has_independent = false;
    let mut has_steering = false;
    let mut steering_pathway: Option<String> = None;
    let mut variant_count = 0usize;
    let mut variant_pathways: HashSet<String> = HashSet::new();
    let mut missing_pathway_variant = false;

    let mut idx = 0;
    while idx < lines.len() {
        let line = lines[idx];
        if let Some(v) = line.strip_prefix("#EXT-X-VERSION:") {
            version = v.trim().parse().ok();
        } else if line == "#EXT-X-INDEPENDENT-SEGMENTS" {
            has_independent = true;
        } else if let Some(attrs) = line.strip_prefix("#EXT-X-CONTENT-STEERING:") {
            has_steering = true;
            if parse_attribute(attrs, "SERVER-URI").unwrap_or("").is_empty() {
                issues.push(ComplianceIssue::error(
                    "RFC8216bis-4.4.6.6",
                    "EXT-X-CONTENT-STEERING missing SERVER-URI",
                ));
            }
            steering_pathway = parse_attribute(attrs, "PATHWAY-ID").map(str::to_owned);
        } else if let Some(attrs) = line.strip_prefix("#EXT-X-STREAM-INF:") {
            variant_count += 1;
            let bw = parse_attribute(attrs, "BANDWIDTH").and_then(|v| v.parse::<u64>().ok());
            if bw.unwrap_or(0) == 0 {
                issues.push(ComplianceIssue::error(
                    "RFC8216bis-4.4.6.2",
                    format!("missing or zero BANDWIDTH in {line}"),
                ));
            }
            if let Some(avg_raw) = parse_attribute(attrs, "AVERAGE-BANDWIDTH") {
                match avg_raw.parse::<u64>() {
                    Ok(avg) if avg > 0 && bw.is_none_or(|peak| avg <= peak) => {}
                    _ => issues.push(ComplianceIssue::error(
                        "RFC8216bis-4.4.6.2",
                        format!("invalid AVERAGE-BANDWIDTH in {line}"),
                    )),
                }
            }
            if parse_attribute(attrs, "CODECS").is_none() {
                issues.push(ComplianceIssue::warning(
                    "Apple-HLS-9.2",
                    format!("EXT-X-STREAM-INF missing CODECS attribute: {line}"),
                ));
            }
            if let Some(pid) = parse_attribute(attrs, "PATHWAY-ID") {
                variant_pathways.insert(pid.to_owned());
            } else {
                missing_pathway_variant = true;
            }
            match lines.get(idx + 1).copied() {
                Some(uri) if !uri.is_empty() && !uri.starts_with('#') => {
                    idx += 1;
                }
                _ => issues.push(ComplianceIssue::error(
                    "RFC8216bis-4.4.6.2",
                    format!("EXT-X-STREAM-INF not followed by variant URI: {line}"),
                )),
            }
        }
        idx += 1;
    }

    if variant_count == 0 {
        issues.push(ComplianceIssue::error(
            "RFC8216bis-4.4.6.2",
            "multivariant playlist has no EXT-X-STREAM-INF variants",
        ));
    }
    if !has_independent {
        issues.push(ComplianceIssue::warning(
            "Apple-HLS-7.7",
            "multivariant playlist missing #EXT-X-INDEPENDENT-SEGMENTS",
        ));
    }
    if has_steering {
        if version.unwrap_or(0) < 10 {
            issues.push(ComplianceIssue::error(
                "RFC8216bis-4.4.6.6",
                "EXT-X-CONTENT-STEERING requires #EXT-X-VERSION >= 10",
            ));
        }
        if missing_pathway_variant {
            issues.push(ComplianceIssue::error(
                "RFC8216bis-4.4.6.6",
                "every variant must specify PATHWAY-ID when EXT-X-CONTENT-STEERING is present",
            ));
        }
        if let Some(initial) = steering_pathway {
            if !variant_pathways.contains(&initial) {
                issues.push(ComplianceIssue::error(
                    "RFC8216bis-4.4.6.6",
                    format!(
                        "EXT-X-CONTENT-STEERING PATHWAY-ID \"{initial}\" does not match any variant"
                    ),
                ));
            }
        }
    }

    issues
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::m3u8_manifest::{M3u8Manifest, RenditionReport};
    use crate::multivariant::{ContentSteering, HdcpLevel, MultivariantPlaylist, VariantStream, VideoRange};
    use crate::{is_within_apple_part_band, part_target_with_apple_headroom_us, Options};

    #[test]
    fn apple_ll_hls_video_options_satisfy_all_coremedia_rules_across_reloads() {
        // 30 fps 2-frame parts: nominal 66,667 us, occasional 72,011 us keyframe/loop part.
        let options = Options::apple_ll_hls_video(66_667, 2_000);
        assert_eq!(options.part_target_us, 74_001);
        assert!(is_within_apple_part_band(66_667, u64::from(options.part_target_us)));
        assert!(is_within_apple_part_band(72_011, u64::from(options.part_target_us)));

        let mut manifest = M3u8Manifest::with_initial_media_sequence(options, 1_796_384_700);
        manifest.set_rendition_reports(vec![
            RenditionReport::new("../102/stream.m3u8")
                .with_last_msn(1_796_384_700)
                .with_last_part(5),
        ]);

        let mut prev_playlist: Option<String> = None;
        for step in 0..180_u64 {
            let is_key = step % 30 == 0;
            // Every 5th keyframe has +5.344 ms loop jitter (72,011 us), matching real 4K Quadra run.
            let dur = if is_key && step % 150 == 0 {
                72_011
            } else {
                66_667
            };
            manifest.push_part_with_byte_len_us(dur, is_key, 12_000);
            let current = String::from_utf8(manifest.m3u8().to_vec()).unwrap();
            let issues = validate_ll_hls_media_playlist(&current);
            assert!(
                issues.is_empty(),
                "step {step} had Apple compliance issues: {issues:?}\n{current}"
            );
            if let Some(prev) = &prev_playlist {
                let transition = validate_ll_hls_reload_transition(prev, &current);
                assert!(
                    transition.is_empty(),
                    "step {step} reload transition violated CoreMedia rules: {transition:?}"
                );
            }
            prev_playlist = Some(current);
        }
    }

    #[test]
    fn validator_catches_every_coremedia_failure_observed_in_safari() {
        // 1. HOLD-BACK < 3 * TARGETDURATION (CoreMedia -12646)
        let bad_holdback = "\
#EXTM3U
#EXT-X-VERSION:9
#EXT-X-INDEPENDENT-SEGMENTS
#EXT-X-TARGETDURATION:3
#EXT-X-SERVER-CONTROL:CAN-BLOCK-RELOAD=YES,HOLD-BACK=6.000,PART-HOLD-BACK=0.222
#EXT-X-PART-INF:PART-TARGET=0.074
#EXT-X-MEDIA-SEQUENCE:1
#EXT-X-PART:DURATION=0.066667,URI=\"p1.mp4\",INDEPENDENT=YES
";
        let issues = validate_ll_hls_media_playlist(bad_holdback);
        assert!(issues.iter().any(|i| i.rule == "CoreMedia-12646"));

        // 2. Non-terminal part < 85% of PART-TARGET even when INDEPENDENT=YES (CoreMedia -12642)
        let bad_short_part = "\
#EXTM3U
#EXT-X-VERSION:9
#EXT-X-INDEPENDENT-SEGMENTS
#EXT-X-TARGETDURATION:3
#EXT-X-SERVER-CONTROL:CAN-BLOCK-RELOAD=YES,HOLD-BACK=9.000,PART-HOLD-BACK=0.300
#EXT-X-PART-INF:PART-TARGET=0.100
#EXT-X-MEDIA-SEQUENCE:1
#EXT-X-PART:DURATION=0.066667,URI=\"p1.mp4\",INDEPENDENT=YES
#EXT-X-PART:DURATION=0.066667,URI=\"p2.mp4\"
#EXTINF:0.133334,
s1.mp4
";
        let issues = validate_ll_hls_media_playlist(bad_short_part);
        assert!(issues.iter().any(|i| i.rule == "CoreMedia-12642"));

        // 3. Part duration exceeding PART-TARGET (RFC 8216bis §4.4.3.7)
        let bad_over_part = "\
#EXTM3U
#EXT-X-VERSION:9
#EXT-X-INDEPENDENT-SEGMENTS
#EXT-X-TARGETDURATION:2
#EXT-X-SERVER-CONTROL:CAN-BLOCK-RELOAD=YES,HOLD-BACK=6.000,PART-HOLD-BACK=0.200001
#EXT-X-PART-INF:PART-TARGET=0.066667
#EXT-X-MEDIA-SEQUENCE:1
#EXT-X-PART:DURATION=0.072011,URI=\"p1.mp4\",INDEPENDENT=YES
";
        let issues = validate_ll_hls_media_playlist(bad_over_part);
        assert!(issues.iter().any(|i| i.rule == "RFC8216bis-4.4.3.7"));

        // 4. Reload transition changing PART-HOLD-BACK / TARGETDURATION (CoreMedia -12642)
        let reload_a = "\
#EXTM3U
#EXT-X-VERSION:9
#EXT-X-INDEPENDENT-SEGMENTS
#EXT-X-TARGETDURATION:2
#EXT-X-SERVER-CONTROL:CAN-BLOCK-RELOAD=YES,HOLD-BACK=6.000,PART-HOLD-BACK=0.200001
#EXT-X-PART-INF:PART-TARGET=0.066667
#EXT-X-MEDIA-SEQUENCE:10
";
        let reload_b = "\
#EXTM3U
#EXT-X-VERSION:9
#EXT-X-INDEPENDENT-SEGMENTS
#EXT-X-TARGETDURATION:3
#EXT-X-SERVER-CONTROL:CAN-BLOCK-RELOAD=YES,HOLD-BACK=9.000,PART-HOLD-BACK=0.216033
#EXT-X-PART-INF:PART-TARGET=0.072011
#EXT-X-MEDIA-SEQUENCE:9
";
        let transition = validate_ll_hls_reload_transition(reload_a, reload_b);
        assert!(transition.iter().any(|i| i.message.contains("EXT-X-TARGETDURATION")));
        assert!(transition.iter().any(|i| i.message.contains("PART-HOLD-BACK")));
        assert!(transition.iter().any(|i| i.message.contains("PART-TARGET")));
        assert!(transition.iter().any(|i| i.message.contains("HOLD-BACK")));
        assert!(transition.iter().any(|i| i.rule == "RFC8216bis-6.2.1"));

        // 5. Bogus future year PDT (2083 / 2539)
        let bad_pdt = "\
#EXTM3U
#EXT-X-VERSION:9
#EXT-X-INDEPENDENT-SEGMENTS
#EXT-X-TARGETDURATION:2
#EXT-X-SERVER-CONTROL:CAN-BLOCK-RELOAD=YES,HOLD-BACK=6.000,PART-HOLD-BACK=0.222
#EXT-X-PART-INF:PART-TARGET=0.074
#EXT-X-MEDIA-SEQUENCE:1
#EXT-X-PROGRAM-DATE-TIME:2539-07-15T14:28:22.695Z
";
        let issues = validate_ll_hls_media_playlist(bad_pdt);
        assert!(issues.iter().any(|i| i.rule == "Apple-PDT-Range"));
    }

    #[test]
    fn apple_multivariant_playlist_passes_zero_issues() {
        let playlist = MultivariantPlaylist::new(vec![
            VariantStream::new("101/stream.m3u8", 14_000_000)
                .unwrap()
                .with_average_bandwidth(12_000_000)
                .unwrap()
                .with_codecs("avc1.640033,mp4a.40.2")
                .unwrap()
                .with_resolution(3840, 2160)
                .unwrap()
                .with_frame_rate_millihertz(30_000)
                .unwrap()
                .with_video_range(VideoRange::Sdr)
                .with_hdcp_level(HdcpLevel::None)
                .with_closed_captions_none()
                .with_stable_variant_id("quadra-2160p")
                .unwrap()
                .with_pathway_id("lon-edge-1")
                .unwrap(),
        ])
        .unwrap()
        .with_independent_segments(true)
        .with_content_steering(
            ContentSteering::new("/live/1/steering")
                .unwrap()
                .with_initial_pathway("lon-edge-1")
                .unwrap(),
        )
        .unwrap();

        let rendered = String::from_utf8(playlist.render().to_vec()).unwrap();
        let issues = validate_multivariant_playlist(&rendered);
        assert!(issues.is_empty(), "unexpected issues: {issues:?}\n{rendered}");
        assert!(rendered.contains("#EXT-X-INDEPENDENT-SEGMENTS\n"));
        assert!(rendered.contains("VIDEO-RANGE=SDR"));
        assert!(rendered.contains("HDCP-LEVEL=NONE"));
        assert!(rendered.contains("CLOSED-CAPTIONS=NONE"));
        assert!(rendered.contains("STABLE-VARIANT-ID=\"quadra-2160p\""));
    }

    #[test]
    fn short_part_forces_segment_close_before_next_keyframe() {
        let mut manifest = M3u8Manifest::new(Options {
            segment_min_ms: 2_000,
            target_duration_ms: 3_000,
            part_target_us: part_target_with_apple_headroom_us(66_667),
            independent_segments: true,
            ..Options::default()
        });
        // Segment 1 starts with a normal 66.7ms keyframe, then a short 33.3ms
        // terminal part (< 85% of 74ms) right before an early keyframe.
        manifest.push_part_us(66_667, true, None, None);
        manifest.push_part_us(33_333, false, None, None);
        let pos = manifest.push_part_us(66_667, true, None, None);
        assert!(pos.new_segment, "short part must become terminal before next keyframe");
        let rendered = String::from_utf8(manifest.m3u8().to_vec()).unwrap();
        let issues = validate_ll_hls_media_playlist(&rendered);
        assert!(issues.is_empty(), "unexpected issues: {issues:?}\n{rendered}");
    }

    #[test]
    fn hold_back_never_falls_below_part_hold_back() {
        let options = Options {
            target_duration_ms: 1_000,
            part_target_us: 100_000,
            part_hold_back_ms: 4_500,
            independent_segments: true,
            ..Options::default()
        };
        let mut manifest = M3u8Manifest::new(options);
        manifest.push_part_us(100_000, true, None, None);
        let rendered = String::from_utf8(manifest.m3u8().to_vec()).unwrap();
        assert!(rendered.contains("HOLD-BACK=4.500,PART-HOLD-BACK=4.500"));
        let issues = validate_ll_hls_media_playlist(&rendered);
        assert!(issues.is_empty(), "unexpected issues: {issues:?}\n{rendered}");
    }

    #[test]
    fn rendition_reports_reject_absolute_empty_duplicate_and_orphan_last_part() {
        let mut manifest = M3u8Manifest::new(Options {
            independent_segments: true,
            ..Options::default()
        });
        manifest.set_rendition_reports(vec![
            RenditionReport::new(""),
            RenditionReport::new("https://example.com/abs.m3u8").with_last_msn(5),
            RenditionReport::new("../720p/stream.m3u8").with_last_part(3), // orphan LAST-PART dropped
            RenditionReport::new("../720p/stream.m3u8").with_last_msn(9),  // duplicate URI dropped
            RenditionReport::new("../480p/stream.m3u8")
                .with_last_msn(1_796_384_700)
                .with_last_part(4),
        ]);
        manifest.push_part_us(2_500, true, None, None);
        let rendered = String::from_utf8(manifest.m3u8().to_vec()).unwrap();
        assert!(!rendered.contains("https://"));
        assert!(!rendered.contains("LAST-PART=3"));
        assert_eq!(rendered.matches("../720p/stream.m3u8").count(), 1);
        assert!(rendered.contains("LAST-MSN=1796384700,LAST-PART=4"));
        let issues = validate_ll_hls_media_playlist(&rendered);
        assert!(issues.is_empty(), "unexpected issues: {issues:?}\n{rendered}");
    }
}
