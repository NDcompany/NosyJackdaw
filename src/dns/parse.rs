//! Pure parsers for SPF and DMARC TXT records.

/// Parsed summary of an SPF record.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SpfInfo {
    /// Qualifier of the `all` mechanism (`-`, `~`, `?`, or `+`), if present.
    pub all: Option<char>,
    /// Number of `include:` mechanisms.
    pub includes: usize,
    /// Whether a `redirect=` modifier is present.
    pub has_redirect: bool,
    /// Total number of SPF mechanisms.
    pub mechanisms: usize,
}

/// Parsed summary of a DMARC record.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DmarcInfo {
    /// Primary policy (`p=`), lower-cased.
    pub policy: Option<String>,
    /// Subdomain policy (`sp=`), lower-cased.
    pub subdomain_policy: Option<String>,
    /// Percentage (`pct=`), if valid `u8`.
    pub pct: Option<u8>,
    /// Whether an aggregate reporting URI (`rua=`) is present.
    pub has_rua: bool,
    /// Whether a forensic reporting URI (`ruf=`) is present.
    pub has_ruf: bool,
}

/// Find the first SPF TXT record and count how many SPF records are present.
pub fn pick_spf(txts: &[String]) -> (Option<String>, usize) {
    let mut first = None;
    let mut count = 0;

    for txt in txts {
        if is_spf_record(txt) {
            if first.is_none() {
                first = Some(txt.clone());
            }
            count += 1;
        }
    }

    (first, count)
}

/// Parse an SPF record into [`SpfInfo`].
pub fn parse_spf(record: &str) -> SpfInfo {
    let mut info = SpfInfo::default();
    let mut tokens = record.split_ascii_whitespace();

    if let Some(first) = tokens.next() {
        if !first.eq_ignore_ascii_case("v=spf1") {
            return info;
        }
    } else {
        return info;
    }

    for tok in tokens {
        if is_modifier(tok) {
            if tok.len() >= 9 && tok[..9].eq_ignore_ascii_case("redirect=") {
                info.has_redirect = true;
            }
            continue;
        }

        info.mechanisms += 1;
        let (qualifier, bare) = split_qualifier(tok);
        if bare.eq_ignore_ascii_case("all") {
            info.all = Some(qualifier.unwrap_or('+'));
        } else if bare.len() >= 8 && bare[..8].eq_ignore_ascii_case("include:") {
            info.includes += 1;
        }
    }

    info
}

/// Find the first DMARC TXT record and count how many DMARC records are present.
pub fn pick_dmarc(txts: &[String]) -> (Option<String>, usize) {
    let mut first = None;
    let mut count = 0;

    for txt in txts {
        if is_dmarc_record(txt) {
            if first.is_none() {
                first = Some(txt.clone());
            }
            count += 1;
        }
    }

    (first, count)
}

/// Parse a DMARC record into [`DmarcInfo`].
pub fn parse_dmarc(record: &str) -> DmarcInfo {
    let mut info = DmarcInfo::default();

    for part in record.split(';') {
        let trimmed = part.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Some((raw_key, raw_val)) = trimmed.split_once('=') else {
            continue;
        };
        let key = raw_key.trim().to_ascii_lowercase();
        let val = raw_val.trim();
        match key.as_str() {
            "p" if !val.is_empty() => info.policy = Some(val.to_ascii_lowercase()),
            "sp" if !val.is_empty() => info.subdomain_policy = Some(val.to_ascii_lowercase()),
            "pct" => info.pct = val.parse::<u8>().ok(),
            "rua" if !val.is_empty() => info.has_rua = true,
            "ruf" if !val.is_empty() => info.has_ruf = true,
            _ => {}
        }
    }

    info
}

fn is_spf_record(txt: &str) -> bool {
    let bytes = txt.as_bytes();
    if bytes.len() < 6 {
        return false;
    }
    txt[..6].eq_ignore_ascii_case("v=spf1") && (bytes.len() == 6 || bytes[6] == b' ')
}

fn is_dmarc_record(txt: &str) -> bool {
    let Some(first_tag) = txt.split(';').map(str::trim).find(|s| !s.is_empty()) else {
        return false;
    };
    let Some((key, val)) = first_tag.split_once('=') else {
        return false;
    };
    key.trim().eq_ignore_ascii_case("v") && val.trim().eq_ignore_ascii_case("DMARC1")
}

fn split_qualifier(tok: &str) -> (Option<char>, &str) {
    match tok.as_bytes().first() {
        Some(b'+') => (Some('+'), &tok[1..]),
        Some(b'-') => (Some('-'), &tok[1..]),
        Some(b'~') => (Some('~'), &tok[1..]),
        Some(b'?') => (Some('?'), &tok[1..]),
        _ => (None, tok),
    }
}

fn is_modifier(tok: &str) -> bool {
    let Some((name, _)) = tok.split_once('=') else {
        return false;
    };
    !name.is_empty()
        && !name.contains(':')
        && !matches!(name.as_bytes().first(), Some(b'+' | b'-' | b'~' | b'?'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spf_picking_and_parsing() {
        let txts = vec![
            "v=spf10 foo".to_string(),
            "V=SPF1 include:_spf.google.com ~all".to_string(),
            "v=spf1 -all".to_string(),
        ];
        let (picked, count) = pick_spf(&txts);
        assert_eq!(count, 2);
        assert_eq!(
            picked.as_deref(),
            Some("V=SPF1 include:_spf.google.com ~all")
        );

        let info = parse_spf("v=spf1 include:_spf.google.com ~all");
        assert_eq!(
            info,
            SpfInfo {
                all: Some('~'),
                includes: 1,
                has_redirect: false,
                mechanisms: 2,
            }
        );

        let dash = parse_spf("v=spf1 -all");
        assert_eq!(dash.all, Some('-'));
        assert_eq!(dash.mechanisms, 1);

        let plus = parse_spf("v=spf1 +all");
        assert_eq!(plus.all, Some('+'));

        let bare = parse_spf("v=spf1 all");
        assert_eq!(bare.all, Some('+'));

        let redirect = parse_spf("v=spf1 redirect=_spf.example.com");
        assert!(redirect.has_redirect);
        assert_eq!(redirect.mechanisms, 0);
        assert_eq!(redirect.all, None);
    }

    #[test]
    fn dmarc_picking_and_parsing() {
        let txts = vec![
            "google-site-verification=abc".to_string(),
            "v=DMARC1; p=reject; rua=mailto:a@b.c; pct=50".to_string(),
        ];
        let (picked, count) = pick_dmarc(&txts);
        assert_eq!(count, 1);
        assert_eq!(
            picked.as_deref(),
            Some("v=DMARC1; p=reject; rua=mailto:a@b.c; pct=50")
        );

        let info = parse_dmarc("v=DMARC1; p=reject; rua=mailto:a@b.c; pct=50");
        assert_eq!(
            info,
            DmarcInfo {
                policy: Some("reject".to_string()),
                subdomain_policy: None,
                pct: Some(50),
                has_rua: true,
                has_ruf: false,
            }
        );

        let odd = vec!["  v = dmarc1 ; SP = Quarantine ; ruf = mailto:x@y.z ".to_string()];
        let (picked_odd, count_odd) = pick_dmarc(&odd);
        assert_eq!(count_odd, 1);
        let parsed_odd = parse_dmarc(picked_odd.as_deref().unwrap());
        assert_eq!(parsed_odd.policy, None);
        assert_eq!(parsed_odd.subdomain_policy.as_deref(), Some("quarantine"));
        assert!(parsed_odd.has_ruf);
        assert!(!parsed_odd.has_rua);
    }
}
