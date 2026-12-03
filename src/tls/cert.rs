//! Pure X.509 certificate parsing and name/validity checks.

use x509_parser::extensions::GeneralName;
use x509_parser::prelude::{FromDer, X509Certificate, X509Name};
use x509_parser::public_key::PublicKey;

use super::TlsError;

const SECONDS_PER_DAY: i64 = 86_400;

/// Parsed fields from an X.509 leaf certificate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CertInfo {
    /// Subject common name, if present.
    pub subject_cn: Option<String>,
    /// Issuer common name, if present.
    pub issuer_cn: Option<String>,
    /// Issuer organization name, if present.
    pub issuer_org: Option<String>,
    /// DNS subject alternative names, lower-cased.
    pub sans: Vec<String>,
    /// Certificate validity start in unix seconds.
    pub not_before: i64,
    /// Certificate validity end in unix seconds.
    pub not_after: i64,
    /// Whether the certificate issuer equals its subject.
    pub self_signed: bool,
    /// Public key algorithm and size label (for example `RSA-2048` or `EC-P256`).
    pub key_algorithm: String,
}

/// Parse a DER-encoded X.509 certificate into [`CertInfo`].
pub fn parse_cert(der: &[u8]) -> Result<CertInfo, TlsError> {
    let (_, cert) = X509Certificate::from_der(der)
        .map_err(|err| TlsError::Parse(format!("invalid DER certificate: {err}")))?;

    let subject_cn = first_cn(cert.subject());
    let issuer_cn = first_cn(cert.issuer());
    let issuer_org = cert
        .issuer()
        .iter_organization()
        .next()
        .and_then(|attr| attr.as_str().ok())
        .map(ToString::to_string);

    let sans = match cert.subject_alternative_name() {
        Ok(Some(ext)) => ext
            .value
            .general_names
            .iter()
            .filter_map(|gn| match gn {
                GeneralName::DNSName(name) => Some(name.to_ascii_lowercase()),
                _ => None,
            })
            .collect(),
        Ok(None) => Vec::new(),
        Err(err) => {
            return Err(TlsError::Parse(format!("invalid SAN extension: {err}")));
        }
    };

    let validity = cert.validity();
    let not_before = validity.not_before.timestamp();
    let not_after = validity.not_after.timestamp();
    let self_signed = cert.issuer() == cert.subject();
    let key_algorithm = classify_key(&cert);

    Ok(CertInfo {
        subject_cn,
        issuer_cn,
        issuer_org,
        sans,
        not_before,
        not_after,
        self_signed,
        key_algorithm,
    })
}

/// Return whole days remaining until `not_after` at `now` (negative when expired).
pub fn days_left(not_after: i64, now: i64) -> i64 {
    let diff = i128::from(not_after) - i128::from(now);
    diff.div_euclid(i128::from(SECONDS_PER_DAY)) as i64
}

/// Return whether `host` matches any DNS SAN using exact or single-label wildcard matching.
pub fn name_matches(host: &str, sans: &[String]) -> bool {
    let host = host.trim_end_matches('.').to_ascii_lowercase();
    if host.is_empty() {
        return false;
    }

    for san in sans {
        let pattern = san.trim_end_matches('.').to_ascii_lowercase();
        if pattern == host {
            return true;
        }
        if let Some(rest) = pattern.strip_prefix("*.") {
            if !rest.is_empty() && host.len() > rest.len() + 1 {
                let split_at = host.len() - rest.len() - 1;
                let (label, tail) = host.split_at(split_at);
                if tail.starts_with('.')
                    && &tail[1..] == rest
                    && !label.is_empty()
                    && !label.contains('.')
                {
                    return true;
                }
            }
        }
    }
    false
}

fn first_cn(name: &X509Name<'_>) -> Option<String> {
    name.iter_common_name()
        .next()
        .and_then(|attr| attr.as_str().ok())
        .map(ToString::to_string)
}

fn classify_key(cert: &X509Certificate<'_>) -> String {
    match cert.public_key().parsed() {
        Ok(PublicKey::RSA(rsa)) => format!("RSA-{}", rsa.key_size()),
        Ok(PublicKey::EC(ec)) => match ec.key_size() {
            256 => "EC-P256".to_string(),
            384 => "EC-P384".to_string(),
            521 => "EC-P521".to_string(),
            bits => format!("EC-{bits}"),
        },
        _ => "other".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use rcgen::{CertificateParams, DistinguishedName, DnType, Issuer, KeyPair, PKCS_RSA_SHA256};

    use super::{days_left, name_matches, parse_cert};

    fn ts(secs: i64) -> SystemTime {
        if secs >= 0 {
            UNIX_EPOCH + Duration::from_secs(secs as u64)
        } else {
            UNIX_EPOCH - Duration::from_secs((-secs) as u64)
        }
    }

    fn make_cert(
        cn: &str,
        org: Option<&str>,
        sans: Vec<String>,
        not_before: SystemTime,
        not_after: SystemTime,
        use_rsa: bool,
    ) -> Vec<u8> {
        let mut params = CertificateParams::new(sans).unwrap();
        let mut dn = DistinguishedName::new();
        dn.push(DnType::CommonName, cn);
        if let Some(org_name) = org {
            dn.push(DnType::OrganizationName, org_name);
        }
        params.distinguished_name = dn;
        params.not_before = not_before.into();
        params.not_after = not_after.into();

        let key = if use_rsa {
            KeyPair::generate_for(&PKCS_RSA_SHA256).unwrap()
        } else {
            KeyPair::generate().unwrap()
        };
        let cert = params.self_signed(&key).unwrap();
        cert.der().to_vec()
    }

    #[test]
    fn parse_normal_and_wildcard_ec_certs() {
        let now_secs = 1_700_000_000_i64;
        let later_secs = now_secs + 90 * 86_400;

        let der = make_cert(
            "Example Leaf",
            Some("Example Org"),
            vec!["Example.COM".to_string(), "*.Example.COM".to_string()],
            ts(now_secs),
            ts(later_secs),
            false,
        );
        let info = parse_cert(&der).unwrap();
        assert_eq!(info.subject_cn.as_deref(), Some("Example Leaf"));
        assert_eq!(info.issuer_cn.as_deref(), Some("Example Leaf"));
        assert_eq!(info.issuer_org.as_deref(), Some("Example Org"));
        assert_eq!(
            info.sans,
            vec!["example.com".to_string(), "*.example.com".to_string()]
        );
        assert_eq!(info.not_before, now_secs);
        assert_eq!(info.not_after, later_secs);
        assert!(info.self_signed);
        assert_eq!(info.key_algorithm, "EC-P256");
    }

    #[test]
    fn parse_ca_signed_and_expired_certs() {
        let now_secs = 1_700_000_000_i64;
        let past_start = now_secs - 100 * 86_400;
        let past_end = now_secs - 10 * 86_400;

        let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let mut ca_dn = DistinguishedName::new();
        ca_dn.push(DnType::CommonName, "Root CA");
        ca_dn.push(DnType::OrganizationName, "Test CA Org");
        ca_params.distinguished_name = ca_dn;
        let ca_key = KeyPair::generate().unwrap();
        let issuer = Issuer::new(ca_params, ca_key);

        let mut leaf_params = CertificateParams::new(vec!["leaf.test".to_string()]).unwrap();
        let mut leaf_dn = DistinguishedName::new();
        leaf_dn.push(DnType::CommonName, "leaf.test");
        leaf_params.distinguished_name = leaf_dn;
        leaf_params.not_before = ts(past_start).into();
        leaf_params.not_after = ts(past_end).into();
        let leaf_key = KeyPair::generate().unwrap();
        let leaf_cert = leaf_params.signed_by(&leaf_key, &issuer).unwrap();

        let info = parse_cert(leaf_cert.der()).unwrap();
        assert_eq!(info.subject_cn.as_deref(), Some("leaf.test"));
        assert_eq!(info.issuer_cn.as_deref(), Some("Root CA"));
        assert_eq!(info.issuer_org.as_deref(), Some("Test CA Org"));
        assert_eq!(info.sans, vec!["leaf.test".to_string()]);
        assert!(!info.self_signed);
        assert_eq!(info.not_before, past_start);
        assert_eq!(info.not_after, past_end);
        assert_eq!(days_left(info.not_after, now_secs), -10);
    }

    #[test]
    fn name_matches_table() {
        let sans = vec!["example.org".to_string(), "*.example.com".to_string()];
        assert!(name_matches("example.org", &sans));
        assert!(name_matches("EXAMPLE.ORG", &sans));
        assert!(name_matches("a.example.com", &sans));
        assert!(name_matches("A.EXAMPLE.COM", &sans));
        assert!(!name_matches("example.com", &sans));
        assert!(!name_matches("a.b.example.com", &sans));
        assert!(!name_matches("other.com", &sans));
        assert!(!name_matches("", &sans));
    }

    #[test]
    fn days_left_boundaries() {
        assert_eq!(days_left(86_400, 0), 1);
        assert_eq!(days_left(86_399, 0), 0);
        assert_eq!(days_left(0, 0), 0);
        assert_eq!(days_left(-1, 0), -1);
        assert_eq!(days_left(-86_400, 0), -1);
        assert_eq!(days_left(-86_401, 0), -2);
    }
}
