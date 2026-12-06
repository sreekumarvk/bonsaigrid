//! An authenticated identity and its authorization decision.

use crate::permission::{name_matches, Action, Permission, ResourceType};

/// An authenticated principal with its compiled permission grants. Built once at
/// authentication and bound to the connection; `authorize` runs per request and
/// allocates nothing.
#[derive(Clone, Debug)]
pub struct Principal {
    pub name: String,
    pub grants: Vec<Permission>,
    /// Admin bypasses the grant list and authorizes every operation (including
    /// otherwise-unmapped/administrative ones).
    pub is_admin: bool,
}

impl Principal {
    /// An unauthenticated principal with no grants and no admin — denied everything.
    pub fn unauthenticated() -> Principal {
        Principal {
            name: String::new(),
            grants: Vec::new(),
            is_admin: false,
        }
    }

    /// A principal with no grants and no admin — denied everything.
    pub fn empty(name: impl Into<String>) -> Principal {
        Principal {
            name: name.into(),
            grants: Vec::new(),
            is_admin: false,
        }
    }

    /// The permissive `anonymous` principal used when no security config is
    /// present — authorizes everything, preserving today's no-auth behavior.
    pub fn anonymous_full() -> Principal {
        Principal {
            name: "anonymous".into(),
            grants: Vec::new(),
            is_admin: true,
        }
    }

    /// Whether this principal represents an authenticated (or open-mode
    /// anonymous-admin) identity rather than an unauthenticated connection.
    pub fn is_authenticated(&self) -> bool {
        self.is_admin
            || (!self.name.is_empty() && (self.name != "anonymous" || !self.grants.is_empty()))
    }

    /// Authorize `action` on a resource of `rt` named `name`. Admin always
    /// passes; otherwise any grant whose type matches, whose glob matches the
    /// name, and whose action set contains `action` authorizes. Allocation-free.
    pub fn authorize(&self, rt: ResourceType, name: &str, action: Action) -> bool {
        if self.is_admin {
            return true;
        }
        self.grants.iter().any(|g| {
            g.resource_type == rt && g.actions.contains(action) && name_matches(&g.name, name)
        })
    }
}

/// Read one strict ASN.1 DER TLV: returns `(tag, value_slice, remaining_slice)`.
/// Supports short-form lengths (`0x00..=0x7F`) and canonical multi-byte lengths
/// (`0x81..=0x84`). Rejects BER indefinite lengths (`0x80`), non-minimal length
/// encodings, high-tag-number tags, and truncated inputs.
fn read_tlv(input: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    if input.len() < 2 {
        return None;
    }
    let tag = input[0];
    if (tag & 0x1F) == 0x1F {
        return None;
    }
    let len_b = input[1];
    let (len, hdr) = if len_b < 0x80 {
        (len_b as usize, 2usize)
    } else if len_b == 0x80 || len_b > 0x84 {
        return None;
    } else {
        let n = (len_b & 0x7F) as usize;
        if input.len() < 2 + n {
            return None;
        }
        // Minimal DER length: no leading zero byte.
        if input[2] == 0 {
            return None;
        }
        let mut len_u32 = 0u32;
        for &b in &input[2..2 + n] {
            len_u32 = (len_u32 << 8) | (b as u32);
        }
        let len = len_u32 as usize;
        // Single-byte long form is invalid if length < 0x80.
        if n == 1 && len < 0x80 {
            return None;
        }
        (len, 2 + n)
    };
    if len > input.len() - hdr {
        return None;
    }
    Some((tag, &input[hdr..hdr + len], &input[hdr + len..]))
}

fn expect_tag(input: &[u8], expected: u8) -> Option<(&[u8], &[u8])> {
    let (tag, val, rest) = read_tlv(input)?;
    if tag != expected {
        return None;
    }
    Some((val, rest))
}

fn decode_directory_string(tag: u8, bytes: &[u8]) -> Option<String> {
    match tag {
        // UTF8String (0x0C), PrintableString (0x13), TeletexString (0x14), IA5String (0x16)
        0x0C | 0x13 | 0x14 | 0x16 => std::str::from_utf8(bytes).ok().map(str::to_string),
        // BMPString (0x1E): big-endian UTF-16
        0x1E if bytes.len().is_multiple_of(2) => {
            let units: Vec<u16> = bytes
                .chunks_exact(2)
                .map(|c| u16::from_be_bytes([c[0], c[1]]))
                .collect();
            String::from_utf16(&units).ok()
        }
        _ => None,
    }
}

/// Extract the Subject Common Name (CN, OID `2.5.4.3`) from a DER-encoded
/// X.509 certificate using a strict ASN.1 DER TLV structural walk:
/// `Certificate -> tbsCertificate -> [0] version (optional) -> serialNumber ->
///  signature -> issuer (SKIPPED) -> validity -> subject`.
///
/// Never scans arbitrary bytes and never reads the Issuer DN or extensions.
pub fn cn_from_cert_der(der: &[u8]) -> Option<String> {
    const OID_CN: [u8; 3] = [0x55, 0x04, 0x03];

    let (cert_body, outer_rest) = expect_tag(der, 0x30)?;
    if !outer_rest.is_empty() {
        return None;
    }
    let (tbs_body, _) = expect_tag(cert_body, 0x30)?;

    // Optional explicit [0] version
    let cur = if tbs_body.first().copied() == Some(0xA0) {
        expect_tag(tbs_body, 0xA0)?.1
    } else {
        tbs_body
    };
    // serialNumber (INTEGER)
    let (_, cur) = expect_tag(cur, 0x02)?;
    // signature (AlgorithmIdentifier SEQUENCE)
    let (_, cur) = expect_tag(cur, 0x30)?;
    // issuer (Name SEQUENCE) — explicitly skipped
    let (_, cur) = expect_tag(cur, 0x30)?;
    // validity (Validity SEQUENCE)
    let (_, cur) = expect_tag(cur, 0x30)?;
    // subject (Name SEQUENCE)
    let (subject_body, _) = expect_tag(cur, 0x30)?;

    let mut rem = subject_body;
    let mut found = None;
    while !rem.is_empty() {
        let (rdn_body, next_rem) = expect_tag(rem, 0x31)?;
        rem = next_rem;
        let mut rdn_rem = rdn_body;
        while !rdn_rem.is_empty() {
            let (atv_body, next_rdn) = expect_tag(rdn_rem, 0x30)?;
            rdn_rem = next_rdn;
            let (oid_bytes, atv_rest) = expect_tag(atv_body, 0x06)?;
            let (val_tag, val_bytes, trailing) = read_tlv(atv_rest)?;
            if !trailing.is_empty() {
                return None;
            }
            if oid_bytes == OID_CN && found.is_none() {
                found = Some(decode_directory_string(val_tag, val_bytes)?);
            }
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::permission::ActionSet;

    fn tlv(tag: u8, content: &[u8]) -> Vec<u8> {
        let mut out = vec![tag];
        let len = content.len();
        if len < 0x80 {
            out.push(len as u8);
        } else if len <= 0xFF {
            out.push(0x81);
            out.push(len as u8);
        } else {
            out.push(0x82);
            out.extend_from_slice(&(len as u16).to_be_bytes());
        }
        out.extend_from_slice(content);
        out
    }

    fn cn_rdn(cn: &str) -> Vec<u8> {
        let oid = tlv(0x06, &[0x55, 0x04, 0x03]);
        let val = tlv(0x0C, cn.as_bytes());
        let mut atv = oid;
        atv.extend_from_slice(&val);
        tlv(0x31, &tlv(0x30, &atv))
    }

    fn build_x509_der(
        with_version: bool,
        issuer_cn: Option<&str>,
        subject_cn: Option<&str>,
        trailing_ext: &[u8],
    ) -> Vec<u8> {
        let mut tbs = Vec::new();
        if with_version {
            tbs.extend_from_slice(&tlv(0xA0, &tlv(0x02, &[0x02]))); // v3
        }
        tbs.extend_from_slice(&tlv(0x02, &[0x01])); // serialNumber
        tbs.extend_from_slice(&tlv(0x30, &[])); // signature AlgorithmIdentifier
        let issuer = match issuer_cn {
            Some(cn) => tlv(0x30, &cn_rdn(cn)),
            None => tlv(0x30, &[]),
        };
        tbs.extend_from_slice(&issuer);
        tbs.extend_from_slice(&tlv(0x30, &[])); // validity
        let subject = match subject_cn {
            Some(cn) => tlv(0x30, &cn_rdn(cn)),
            None => tlv(0x30, &[]),
        };
        tbs.extend_from_slice(&subject);
        tbs.extend_from_slice(&tlv(0x30, &[])); // subjectPublicKeyInfo
        tbs.extend_from_slice(trailing_ext);

        let mut cert = tlv(0x30, &tbs);
        cert.extend_from_slice(&tlv(0x30, &[])); // signatureAlgorithm
        cert.extend_from_slice(&tlv(0x03, &[0x00])); // signatureValue
        tlv(0x30, &cert)
    }

    #[test]
    fn cn_extractor_reads_real_x509_cert() {
        let mut params = rcgen::CertificateParams::new(vec!["localhost".into()]).unwrap();
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "alice-client");
        let kp = rcgen::KeyPair::generate().unwrap();
        let cert = params.self_signed(&kp).unwrap();
        assert_eq!(
            cn_from_cert_der(cert.der().as_ref()).as_deref(),
            Some("alice-client")
        );
        assert_eq!(cn_from_cert_der(b"no cert here"), None);
    }

    #[test]
    fn cn_extractor_ignores_decoy_issuer_and_extension_cns() {
        // Issuer CN is "admin" while Subject has NO CN (and extensions carry a decoy CN):
        // must return None, never Issuer CN or extension bytes!
        let mut decoy_ext_bytes = vec![0xA3];
        let ext_inner = tlv(0x30, &cn_rdn("evil-admin"));
        decoy_ext_bytes.push(ext_inner.len() as u8);
        decoy_ext_bytes.extend_from_slice(&ext_inner);

        let der_no_subject_cn = build_x509_der(true, Some("admin"), None, &decoy_ext_bytes);
        assert_eq!(cn_from_cert_der(&der_no_subject_cn), None);

        // With Subject CN "bob" and Issuer CN "ca", Subject wins (and v1 cert without [0] version works).
        let der_v1 = build_x509_der(false, Some("ca"), Some("bob"), &[]);
        assert_eq!(cn_from_cert_der(&der_v1).as_deref(), Some("bob"));
    }

    #[test]
    fn cn_extractor_supports_multibyte_der_lengths_and_rejects_malformed() {
        // 130-byte CN triggers 0x81 0x82 length encoding on UTF8String, ATV, RDN, Subject, etc.
        let long_cn = "a".repeat(130);
        let der = build_x509_der(true, Some("ca"), Some(&long_cn), &[]);
        assert_eq!(cn_from_cert_der(&der).as_deref(), Some(long_cn.as_str()));

        // Raw arbitrary fragment (not a valid X.509 Certificate) must be rejected.
        let fragment = cn_rdn("alice");
        assert_eq!(cn_from_cert_der(&fragment), None);

        // Non-canonical length (0x81 0x05 instead of 0x05) must be rejected.
        let non_canonical = [0x30, 0x81, 0x02, 0x30, 0x00];
        assert_eq!(cn_from_cert_der(&non_canonical), None);

        // BER indefinite length (0x80) must be rejected.
        let indefinite = [0x30, 0x80, 0x00, 0x00];
        assert_eq!(cn_from_cert_der(&indefinite), None);
    }

    #[test]
    fn unauthenticated_principal_state() {
        let u = Principal::unauthenticated();
        assert!(!u.is_authenticated());
        assert!(u.name.is_empty());
        assert!(!u.is_admin);
        assert!(!u.authorize(ResourceType::Map, "any", Action::Read));

        assert!(!Principal::empty("anonymous").is_authenticated());
        assert!(Principal::anonymous_full().is_authenticated());
        assert!(read_only_on_orders().is_authenticated());
    }

    fn read_only_on_orders() -> Principal {
        Principal {
            name: "app".into(),
            grants: vec![Permission {
                resource_type: ResourceType::Map,
                name: "orders*".into(),
                actions: ActionSet::of(Action::Read),
            }],
            is_admin: false,
        }
    }

    #[test]
    fn read_only_principal() {
        let p = read_only_on_orders();
        assert!(p.authorize(ResourceType::Map, "orders9", Action::Read));
        assert!(!p.authorize(ResourceType::Map, "orders9", Action::Put));
        assert!(!p.authorize(ResourceType::Map, "cart9", Action::Read)); // name mismatch
        assert!(!p.authorize(ResourceType::Queue, "orders9", Action::Read)); // type mismatch
    }

    #[test]
    fn admin_authorizes_everything() {
        let p = Principal {
            name: "ops".into(),
            grants: vec![],
            is_admin: true,
        };
        assert!(p.authorize(ResourceType::Map, "any", Action::Put));
        assert!(p.authorize(ResourceType::Cluster, "x", Action::Admin));
    }

    #[test]
    fn anonymous_full_authorizes_everything() {
        let p = Principal::anonymous_full();
        assert!(p.authorize(ResourceType::Map, "any", Action::Remove));
    }

    #[test]
    fn empty_principal_denies_everything() {
        let p = Principal::empty("nobody");
        assert!(!p.authorize(ResourceType::Map, "any", Action::Read));
    }
}
