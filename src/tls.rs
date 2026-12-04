//! TLS certificate management, DER & SPKI SHA-256 pinning, and hot-reload watcher (ADR 0028).

use crate::config::{Config, file_identity};
use crate::store::atomic_file;
use axum_server::tls_rustls::RustlsConfig;
use sha2::{Digest, Sha256};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

pub(crate) struct CertPlan {
    pub cert: PathBuf,
    pub key: PathBuf,
    pub dev: Option<(PathBuf, String, String)>,
}

impl CertPlan {
    pub(crate) fn of(config: &Config) -> Result<Self, Box<dyn std::error::Error>> {
        match (&config.tls_cert, &config.tls_key) {
            (Some(c), Some(k)) => Ok(Self {
                cert: c.clone(),
                key: k.clone(),
                dev: None,
            }),
            (None, None) => {
                let names_file = config.data_dir.join("dev-cert-names.txt");
                let wanted = dev_cert_name_list(&config.dev_cert_names).join("\n");
                let recorded = fs::read_to_string(&names_file)
                    .unwrap_or_else(|_| "localhost\n127.0.0.1".into());
                Ok(Self {
                    cert: config.data_dir.join("dev-cert.pem"),
                    key: config.data_dir.join("dev-key.pem"),
                    dev: Some((names_file, wanted, recorded)),
                })
            }
            _ => Err("tls_cert and tls_key must be configured together".into()),
        }
    }
}

pub(crate) fn dev_cert_name_list(extra: &[String]) -> Vec<String> {
    let mut names: Vec<String> = vec!["localhost".into(), "127.0.0.1".into()];
    let mut more: Vec<String> = extra
        .iter()
        .filter(|n| !names.contains(n))
        .cloned()
        .collect();
    more.sort();
    more.dedup();
    names.extend(more);
    names
}

pub(crate) fn dev_certificate(
    extra: &[String],
) -> Result<rcgen::CertifiedKey, Box<dyn std::error::Error>> {
    let mut sans = Vec::new();
    for name in dev_cert_name_list(extra) {
        sans.push(match name.parse::<std::net::IpAddr>() {
            Ok(ip) => rcgen::SanType::IpAddress(ip),
            Err(_) => rcgen::SanType::DnsName(name.clone().try_into().map_err(|_| {
                format!("dev_cert_names: {name:?} is not a DNS name or IP address")
            })?),
        });
    }
    let key_pair = rcgen::KeyPair::generate()?;
    let mut params = rcgen::CertificateParams::default();
    params.subject_alt_names = sans;
    let cert = params.self_signed(&key_pair)?;
    Ok(rcgen::CertifiedKey { cert, key_pair })
}

pub(crate) fn ensure_tls_files(
    config: &Config,
) -> Result<(PathBuf, PathBuf, CertFingerprints), Box<dyn std::error::Error>> {
    let plan = CertPlan::of(config)?;
    let (cert, key) = (plan.cert.clone(), plan.key.clone());
    if let Some((names_file, wanted, recorded)) = &plan.dev
        && (!cert.exists() || !key.exists() || recorded != wanted)
    {
        if cert.exists() {
            eprintln!("dev certificate regenerated; previously pinned phones must pair again");
        }
        let generated = dev_certificate(&config.dev_cert_names)?;
        atomic_file(&key, generated.key_pair.serialize_pem().as_bytes())?;
        atomic_file(&cert, generated.cert.pem().as_bytes())?;
        atomic_file(names_file, wanted.as_bytes())?;
    }
    let fps = pem_fingerprints(&cert)?;
    eprintln!(
        "TLS certificate DER SHA-256: {} | SPKI SHA-256: {} ({})",
        fps.cert_sha256,
        fps.spki_sha256,
        cert.display()
    );
    Ok((cert, key, fps))
}

#[derive(Debug, Clone)]
pub(crate) struct CertFingerprints {
    pub cert_sha256: String,
    pub spki_sha256: String,
}

/// Compute both certificate DER SHA-256 and SubjectPublicKeyInfo (SPKI) SHA-256 from PEM.
pub(crate) fn pem_fingerprints(
    path: &Path,
) -> Result<CertFingerprints, Box<dyn std::error::Error>> {
    let pem = fs::read(path)?;
    let der = rustls_pemfile::certs(&mut std::io::BufReader::new(pem.as_slice()))
        .next()
        .ok_or("certificate PEM contains no certificate")??;
    let cert_sha256 = hex::encode(Sha256::digest(der.as_ref()));
    let spki = extract_x509_spki(der.as_ref())?;
    let spki_sha256 = hex::encode(Sha256::digest(spki));
    Ok(CertFingerprints {
        cert_sha256,
        spki_sha256,
    })
}

/// Extract the raw DER-encoded `SubjectPublicKeyInfo` TLV from an X.509 certificate.
///
/// Certificate ::= SEQUENCE { tbsCertificate TBSCertificate, ... }
/// TBSCertificate ::= SEQUENCE {
///   [0] EXPLICIT version OPTIONAL,
///   serialNumber INTEGER,
///   signature AlgorithmIdentifier,
///   issuer Name,
///   validity Validity,
///   subject Name,
///   subjectPublicKeyInfo SubjectPublicKeyInfo,
///   ...
/// }
pub(crate) fn extract_x509_spki(der: &[u8]) -> Result<&[u8], String> {
    let (_, cert_body, _) = read_tlv(der)?;
    let (tbs_tag, tbs_body, _) = read_tlv(cert_body)?;
    if tbs_tag != 0x30 {
        return Err("X.509 TBSCertificate is not a SEQUENCE".into());
    }
    let mut cur = tbs_body;
    // Optional explicit [0] version
    if cur.first() == Some(&0xA0) {
        let (_, _, rest) = read_tlv(cur)?;
        cur = rest;
    }
    // Skip serialNumber, signature, issuer, validity, subject (5 elements)
    for _ in 0..5 {
        let (_, _, rest) = read_tlv(cur)?;
        cur = rest;
    }
    // Next element is SubjectPublicKeyInfo (full TLV including tag + length + value)
    let (spki_tag, _, rest) = read_tlv(cur)?;
    if spki_tag != 0x30 {
        return Err("X.509 SubjectPublicKeyInfo is not a SEQUENCE".into());
    }
    let spki_len = cur.len() - rest.len();
    Ok(&cur[..spki_len])
}

fn read_tlv(input: &[u8]) -> Result<(u8, &[u8], &[u8]), String> {
    let (&tag, after_tag) = input.split_first().ok_or("truncated DER TLV")?;
    let (&len_byte, mut rest) = after_tag.split_first().ok_or("truncated DER length")?;
    let len = if len_byte & 0x80 == 0 {
        len_byte as usize
    } else {
        let count = (len_byte & 0x7F) as usize;
        if count == 0 || count > 4 || rest.len() < count {
            return Err("unsupported or truncated DER length".into());
        }
        let mut l = 0usize;
        for &b in &rest[..count] {
            l = (l << 8) | (b as usize);
        }
        rest = &rest[count..];
        l
    };
    if rest.len() < len {
        return Err("truncated DER value".into());
    }
    Ok((tag, &rest[..len], &rest[len..]))
}

/// Periodically checks TLS cert & key files and hot-reloads `RustlsConfig` on change (e.g. Let's Encrypt / Tailscale renewal).
pub(crate) fn spawn_cert_reloader(
    tls: RustlsConfig,
    cert: PathBuf,
    key: PathBuf,
    interval: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut last_cert = file_identity(&cert).ok();
        let mut last_key = file_identity(&key).ok();
        let mut tick = tokio::time::interval(interval);
        tick.tick().await;
        loop {
            tick.tick().await;
            let cur_cert = file_identity(&cert).ok();
            let cur_key = file_identity(&key).ok();
            if cur_cert != last_cert || cur_key != last_key {
                match tls.reload_from_pem_file(&cert, &key).await {
                    Ok(()) => {
                        last_cert = cur_cert;
                        last_key = cur_key;
                        if let Ok(fps) = pem_fingerprints(&cert) {
                            eprintln!(
                                "Hot-reloaded TLS certificate | DER SHA-256: {} | SPKI SHA-256: {}",
                                fps.cert_sha256, fps.spki_sha256
                            );
                        }
                    }
                    Err(e) => {
                        eprintln!("TLS certificate hot-reload failed (keeping previous): {e}");
                    }
                }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_valid_spki_from_rcgen_dev_cert() {
        let ck = dev_certificate(&["192.168.1.50".into()]).unwrap();
        let spki = extract_x509_spki(ck.cert.der()).unwrap();
        assert!(spki.len() > 32);
        assert_eq!(spki[0], 0x30);
    }
}
