//! Optional LAN mDNS / DNS-SD advertisement (`_whisperbook._tcp.local.`) per ADR 0028.

use crate::config::{Config, normalized_base_path};
use mdns_sd::{ServiceDaemon, ServiceInfo};
use std::collections::HashMap;

pub(crate) struct DiscoveryHandle {
    daemon: ServiceDaemon,
    fullname: String,
}

impl DiscoveryHandle {
    pub(crate) fn start(
        config: &Config,
        spki_sha256: Option<&str>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let daemon = ServiceDaemon::new()?;
        let service_type = "_whisperbook._tcp.local.";
        let instance = config
            .discovery
            .instance_name
            .clone()
            .unwrap_or_else(|| "whisperbook-companion".into());
        let host_label = format!("{instance}.local.");
        let mut props = HashMap::new();
        props.insert("version".into(), env!("CARGO_PKG_VERSION").into());
        props.insert("protocol".into(), whisperbook_wire::WIRE_VERSION.into());
        props.insert(
            "sync".into(),
            if config.sync.enabled { "1" } else { "0" }.into(),
        );
        if let Some(spki) = spki_sha256 {
            props.insert("spki".into(), spki.to_owned());
        }
        if let Some(base) = normalized_base_path(config.base_path.as_deref())? {
            props.insert("path".into(), base);
        }
        let info = ServiceInfo::new(
            service_type,
            &instance,
            &host_label,
            "",
            config.bind.port(),
            Some(props),
        )?
        .enable_addr_auto();
        let fullname = info.get_fullname().to_owned();
        daemon.register(info)?;
        eprintln!("mDNS advertising {fullname} on port {}", config.bind.port());
        Ok(Self { daemon, fullname })
    }

    pub(crate) fn shutdown(self) {
        let _ = self.daemon.unregister(&self.fullname);
        let _ = self.daemon.shutdown();
    }
}
