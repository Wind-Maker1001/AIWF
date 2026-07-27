use std::{
    env,
    net::{AddrParseError, SocketAddr},
};
use url::Host;

const DEFAULT_ACCEL_HOST: &str = "127.0.0.1";
const DEFAULT_ACCEL_PORT: u16 = 18082;

pub struct ServerBind {
    pub host: String,
    pub port: u16,
}

impl ServerBind {
    pub fn from_env() -> Self {
        Self::from_values(
            env::var("AIWF_ACCEL_RUST_HOST").ok(),
            env::var("AIWF_ACCEL_RUST_PORT").ok(),
        )
    }

    fn from_values(host: Option<String>, port: Option<String>) -> Self {
        let host = host
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| DEFAULT_ACCEL_HOST.to_string());
        let port = port
            .and_then(|s| s.parse::<u16>().ok())
            .unwrap_or(DEFAULT_ACCEL_PORT);
        Self { host, port }
    }

    pub fn socket_addr(&self) -> Result<SocketAddr, AddrParseError> {
        format!("{}:{}", self.host, self.port).parse()
    }
}

pub fn env_truthy(name: &str) -> bool {
    env::var(name)
        .ok()
        .map(|v| {
            let t = v.trim().to_ascii_lowercase();
            matches!(t.as_str(), "1" | "true" | "yes" | "on")
        })
        .unwrap_or(false)
}

pub fn allow_egress_enabled() -> bool {
    env_truthy("AIWF_ALLOW_EGRESS") || env_truthy("AIWF_ALLOW_CLOUD_LLM")
}

pub fn is_local_endpoint(endpoint: &str) -> bool {
    let Ok(endpoint) = url::Url::parse(endpoint.trim()) else {
        return false;
    };
    if !matches!(endpoint.scheme(), "http" | "https") {
        return false;
    }
    match endpoint.host() {
        Some(Host::Domain(domain)) => domain
            .trim_end_matches('.')
            .eq_ignore_ascii_case("localhost"),
        Some(Host::Ipv4(address)) => address.is_loopback(),
        Some(Host::Ipv6(address)) => address.is_loopback(),
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_bind_defaults_to_loopback() {
        let bind = ServerBind::from_values(None, None);
        assert_eq!(bind.host, "127.0.0.1");
        assert_eq!(bind.port, 18082);
    }

    #[test]
    fn local_endpoint_requires_an_actual_loopback_host() {
        assert!(is_local_endpoint("http://127.0.0.1:4317"));
        assert!(is_local_endpoint("http://localhost:4317"));
        assert!(is_local_endpoint("http://LOCALHOST.:4317"));
        assert!(is_local_endpoint("http://[::1]:4317"));

        assert!(!is_local_endpoint("http://127.0.0.1.example.com:4317"));
        assert!(!is_local_endpoint("http://example.com/?next=localhost"));
        assert!(!is_local_endpoint("file://localhost/etc/passwd"));
        assert!(!is_local_endpoint("not a URL containing localhost"));
    }
}
