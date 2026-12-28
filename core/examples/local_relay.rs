//! # Loopback relay
//!
//! An iroh relay on 127.0.0.1 for the two-node scripts in `development/`, so
//! they do not depend on the public relays. It prints its URL, which the
//! daemons read from `SD_RELAY_URL`, and serves until stdin closes. A killed
//! harness closes the pipe, so no relay outlives its run.
//!
//! ```sh
//! cargo build -p sd-core --example local_relay
//! ```

use std::{
	io::Read,
	net::{Ipv4Addr, SocketAddr},
};

use anyhow::Context;
use iroh_relay::server::{AccessConfig, RelayConfig, Server, ServerConfig};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
	let relay = Server::spawn(ServerConfig::<(), ()> {
		relay: Some(RelayConfig {
			http_bind_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
			tls: None,
			limits: Default::default(),
			key_cache_capacity: Some(1024),
			access: AccessConfig::Everyone,
		}),
		quic: None,
		metrics_addr: None,
	})
	.await?;
	println!(
		"http://{}",
		relay.http_addr().context("relay has no address")?
	);

	tokio::task::spawn_blocking(|| std::io::stdin().read_to_end(&mut Vec::new())).await??;
	Ok(())
}
