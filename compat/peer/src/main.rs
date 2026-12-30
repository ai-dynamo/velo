// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! One side of the mixed-version scenario, on an older velo.
//!
//! `velo-compat-peer <frontend|worker> <tcp|tcp-default|ucx>`, with the control link on
//! stdin and stdout. `lib/velo/tests/mixed_version` starts it.
//! `compat/peer-0.23` builds this file too, on velo 0.23.

#[path = "../../../lib/velo/tests/mixed_version/scenario.rs"]
mod scenario;

/// Velo 0.24 moved these to the crate root.
mod moved {
    pub use velo::streaming::{
        StreamAnchor, StreamAnchorHandle, StreamError, StreamFrame, StreamSender,
    };
}

use anyhow::{Result, bail};
use scenario::{Lane, run_frontend, run_worker, stop};
use tokio::io::{stdin, stdout};

#[tokio::main(worker_threads = 2)]
async fn main() {
    let result = run().await;
    if let Err(error) = &result {
        eprintln!("{error:#}");
    }
    // A return would wait for a read of stdin that is still pending.
    std::process::exit(i32::from(result.is_err()));
}

async fn run() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let (role, lane) = match args[..] {
        [role, "tcp"] => (role, Lane::Tcp),
        [role, "tcp-default"] => (role, Lane::TcpDefault),
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        [role, "ucx"] => (role, Lane::Ucx),
        _ => bail!("usage: velo-compat-peer <frontend|worker> <tcp|tcp-default|ucx>"),
    };
    let (node, _registry) = match role {
        "frontend" => run_frontend(lane, stdin(), stdout()).await?,
        "worker" => run_worker(lane, stdin(), stdout()).await?,
        _ => bail!("no such role: {role}"),
    };
    stop(node).await;
    Ok(())
}
