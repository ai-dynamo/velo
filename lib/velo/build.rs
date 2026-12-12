// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The arena, offer and reader are shared by both Linux providers.
    println!("cargo::rustc-check-cfg=cfg(velo_rdma)");
    if cfg!(any(feature = "ucx", feature = "nixl"))
        && std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("linux")
    {
        println!("cargo::rustc-cfg=velo_rdma");
    }

    // Only compile proto files if grpc feature is enabled
    #[cfg(feature = "grpc")]
    {
        tonic_build::configure()
            .bytes(["velo.streaming.v1.FramedData"])
            .compile_protos(&["proto/velo.proto"], &["proto"])?;
    }
    Ok(())
}
