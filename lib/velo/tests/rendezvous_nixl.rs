// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The native cases run with the NIXL C API and its UCX plugin. They check
//! the reader's path because a chunked read returns the same bytes.

#![cfg(target_os = "linux")]

use std::net::TcpListener;
use std::sync::Arc;
use velo::Velo;
use velo::transports::tcp::TcpTransportBuilder;

fn tcp_builder() -> velo::VeloBuilder {
    let tcp = TcpTransportBuilder::new()
        .from_listener(TcpListener::bind("127.0.0.1:0").unwrap())
        .unwrap()
        .build()
        .unwrap();
    Velo::builder().add_transport(Arc::new(tcp))
}

#[tokio::test]
async fn a_device_pin_alone_does_not_enable_nixl() {
    let node = tcp_builder()
        .nixl_net_devices("mlx5_0:2")
        .build()
        .await
        .unwrap();
    assert_eq!(node.rdma_registered_bytes(), 0);
    node.shutdown(velo::ShutdownPolicy::WaitForever).await;
}

#[cfg(feature = "ucx")]
#[tokio::test]
async fn a_build_linked_to_ucx_cannot_load_a_second_ucx_through_nixl() {
    // Even a TCP-only builder can share a process with a direct UCX node.
    let error = tcp_builder()
        .nixl_rdma()
        .build()
        .await
        .err()
        .expect("two copies of UCX");
    assert!(
        error.to_string().contains("without the ucx feature"),
        "{error}"
    );
}

#[cfg(not(feature = "ucx"))]
mod native {
    use super::*;
    use std::time::Duration;

    use bytes::Bytes;
    use prometheus::Registry;
    use velo::observability::VeloMetrics;
    use velo::{Handler, ShutdownPolicy};

    const TIMEOUT: Duration = Duration::from_secs(20);
    const ARENA: u64 = 1 << 20;

    struct Node {
        velo: Velo,
        registry: Registry,
    }

    impl Node {
        async fn new(arena: u64) -> Self {
            let node = Self::build(Some(arena)).await;
            assert_eq!(node.velo.rdma_registered_bytes() > 0, arena > 0);
            node
        }

        async fn build(arena: Option<u64>) -> Self {
            let registry = Registry::new();
            let metrics = VeloMetrics::register(&registry).unwrap();
            let builder = tcp_builder().metrics(Arc::new(metrics));
            let builder = match arena {
                Some(size) => builder
                    .nixl_rdma()
                    .rdma_arena_bytes(size)
                    .rdma_bounce_buffer_bytes(128 << 10),
                None => builder,
            };
            let velo = builder.build().await.unwrap();
            Self { velo, registry }
        }

        fn count(&self, reason: &str) -> u64 {
            self.counter("velo_rendezvous_rdma_path_total", "reason", reason)
        }

        fn counter(&self, name: &str, label: &str, value: &str) -> u64 {
            self.registry
                .gather()
                .iter()
                .filter(|family| family.name() == name)
                .flat_map(|family| family.get_metric())
                .filter(|m| {
                    m.get_label()
                        .iter()
                        .any(|l| l.name() == label && l.value() == value)
                })
                .map(|m| m.get_counter().value() as u64)
                .sum()
        }

        async fn stop(&self) {
            self.velo.shutdown(ShutdownPolicy::Timeout(TIMEOUT)).await;
            assert_eq!(self.velo.rdma_registered_bytes(), 0);
        }
    }

    async fn connect(owner: &Velo, reader: &Velo) {
        owner.register_peer(reader.peer_info()).unwrap();
        reader.register_peer(owner.peer_info()).unwrap();
        tokio::time::timeout(
            TIMEOUT,
            reader.wait_for_handler(owner.instance_id(), "_rv_attach"),
        )
        .await
        .unwrap()
        .unwrap();
    }

    fn payload(len: usize) -> Bytes {
        (0..len).map(|i| ((i * 73) ^ (i >> 15)) as u8).collect()
    }

    /// NIXL and UCX read process-wide configuration. Check that the
    /// named child actually ran before accepting a successful exit.
    fn in_child(test: &str, configure: impl FnOnce(&mut std::process::Command)) -> bool {
        const CHILD: &str = "VELO_NIXL_TEST_CHILD";
        if std::env::var(CHILD).as_deref() == Ok(test) {
            return true;
        }
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", "--include-ignored", test])
            .env(CHILD, test);
        configure(&mut command);
        let output = command.output().unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{test}\n{stdout}\n{stderr}"
        );
        false
    }

    #[tokio::test]
    async fn an_unsupported_nixl_port_fails_build() {
        if !in_child("native::an_unsupported_nixl_port_fails_build", |cmd| {
            cmd.env_remove("UCX_NET_DEVICES");
        }) {
            return;
        }
        let error = tcp_builder()
            .nixl_net_devices("mlx5_0:2")
            .nixl_rdma()
            .build()
            .await
            .err()
            .expect("NIXL would append :1 to the requested port");
        assert!(error.to_string().contains("port 1"), "{error}");
    }

    #[tokio::test]
    #[ignore = "needs libnixl_capi.so and the UCX plugin"]
    async fn a_device_pin_only_affects_its_nixl_instance() {
        if !in_child(
            "native::a_device_pin_only_affects_its_nixl_instance",
            |cmd| {
                // Leave only TCP so an absent NIC prevents registration even on a GPU host.
                cmd.env_remove("UCX_NET_DEVICES")
                    .env("UCX_TLS", "tcp,cuda_copy")
                    .env("UCX_ACC_DEVICES", "");
            },
        ) {
            return;
        }
        let pinned = tcp_builder()
            .nixl_rdma()
            .nixl_net_devices("no_such_nic0:1,no_such_nic1")
            .rdma_arena_bytes(ARENA)
            .build()
            .await
            .unwrap();
        assert_eq!(pinned.rdma_registered_bytes(), 0);
        assert!(std::env::var_os("UCX_NET_DEVICES").is_none());
        let unpinned = Node::new(ARENA).await;
        unpinned.stop().await;
        pinned.shutdown(ShutdownPolicy::Timeout(TIMEOUT)).await;
    }

    #[tokio::test]
    #[ignore = "needs libnixl_capi.so and the UCX plugin"]
    async fn ucx_net_devices_overrides_the_nixl_pin() {
        if !in_child("native::ucx_net_devices_overrides_the_nixl_pin", |cmd| {
            cmd.env("UCX_NET_DEVICES", "lo")
                .env("UCX_TLS", "tcp,cuda_copy")
                .env("UCX_ACC_DEVICES", "");
        }) {
            return;
        }
        let node = tcp_builder()
            .nixl_net_devices("no_such_nic0")
            .nixl_rdma()
            .rdma_arena_bytes(ARENA)
            .build()
            .await
            .unwrap();
        assert!(node.rdma_registered_bytes() > 0);
        node.shutdown(ShutdownPolicy::Timeout(TIMEOUT)).await;
    }

    #[tokio::test]
    async fn a_zero_arena_needs_no_library_and_advertises_no_agent() {
        let node = Node::new(0).await;
        assert!(
            node.velo
                .peer_info()
                .worker_address()
                .get_entry("nixl")
                .unwrap()
                .is_none()
        );
        node.stop().await;
    }

    #[tokio::test]
    #[ignore = "needs libnixl_capi.so and the UCX plugin"]
    async fn a_failed_ucx_backend_warns_how_to_enable_cuda() {
        if !in_child(
            "native::a_failed_ucx_backend_warns_how_to_enable_cuda",
            |cmd| {
                // Fail even on a CPU host, where NIXL skips its CUDA check.
                cmd.env("UCX_TLS", "no_such_transport");
            },
        ) {
            return;
        }
        let log = tempfile::NamedTempFile::new().unwrap();
        tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(log.reopen().unwrap())
            .init();
        let node = Node::build(Some(ARENA)).await;
        assert_eq!(node.velo.rdma_registered_bytes(), 0);
        let logs = std::fs::read_to_string(log.path()).unwrap();
        let warning = logs
            .lines()
            .find(|line| line.contains("nixl: create_backend(UCX) returned "))
            .unwrap_or_else(|| panic!("missing backend warning in {logs}"));
        assert!(
            warning.contains("UCX_TLS") && warning.contains("cuda_copy"),
            "{warning}"
        );
        node.stop().await;
    }

    #[tokio::test]
    async fn an_explicit_missing_prefix_disables_the_arena_even_with_a_system_install() {
        let empty = tempfile::tempdir().unwrap();
        if !in_child(
            "native::an_explicit_missing_prefix_disables_the_arena_even_with_a_system_install",
            |cmd| {
                cmd.env("NIXL_PREFIX", empty.path());
            },
        ) {
            return;
        }
        let node = Node::build(Some(ARENA)).await;
        assert_eq!(node.velo.rdma_registered_bytes(), 0);
        assert!(
            node.velo
                .peer_info()
                .worker_address()
                .get_entry("nixl")
                .unwrap()
                .is_none()
        );
        node.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "needs libnixl_capi.so and the UCX plugin"]
    async fn either_end_can_be_a_plain_tcp_node() {
        let nixl = Node::new(ARENA).await;
        let tcp = Node::build(None).await;
        let data = payload(300_007);
        for (owner, reader) in [(&nixl, &tcp), (&tcp, &nixl)] {
            connect(&owner.velo, &reader.velo).await;
            let anchor = owner.velo.data_anchor(data.clone());
            assert_eq!(
                reader.velo.get(anchor.handle()).bytes().await.unwrap(),
                data
            );
            assert_eq!(reader.count("get_failed"), 0);
            assert_eq!(reader.count("ok"), 0);
        }
        assert!(tcp.count("not_configured") > 0);
        assert_eq!(nixl.count("no_offer"), 2, "owner and reader both decline");
        tcp.stop().await;
        nixl.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "needs the NIXL UCX plugin with UCX protocol emulation controls"]
    async fn a_refused_native_get_falls_back_to_chunks() {
        // A loopback GET needs emulation. Disable it in a fresh process
        // before UCX reads its configuration for the first time.
        if !in_child("native::a_refused_native_get_falls_back_to_chunks", |cmd| {
            cmd.env("UCX_TLS", "^sm,self")
                .env("UCX_NET_DEVICES", "lo")
                .env_remove("UCX_PROTO_EMULATION_ENABLE");
        }) {
            return;
        }
        let owner = Node::new(ARENA).await;
        let reader = Node::new(ARENA).await;
        connect(&owner.velo, &reader.velo).await;
        let data = payload(300_007);
        let anchor = owner.velo.data_anchor(data.clone());
        assert_eq!(
            reader.velo.get(anchor.handle()).bytes().await.unwrap(),
            data
        );
        assert_eq!(reader.count("get_failed"), 1);
        assert_eq!(reader.count("ok"), 0);
        #[cfg(feature = "test-helpers")]
        assert_eq!(reader.velo.rdma_in_flight_transfers(), 0);
        drop(anchor);
        reader.stop().await;
        owner.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "needs libnixl_capi.so and the UCX plugin"]
    async fn direct_and_bounced_reads_use_nixl_with_a_tcp_messenger() {
        let owner = Node::new(ARENA).await;
        let reader = Node::new(ARENA).await;
        connect(&owner.velo, &reader.velo).await;
        let data = payload(300_007);
        let anchor = owner.velo.data_anchor(data.clone());
        let pinned = reader.velo.get(anchor.handle()).pinned().await.unwrap();
        assert_eq!(&pinned[..], &data[..]);
        assert_eq!(reader.count("ok"), 1);

        // The second read uses cached metadata. Its last chunk is partial and
        // each side must reuse both of its buffers.
        let large = payload(2_300_017);
        let big = owner.velo.data_anchor(large.clone());
        assert_eq!(reader.velo.get(big.handle()).bytes().await.unwrap(), large);
        assert_eq!(reader.count("bounce_both"), 1);
        assert_eq!(reader.count("get_failed"), 0);
        // Registering the same owner again after a gap must make a new
        // endpoint. Its metadata still has the same name.
        reader.velo.unregister_peer(owner.velo.instance_id());
        connect(&owner.velo, &reader.velo).await;
        assert_eq!(
            reader.velo.get(anchor.handle()).bytes().await.unwrap(),
            data
        );
        assert_eq!(reader.count("ok"), 2);
        drop((big, anchor));
        reader.stop().await;
        assert_eq!(&pinned[..], &data[..]);
        owner.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "needs libnixl_capi.so and the UCX plugin"]
    async fn concurrent_reads_share_one_registration_per_node() {
        let owner = Node::new(4 * ARENA).await;
        let reader = Node::new(4 * ARENA).await;
        connect(&owner.velo, &reader.velo).await;
        let anchors: Vec<_> = (1..=16)
            .map(|i| {
                owner
                    .velo
                    .data_anchor(Bytes::from(vec![i; 96_000 + i as usize]))
            })
            .collect();
        let reads = anchors.iter().map(|a| reader.velo.get(a.handle()).pinned());
        let buffers = futures::future::join_all(reads).await;
        for (index, result) in buffers.into_iter().enumerate() {
            let bytes = result.unwrap();
            assert_eq!(bytes.len(), 96_001 + index);
            assert!(bytes.iter().all(|b| *b == index as u8 + 1));
        }
        assert_eq!(reader.count("ok"), 16);
        for node in [&reader, &owner] {
            assert_eq!(
                node.counter("velo_rdma_registrations_total", "kind", "arena"),
                1
            );
        }
        drop(anchors);
        reader.stop().await;
        owner.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "needs libnixl_capi.so and the UCX plugin"]
    async fn naming_tcp_keeps_a_staged_send_on_tcp() {
        let owner = Node::new(ARENA).await;
        let reader = Node::new(ARENA).await;
        reader
            .velo
            .register_handler(
                Handler::unary_handler("check", |ctx| {
                    assert_eq!(ctx.payload, payload(600_003));
                    Ok(Some(Bytes::from_static(b"ok")))
                })
                .build(),
            )
            .unwrap();
        connect(&owner.velo, &reader.velo).await;
        let receiver = reader.velo.instance_id();
        tokio::time::timeout(TIMEOUT, owner.velo.wait_for_handler(receiver, "check"))
            .await
            .unwrap()
            .unwrap();
        let call = || {
            owner
                .velo
                .unary("check")
                .unwrap()
                .instance(receiver)
                .raw_payload(payload(600_003))
                .timeout(TIMEOUT)
        };
        assert_eq!(call().transport("tcp").send().await.unwrap(), b"ok"[..]);
        assert_eq!(reader.count("no_offer"), 1);
        assert_eq!(reader.count("ok"), 0);
        assert_eq!(call().send().await.unwrap(), b"ok"[..]);
        assert_eq!(reader.count("ok"), 1);
        reader.stop().await;
        owner.stop().await;
    }
}
