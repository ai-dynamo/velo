# Summary

[Introduction](introduction.md)
[Getting started](guides/getting-started.md)

# Concepts

- [Messaging](concepts/messaging.md)
- [Events](concepts/events.md)
- [Streaming](concepts/streaming.md)
- [Batched streaming](concepts/batched-streaming.md)
- [Transports](concepts/transports.md)
- [Discovery](concepts/discovery.md)
- [The hub](concepts/hub.md)
  - [Write a hub extension](concepts/hub-extensions.md)
- [Work queues](concepts/queues.md)
- [Shutdown and drain](concepts/shutdown.md)
- [Rendezvous and RDMA](concepts/rendezvous.md)

# Guides

- [Migrate ownership, dispatch, and cancellation to 0.19](guides/migrate-dispatch-and-cancellation.md)
- [Migrate to the Velo handle in 0.21](guides/migrate-velo-handle.md)
- [Move off the manager accessors in 0.22.1](guides/migrate-manager-accessors.md)
- [Services and stream transports](guides/migrate-services.md)
- [Move off the Messenger front door (0.22.1, 0.23.0)](guides/migrate-messenger-front-door.md)
- [Move to the public paths of 0.23.0](guides/migrate-public-paths.md)
- [Move to the rendezvous handle of 0.23.0](guides/migrate-rendezvous-handle.md)
- [Move to the fixed RDMA arena of 0.23.0](guides/migrate-rdma-arena.md)
- [Move to the rendezvous holds of 0.23.0](guides/migrate-rendezvous-holds.md)
- [Move a hub extension to 0.23.0](guides/migrate-hub-extensions.md)
- [Write an out-of-tree transport](guides/out-of-tree-transport.md)
- [Tune batched streaming](guides/tune-batched-streaming.md)
- [Run rendezvous with direct UCX](guides/ucx-rdma.md)
- [Run rendezvous with NIXL](guides/nixl-rdma.md)
- [Run the examples](guides/examples.md)

# Operations

- [Observability](operations/observability.md)
- [Stream saturation](operations/saturation.md)
- [Benchmarking](operations/benchmarking.md)
- [Response plane performance](operations/response-plane-performance.md)
- [RDMA performance](operations/rdma-performance.md)
- [QUIC performance](operations/quic-performance.md)

# Development

- [Workspace crates](development/architecture.md)
- [Versioning](development/versioning.md)
- [Testing](development/testing.md)
- [Review for performance](development/performance-review.md)
- [Coding gotchas](development/coding-gotchas.md)
- [Documentation](development/documentation.md)
- [Batched streaming design](development/batched-streaming-design.md)
- [RDMA design](development/rdma-design.md)

# Appendix

- [Glossary](appendix/glossary.md)
- [Metrics reference](appendix/metrics.md)
- [Known limitations](appendix/limitations.md)
