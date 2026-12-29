# Standalone host adapters

[http1](http1/src/lib.rs) serves requests on an injected network and executor. It uses the HTTP/1 protocol implementation in ureq-proto and works with both runtimes. [runtime-async](runtime-async/src/lib.rs) supplies an alternative executor, timers and sockets. Both packages depend on the [runtime interfaces](../runtime/README.md). The toolkit has no dependency on these adapters.

For the Tokio host, see [fullnode/runtime-tokio](../../fullnode/runtime-tokio/src/lib.rs). The mainnet HTTP adapter uses Axum. Explorer and Hascan can share the HTTP/1 adapter across runtimes.

Run `bash ../../fullnodetest/scripts/verify-explorer.sh` to build an [external consumer](../../fullnodetest/runtime-consumer/tests/embed.rs) without Tokio or Axum. It starts a SQLite-backed index service and an embedded Explorer on separate executors, queries the index through Explorer, and verifies that each service releases its listener.
