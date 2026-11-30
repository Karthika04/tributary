# Changelog

All notable changes to Tributary. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/): a major version for a breaking change to
the wire protocol, the client API or the on-disk format, a minor version for new
features, a patch version for fixes.

## [Unreleased]

## [1.0.0] - 2026-11-29

The first release: a replicated message queue in the style of Apache Kafka, built from
scratch in Java.

### Storage
- Append-only commit log split into segments, each a data file plus a memory-mapped
  offset index.
- CRC32C on every record; crash recovery that truncates a torn last write.
- Retention by age and by size.

### Protocol, broker and clients
- Custom binary protocol over TCP: length-prefixed frames, versioned headers,
  correlation IDs, 17 error codes, GZIP batch compression.
- Broker with one virtual thread per connection, key-hash partitioning (Kafka's
  murmur2), long polling and graceful shutdown.
- Java client library: a producer with batching, linger, backpressure and retries, and
  a consumer that fetches from many partitions in one request.
- `tributary` command-line tool: create-topic, topics, produce, consume, offsets, lag,
  version.

### Consumer groups
- Broker-side partition assignment (range and round-robin), heartbeats, session
  timeouts and rebalancing.
- Committed offsets stored in the internal `__consumer_offsets` topic, with fencing so
  a removed member cannot commit.

### Replication
- Raft written from scratch: leader election with PreVote and CheckQuorum, log
  replication and group commit (one fsync for many writes).
- A 3-broker cluster where every write is a Raft command; followers redirect clients
  to the leader, and losing any one broker loses no acknowledged write.

### Verification
- Chaos tests against real broker processes and a fault-injecting TCP proxy: kill -9,
  network partitions, frozen processes and slow links. 500 rounds, 2,464,412
  acknowledged writes, 0 lost.
- Seeded fuzzing of every decoder; it found and fixed 3 bugs.
- 177 tests, run in CI on every push.

### Performance
- Load generator with latency percentiles corrected for coordinated omission, and JMH
  micro-benchmarks. On a MacBook Pro (M3 Pro): 3.3 million records per second (100-byte
  records), 605 MB/s (10 KB records) and an end-to-end p99 of 7 ms on a single broker.

### Observability
- Prometheus metrics: request rate, errors and latency by API, records and bytes by
  topic, consumer lag, Raft leader, term and commit progress, JVM health.
- A Grafana dashboard, and logs in text or JSON with each request's client and
  correlation ID.

### Packaging
- A 72.5 MB Docker image (compressed) for amd64 and arm64, with a Java runtime cut
  down by jlink, running as a non-root user.
- `docker compose up` starts 3 brokers, Prometheus and Grafana. CI starts that stack
  on every push, kills the Raft leader and checks that nothing was lost.
- Release packages for the broker and the CLI, with SHA-256 checksums.

[Unreleased]: https://github.com/Karthika04/tributary/compare/v1.0.0...HEAD
[1.0.0]: https://github.com/Karthika04/tributary/releases/tag/v1.0.0
