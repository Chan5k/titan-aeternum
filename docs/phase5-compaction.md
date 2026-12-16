# Snapshot safety: legal state above the transfer ceiling

Raft's encoded snapshot limit is 536,870,912 bytes. A legal set of retained transaction images can exceed that limit. The Phase IV native binary shut down during a manual checkpoint on such a set. Automatic and manual compaction shared the same fatal error path. In Phase V, exact serialized image lengths are maintained as images are loaded, installed and committed. Compaction checks the complete canonical snapshot against the ceiling and streams the same encoding into a bounded buffer. An oversized but valid image is deferred without changing the committed prefix. A manual request returns SNAPSHOT_TOO_LARGE; other integrity or I/O errors are not classified as size deferrals.

Automatic retry requires at least 64 additional commits since deferral and the ordinary 1,024-entry compaction depth. While pins prevent compaction, the log can continue growing. This is not a storage backpressure or incremental SQL replication solution.

The native regression covers the real ceiling using pinned 17 MB images and a later release of those pins. A separate five-voter regression exercises an artificially low limit, serves writes, and compacts after the blocker clears. Byte-for-byte canonical encoding and exact-bound tests are included.
