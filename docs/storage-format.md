# TITAN on-disk format, version 1

All binary integers are little-endian. The files below occur separately in the SQL state and Raft storage areas. A store is opened for one writer at a time; it does not coordinate writes from arbitrary programs. CRC32 detects accidental damage, not malicious tampering. Do not edit, truncate or copy an active store piecemeal.

## Checkpoint: titan.pages

The file consists of 4,096-byte pages. A header at byte 0 contains `TITP` (4 bytes), version (u16), page kind (u16: 0 metadata, 1 data), page number (u64), slot count (u16), free-space frontier (u16), checkpoint sequence (u64), and CRC32 (u32). CRC32 covers bytes [0,28) and [32,4096). Page 0 additionally contains total page count at offset 32 (u64), record count at 40 (u64), and page size at 48 (u32). Page 0 has no slots.

Each data-page slot occupies four bytes (u16 cell offset, u16 cell length). Slots grow forward from offset 32, cells backward from the end of the page, and the frontier identifies their boundary with unused space. The first cell of a record starts with key length (u16), total value length (u64), then the key and an initial value fragment. Continuation cells contain only value bytes. The decoder consumes exactly the declared value length before treating the next cell as another record. Keys are at most 4,050 bytes. Recovery validates generations, page CRCs, counts and slot boundaries and reconstructs the resident B+ tree. Internal index nodes are not a persistent on-disk page type.

## Write-ahead log: titan.wal

Every frame begins with the 32-byte `TWL1` header: magic, u16 version, two reserved bytes, u64 sequence, u64 payload length, CRC32 of payload (u32), then CRC32 of first 28 header bytes (u32). Payload begins with u32 operation count, followed by records with one byte (0 delete, 1 put), u32 key length, u64 value length, key bytes and value bytes. A delete carries no value. Encoded batch maximum is 1 GiB. The 16-byte `DONE` footer holds the same u64 sequence and u32 payload CRC.

Append and fsync precede publication of the commit fence. Readers never accept a corrupted committed batch as a normal end-of-file condition. Recovery validates sequential committed batches and can trim an incomplete, unacknowledged trailing write under the documented failure model.

## Commit fence: titan.meta

Two alternating 4,096-byte slots each contain `TFNC`, u16 version, two reserved bytes, a u64 committed sequence beginning at byte 8, zero padding, and CRC32 of the preceding 4,092 bytes. The parity of the sequence selects the slot. The most recent valid slot bounds replay. The fence file also carries the exclusive writer lock. Each fence update is synced before returning a successful storage write.

## Publication and higher-level state

Checkpoint writes and syncs `titan.pages.next`; publication renames it to `titan.pages` and syncs the directory on the production Linux filesystem before recycling the old WAL. A checkpoint compacts obsolete cells by rewriting live keys. Snapshot page caching is bounded; dirty WAL-backed entries are separate. Higher layers encode their typed SQL images, transaction metadata and Raft records as opaque values in these files. This is a local checkpoint, not a Raft InstallSnapshot mechanism.

Implementation: `src/storage.rs` and `src/storage/{pages,wal,index}.rs`. Verified by `tests/storage.rs` (real abrupt exit, torn frames, bad committed/snapshot bytes, stale prefixes, 100,000-key split/merge and reclamation).
