# DeLawson

An open source distributed store, designed by Bob Jenkins, written by AI in Rust. 
Perhaps for shared AI memory. Billing will be by physical storage, proportional 
to costs. Automatic compression and encryption. Objects can contain up to 2^64 records.

Unfinished. Do not depend on. Expect frequent backward-incompatible changes. Garbage 
collection, replication, erasure coding, user accounts, caching, 
ring balancing, keyed objects, compute et cetera are still unimplemented. No hardening 
done. Currently implementing EN persistence. You can see what is implemented, and what
is designed, but this will remain a single-person development until all the 
major pieces are in and working.

Named after George DeLawson Lowry (b. 17 January 1880, Hagersville, Ontario;
d. 1919, Buffalo, New York) — a piano teacher who
played jazz in the style of Gershwin. He went by **Laws**, short for DeLawson.
See [his page](https://burtleburtle.net/gene/glowry18800117.html).

## Overview

A single DeLawson object holds up to 2^64 records. A cluster can have up to 2^64 machines.
Record numbers are stable. An object is decomposed through four levels:

```
object  ──▶ metadata + list of streams
stream  ──▶ list of extents
extent  ──▶ list of instances
instance ─▶ contiguous block of data on disk
```

Those levels are split across three node types:

```
DN  Directory Node   directory hierarchy, object metadata, stream definitions
SN  Stream Node      extents per stream, instances per extent, erasure coding
EN  Extent Node      stores instances: the encrypted compressed bytes on disk
```

Around those sit `FE` (Front End: authorization and coordination), `KS` (Key
Store: the daily master keys), the `laws` client (compression, interface,
connection to FE), and eventually Compute machines and ring management. User 
code runs only on Compute. Decryption keys never go on machines where user code runs.

The DN tier will be self-hosted: directory and object metadata live in DeLawson
keyed objects, reached through a small bootstrap root that is the only state
stored outside the object hierarchy. (Currently it's just another Raft ring.)

There will be two flavors of object:

- **Sequential** — variable-length records, appended only at the end,
  addressed by 64-bit record number.
- **Keyed** — records ordered by sorted key, insertion permitted in the
  middle. Not started, will be implemented on top of sequential.

Since it is open source, a storage cluster can run inside a compute cluster, sharing network.
Stable indexes are possible, referencing 
(object, record number) for sequential objects and (object, key) for keyed objects.

## Useful bits (not all implemented yet)

Will DeLawson get used? I don't know. But even if it doesn't, it serves as a demo of how to do a distributed store.

### Philosophy
- Billing is proportional to costs: for example billing by physical storage not logical.
- Automatic compression and encryption of data and messages, erasure coding of data.
- Deliver the capabilities of the hardware: the software should not get in the way.
- Throughput not latency: everything is asynchronous and batched.
- Tracks record numbers. Appends, extents, streams can be internally rewritten, but record numbers are stable.
- Big objects, up to 2^64 records. Also small objects.
- Big clusters, up to 2^64 machines. Also small clusters, but it takes at least 10 disks to make sense.
- Reliability: all disasters will occur eventually, be robust to as many as possible
- Nested failure domains. Power, software deployments, network, rack should be nested not orthogonal.
- Nullius in verba: take nobody's word for it, test and derive everything
  
### Objects and records
- User appends can calculate CRC on uncompressed unencrypted buffer, then do user validation on buffer, then send
  CRC and buffer. So buffer corruption after CRC is computed is detected. CRC checked before returning data.
- Automatic compression and encryption of data and messages. LZ4 compression, AEGIS-256x2 encryption and authentication.
- Fast 64-bit CRC and per-thread RNG, but AESIG auth codes make CRC not needed for encrypted data.
- Big objects through concatenation of small objects. A'=A+A, 40 times, grows by a factor of a trillion.
- Big objects, up to 2^64 records. I've tested a yottabyte object (it had a lot of internal redundancy).
- B-Tree on objects->stream and stream->extent for fast record lookup.
- That B-Tree can cache summaries of info that is modified at only the tail, like total record count
- B-Tree of sorted extents for disk->extent mapping.
- Keyed objects can be built from fixed-record objects plus some records serving as indexes.
- Documentation appends chapters and subsections, it does not renumber, so chapter references are stable. Which
  is the same protocol as keyed objects built on top of stable records. Updatable records, same thing.
- Appends routed client->FE->DN->SN->EN, then EN reaches back to FE to get the payload, EN completes append, and the
  return trip EN->SN->DN->FE->client handles creating/sealing extents/streams/objects.
- FE caches object/stream/extent/primary metadata so future appends can go straight to EN, or can tell DN/SN that
  previous stream/extent is already sealed.

### Placement
- Nested failure domains. Power, software deployments, network, rack should be nested not orthogonal.
- Placement obeys several independent rules, each choosing the coarsest failure domain with enough slack.
- Placement tracks disks, not just machines.
- Placement does binary search on a table of freespaces to choose a disk proportional to freespace.
- Long-lived staging areas on SSD for ingress, interleaves appends from many extents from same SN.
- Staging areas are also placed by a table, but proportional to IO capacity.
- Each SN has at most one staging area per disk and sends new appends to them round robin
- If SN cannot keep all its staging areas busy it uses fewer staging areas to keep all used ones busy enough
- Duplicated RS code, 2(4+2), for ingress staging areas.
- Final extent instances are contiguous.
- Erasure Coding groups final extents: 2(12+2) if availability wants 2-instances extents, otherwise LRC or Turbo.
- A useful measure of an EC codex is what probability of machine loss makes it lose as much data as 3-instance.
- Another useful measure of EC is recovering when a failure domain of 1/10th the cluster is down and there are
  ongoing losses and recovery network bandwidth is limited.
- EC is much cheaper if you repair a whole group at once.
- EC is also cheaper if you do cheap repairs before the safest expensive repairs.

### Metadata storage
- 7-member Raft rings for in-RAM metadata, with only 3 or 4 members holding metadata in RAM.
- Members of multiple Raft rings on each metadata machine (avoid stranding RAM or CPU).
- Automatic monitoring and rebalancing of Raft ring memberships
- Virtual directories (arbitrary prefix) allows bounded-fanout representation of user directory tree.
- Small objects have DN combine their data in common streams and extents.
- Big objects have dedicated streams.
- Small objects may have their DN metadata and directories on disk rather than RAM.
- Big objects guarantee their metadata (and B-Trees) stay in RAM.
- 4 replicas of data (or cheaper but greater strength erasure coding).
- Big clusters, up to 2^64 machines. Bounded fanout between layers, with each SN (metadata)
  talking to only some ENs (data), random sets except spread uniformly across failure domains.
- Key store in Raft ring, needs unlock key, can come up without unlock key and read auth code for unlock
  key, any client can send it the unlock key and it can recognize it is correct from the auth code.
- Raft modified to accept data loss if majority of members know they have lost data.

### Infrastructure
- Metadata in big growable arrays: block pool of 64KB chunks mapped to reserved virtual array memory.
- Linear hashing to index into those arrays without needing long locks to rewrite table (hash table also
  in such growable virtual arrays).
- Virtual array indexes can serve as public IDs for extents and streams and objects, but to allow shrinking,
  keep IDs above some point in a hash table and really map them to lower holes. IDs below the threshold map
  to actual virtual array slots.
- Logs are compressed and can be read by a tool remotely.
- Logs automatically produce histograms, which can be rolled up. Histograms are useful for finding both rare
  events and for finding which events are most common.
- SCNs (system change numbers) for all changes (maybe consistent reads and transactions in the future).
- Backwards compatibility by serialized representations having a leading OP enum, a new OP allows a new parser.
- Compressing message batches usually improves network enough to pay for the compression.
- Soft-deleted on all layers followed by hard delete. Each layer preserves soft delete for n days independently,
  but having them all start their timers at once allows the eventual hard delete to clean up everything immediately.
- Different typed integers for compressed, logical etc to catch callers passing in wrong arguments
- Multiple record formats: null-terminated, length-prefixed, newline-terminated, no-marker
- Binary uploads use no-marker record format, which is internally length-prefixed but invisible to upload/download
- Fixed-offset appends allow no duplicates, floating-offset appends can be very parallel but allow duplicates
- Do not move data: EN, SN have data age out rather than rebalancing, instead new data is sent elsewhere. DN metadata
  does get rebalanced.
- One path to every object is official, but shared directories are allowed (mapping to official paths).
  
## Progress

Implementation in progress. See [DESIGN.md](DESIGN.md) for the architecture. Github issues are
being used to track bugs I didn't want to address quite yet. For the standard 
20-million-object ObjectInfo/BatchObjectInfo benchmark, see [BENCHMARKS.md](BENCHMARKS.md).
On a single 16-core machine running all processes, batch empty object creation can do 710K/sec, 
object info can do 83K/sec, and batch object info can do 525K/sec. That's parallel throughput,
not serial. 1-byte object creation/seal is currently 10K/sec, 10KB incompressible objects 
are 5K/sec (50MB/sec logical), 1MB all-zero objects (very compressible) are 4K/sec (4GB/sec logical).
ObjectInfo by random logical offset or record number extent number in a yottabyte object was 
160K/sec (about 7ms latency end-to-end) (435K/sec in batches).

```sh
scripts/start-laws              # build debug, start every process in the roster
laws --to KS0 ping              # "KS0 is alive"
laws registry                   # what KS knows: identity -> machine, port
laws placement                  # which spreading rules this cluster can enforce
scripts/bench-laws --clients 8  # start release, measure ping, stop
scripts/stop-laws               # stop everything, either flavour

laws create /bob/notes --flavor keyed   # laws -> FE -> DN -> SN
laws object-info /bob/notes             # laws -> FE -> DN
laws log-histogram --to DN0           # what DN0 is mostly saying
laws log-histogram --path /saved/logs --log-name dn0  # no running cluster needed
laws log-grep "Raft" --path /saved/ks0-member0-0000000.zst
logs --dir run/DN0/logs --of dn0 grep "an error"   # or read the files directly
```

KS0 holds the only fixed address in a cluster. `start-laws` hands every other process a
port, the process announces it to KS, and everything else is found by name.

Everything sent is encrypted, and compressed, in whole batches rather than per message —
so a batch of small messages compresses even when nothing in it would on its own.
