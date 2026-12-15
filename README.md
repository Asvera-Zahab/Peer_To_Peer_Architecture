# UDP Peer-to-Peer Group Chat and File Sharing

A serverless, multi-party group communication application written in C on top of **UDP**. Every participant is both client and server. There is no central server and no central storage. The project provides:

- Peer discovery and membership (join, leave, crash detection)
- Group chat with per-sender ordering and no duplicates
- Private messaging between 2 peers
- TCP-like reliability built on UDP (ACKs, retransmission, duplicate detection, checksums)
- Distributed file storage: files are split into chunks, each chunk stored on at least two peers, and no peer holds a whole file
- Multi-source parallel download with automatic failover to another replica
- Join-time chunk takeover by new peers (rarest chunks first)

---

## Table of contents

1. [How it works](#how-it-works)
2. [Project layout](#project-layout)
3. [Build](#build)
4. [Run](#run)
5. [Commands](#commands)
6. [Walkthrough: share, download, kill a peer](#walkthrough-share-download-kill-a-peer)
7. [Running on several laptops](#running-on-several-laptops)
8. [Protocol summary](#protocol-summary)
9. [Configuration constants](#configuration-constants)
10. [Known limitations](#known-limitations)

---

## How it works

### Membership
A peer starts either alone (the first peer) or with the address of any existing peer (the *bootstrap*). It sends `JOIN`; the bootstrap replies with `PEER_LIST`, and the newcomer announces itself to every peer with `PEER_ANNOUNCE`. After joining, the bootstrap is no longer needed. Peers send `HEARTBEAT` every 2 seconds. A peer that stays silent beyond the timeout(6s) is marked offline (crash). A peer that quits sends `LEAVE`. Any valid packet from a peer also counts as proof that it is alive, so heavy file traffic does not cause false disconnects.

### Reliability over UDP
Every reliable packet carries a per-destination sequence number. The receiver replies with an `ACK`; the sender retransmits until acknowledged or the retry limit is reached. Receivers keep a window of recent sequence numbers to drop duplicates. Every packet carries a checksum, and corrupt packets are discarded. Congestion control is intentionally not implemented.

### Group chat
Each message is sent separately (and reliably) to every active peer, tagged with a per-destination chat sequence number. The receiver buffers out-of-order messages and delivers them in order, so messages from one sender appear in order and exactly once, even with packet loss.

### Distributed file storage
1. `/share FILEPATH` registers the file, and splits it into **16 KB chunks**.
2. Chunk `c` is assigned to peers `c % n` and `(c + 1) % n` (n = active peers including the sharer), so **every chunk has two replicas** and **no peer holds the whole file**. At least 4 peers must be active.
3. The sharer sends batched `CHUNK_ASSIGN` messages. Each assigned peer pulls its chunks from the sharer using the normal chunk-request path.
4. Peers advertise what they hold with `CHUNK_MAP` bitmaps. Once every chunk is confirmed on two peers, the sharer disables serving from the original file ("original source disabled"), so the file lives only in the group.

### Multi-source download
`/download ID` requests chunks in parallel (a window of several chunks in flight), spreading requests round-robin over all peers that advertise the chunk. A 16 KB chunk travels as up to 14 fragments of 1200 bytes and is reassembled at the receiver. After the last chunk, the file is rebuilt and saved.

### Fault tolerance
If a source stops answering or goes offline mid-download, its outstanding requests are re-issued to another peer holding a replica. Sources that time out repeatedly are blocked temporarily. The download aborts only after 30 seconds without any progress.

### Join-time takeover
When a new peer joins, it collects the file list and chunk maps from all peers. After a short delay it computes its share (about 2/n of the chunks), picks the **rarest** chunks first (fewest known holders, with a per-peer deterministic scatter for ties), and fetches them from the least-loaded holders. Existing peers keep their chunks, so some chunks end up with three replicas. Nothing is rebalanced or deleted.

---

## Project layout

```
.
├── src/
│   ├── main.c                  Entry point, sockets, threads, command loop
│   ├── protocol.c/.h           Packet header, encoding, checksum, send/validate
│   ├── reliability.c/.h        ACKs, retransmission, duplicate detection
│   ├── membership.c/.h         Discovery, peer list, heartbeats, chat/private chat send
│   ├── chat.c/.h               Per-sender ordered delivery of chat messages
│   ├── files.c/.h              File-sharing logic, commands, download, takeover
│   ├── file_catalog.c/.h       Files shared by this peer (ID, size, replicas)
│   ├── file_storage.c/.h       On-disk chunk store for this peer
│   └── file_transfer.c/.h      Chunk fragmentation and reassembly
|
├── shared_files/         Created at runtime: chunks/<peer name>/
├── downloads/            Created at runtime: downloads/<peer name>/
└── README.md
```

---

## Build

Requirements: Linux (or WSL), `gcc`, POSIX threads.

```bash
gcc -Wall -Wextra -O2 -pthread -o peer \
    src/main.c src/protocol.c src/membership.c src/reliability.c src/chat.c \
    src/files.c src/file_catalog.c src/file_storage.c src/file_transfer.c \
    src/sha256.c
```

Run all commands from the project root (the folder containing `src/`).

---

## Run

```
./peer <name> <port> [bootstrap_ip bootstrap_port]
```

- `name`: unique, at most 31 characters (used for chat, `/msg`, and storage folders)
- `port`: a free UDP port on this machine
- `bootstrap_ip bootstrap_port`: IP address and UDP port of any existing peer in the group (omit for the first peer; if omitted, the peer can connect later using /join IP PORT)

Example with five peers on one machine, each in its own terminal:

```bash
./peer alice 5001
./peer bob   5002 127.0.0.1 5001
./peer carol 5003 127.0.0.1 5001
./peer dave  5004 127.0.0.1 5001
./peer eve   5005 127.0.0.1 5001
```

Wait a few seconds, then type `/peers` in any terminal. Every peer should list all the others.

- Anything you type that is not one of the specific commands is sent as a chat message to the whole group.
- Names should be unique; chunk folders and `/msg` rely on them.
- All peers must run the same build.

---

## Commands

---

| Command | Description |
|---|---|
| `/help` | Show this peer's name, ID, port, IP addresses, and the command list |
| `/peers` | List active peers |
| `/join IP PORT` | Join the group through the given peer (also useful if a JOIN was lost) |
| `/msg NAME_OR_ID TEXT` | Send a private message to one peer |
| `/share FILEPATH` | Share a file with the group (needs at least 4 active peers) |
| `/files` | List local and remote files with IDs, authors, sizes, chunk counts, and sources |
| `/chunks FILE_ID [full]` | Show copies per chunk and chunks held per peer (`full` lists every chunk) |
| `/download FILE_ID` | Download a file from the group using file ID |
| `/quit` | Leave the group (sends `LEAVE`) |

Paths with spaces can be wrapped in double quotes: `/share "my folder/data.bin"`.

Note: Convert Windows file paths to WSL format before sharing (for example, C:\Users\Name\Downloads\file.pdf becomes /mnt/c/Users/Name/Downloads/file.pdf).

---

---

## Walkthrough: share, download, kill a peer

1. Create a test file of a few MB (any file of 2 MB or more works):
   ```bash
   head -c 20M /dev/urandom > big.bin
   ```
2. Start five peers as shown in [Run](#run) and confirm with `/peers`.
3. In alice's terminal: `/share big.bin`. Note the printed file ID.
4. Wait until other peers print `All assigned chunks received!` and alice prints `Original source disabled`.
5. Optionally run `/chunks <ID>` to see that each chunk has two copies and no peer holds 100%.
6. In eve's terminal: `/download <ID>`. A progress bar appears.
7. While it is running, kill another peer (for example bob): type `/quit` in bob's terminal, or run `kill -9 <pid>` from another terminal to simulate a crash.
8. Eve finishes the download from the remaining replicas and prints `[SUCCESS]`
9. Late joiner test: start `./peer frank 5006 127.0.0.1 5001`. After a few seconds it prints `[JOIN] Taking over N rarest chunks...`. Check `ls shared_files/chunks/frank | wc -l`.

---

## Running on several laptops

- All laptops must be on the same network, with no client isolation.
- Allow inbound **UDP ports** used by your peers (for example 5001 to 5010) in the firewall.
- Start the first peer, find its LAN IP (shown by `/help` or `ip addr`), and join from the others:
  ```bash
  ./peer bob 5001 <alice-LAN-IP> 5001
  ```
- Peer names must be unique across all laptops.
- **WSL2 users:** WSL sits behind NAT by default. On Windows 11, create `%UserProfile%\.wslconfig` containing
  ```
  [wsl2]
  networkingMode=mirrored
  ```
  then run `wsl --shutdown` in PowerShell and reopen WSL. Alternatively use a native Linux machine or a bridged VM.
- A peer's address is taken from the packet source IP, so peers on different machines are reachable by their real LAN IPs.
- Verify with `/peers` on every laptop before sharing files.

---

Notes:
- It needs named pipes, which do not work on the Windows drive in WSL (`/mnt/c/...`). Copy the project to the Linux filesystem (for example `~/p2p`) and run it there.
- Output of each peer goes to `logs/<name>.log`.
- It deletes `downloads/`, `logs/` and chunk storage before starting.

---

## Protocol summary

All multi-byte fields are in **network byte order (big-endian)**. The maximum UDP datagram used is 1472 bytes: a 20-byte header plus up to 1452 bytes of payload.

### Header (20 bytes)

| Offset | Size | Field | Notes |
|---|---|---|---|
| 0 | 1 | `version` | Currently `1` |
| 1 | 1 | `type` | Message type (below) |
| 2 | 2 | `flags` | Type-specific flags |
| 4 | 4 | `sender_id` | Random 32-bit peer ID |
| 8 | 4 | `seq_no` | Per-destination sequence number; `0` means not reliability-managed |
| 12 | 4 | `ack_no` | Sequence number being acknowledged (in `ACK` packets) |
| 16 | 2 | `length` | Payload length in bytes |
| 18 | 2 | `checksum` | 16-bit sum of all packet bytes, computed with this field set to 0 |

### Message types

| Value | Name | Purpose |
|---|---|---|
| 1 | `JOIN` | Join request; payload is the peer name |
| 2 | `PEER_LIST` | Known peers, text `id,name,ip,port;...` |
| 3 | `LEAVE` | Graceful departure |
| 4 | `HEARTBEAT` | Liveness signal |
| 5 | `CHAT` | Group or private message (reliable) |
| 6 | `ACK` | Acknowledges `ack_no` |
| 7 | `FILE_LIST` | File metadata, or a request for the list (flag bit 0) |
| 8 | `CHUNK_MAP` | Bitmap of chunks a peer holds |
| 9 | `CHUNK_ANNOUNCE` | Single-chunk announcement (still accepted) |
| 10 | `CHUNK_REQUEST` | Request one chunk |
| 11 | `CHUNK_DATA` | One fragment of a chunk |
| 12 | `PEER_ANNOUNCE` | Introduce one peer, text `id,name,ip,port` |
| 13 | `CHUNK_ASSIGN` | Tell a peer which chunks to store |

### Payload layouts (binary messages)

- **CHAT**: `chat_seq (4)` followed by the UTF-8 text. Flag bit 0 marks a private message.
- **FILE_LIST** (flag bit 0 clear): `file_id (4)`, `size_high (4)`, `size_low (4)`, `total_chunks (4)`, `name_len (1)`, `author_len (1)`, `name`, `author`, `sha256 (32)`. With flag bit 0 set the payload is empty and means "send me your file list".
- **CHUNK_MAP**: `file_id (4)`, `total_chunks (4)`, `start (4)`, `count (2)`, then `ceil(count/8)` bytes of bitmap (bit `i` of byte `i/8` is chunk `start + i`).
- **CHUNK_ASSIGN**: `file_id (4)` followed by N chunk indices (4 bytes each).
- **CHUNK_REQUEST**: `file_id (4)`, `chunk_index (4)`.
- **CHUNK_DATA**: `file_id (4)`, `chunk_index (4)`, `fragment_index (2)`, `total_fragments (2)`, `data_len (2)`, reserved (2), then up to 1200 bytes of data.

### Typical message sequences

- **Join:** `JOIN` to bootstrap, then `PEER_LIST` back, then `PEER_ANNOUNCE` to every peer, then `HEARTBEAT` exchange.
- **Chat:** `CHAT` (reliable) to each peer, then `ACK` back.
- **Share:** `FILE_LIST` + `CHUNK_MAP` to all, `CHUNK_ASSIGN` to chosen peers, then each assigned peer sends `CHUNK_REQUEST` and receives `CHUNK_DATA` fragments, then `CHUNK_MAP` updates.
- **Download:** `CHUNK_REQUEST` to several sources in parallel, `CHUNK_DATA` fragments back.
- **Leave:** `LEAVE` to all peers (or heartbeat timeout after a crash).

The file ID is a 32-bit FNV-1a hash of the file contents.

---

## Configuration constants

| Constant | File | Meaning |
|---|---|---|
| `MAX_PEERS` | `membership.h` | Maximum tracked peers (32) |
| `MAX_RETRIES`, `RETRANSMISSION_TIMEOUT_MS` | `reliability.h` | Retransmission policy |
| `MAX_PENDING_PACKETS`, `MAX_RECENT_SEQUENCES` | `reliability.h` | Unacked packet table size and duplicate window |
| `CHUNK_SIZE` | `file_catalog.h` | Chunk size (16384 bytes) |
| `MAX_REPLICAS` | `file_catalog.h` | Replicas per chunk (2) |
| `DOWNLOAD_WINDOW_SIZE` | `files.c` | Chunk requests in flight during a download |
| `CHUNK_REQUEST_TIMEOUT_MS`, `DOWNLOAD_STALL_TIMEOUT_MS` | `files.c` | Failover timing |
| `TAKEOVER_DELAY_MS`, `JOIN_SYNC_WINDOW_MS` | `files.c` | Join-time takeover timing |

On Wi-Fi, a smaller `DOWNLOAD_WINDOW_SIZE` (for example 4) and a larger `MAX_RETRIES` give more reliable transfers.

---

## Known limitations

- **No re-replication on departure.** When a peer leaves, its chunks drop to one replica until a new peer joins and takes over the rarest chunks.
- **No rebalancing on join.** New peers add copies; existing peers keep theirs.
- **No file integrity check.** The protocol relies on packet-level checksums during transmission and does not verify end-to-end file integrity after reassembly.
- **No congestion control** (allowed by the assignment) and no encryption.
- **Abrupt termination(Ctrl+C)** Pressing Ctrl+C may not exit a peer until Enter is pressed, and other peers will take up to the 6-second heartbeat timeout to detect the disconnect; use /quit for an immediate, graceful exit.

---
