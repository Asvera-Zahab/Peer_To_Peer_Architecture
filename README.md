# Peer-to-Peer Group Communication and File Sharing

## 1. Project Overview

This project implements a decentralized group communication application using UDP sockets in C. It allows multiple peers to communicate through group chat and share files without a central server or centralized storage.

**Main features:**

- Peer discovery and membership management.
- Group chat with reliable, ordered, duplicate-free message delivery.
- TCP-like reliability over UDP using acknowledgements and retransmissions.
- Distributed file storage using fixed-size chunks (16 KB).
- Chunk replication across multiple peers.
- Multi-source file downloads and source failover.

## 2. Architecture and Protocol

Each peer acts as both a sender and receiver. Peers communicate directly using UDP and maintain their own membership and file information.

The application is divided into modules:

| Module | Purpose |
|---|---|
| `main.c` | Application startup and packet reception |
| `protocol.c/h` | Packet structure, encoding, decoding, checksum |
| `membership.c/h` | Peer discovery and membership |
| `reliability.c/h` | ACKs, retransmissions, duplicate detection |
| `chat.c/h` | Group messaging |
| `files.c/h` | File-sharing operations |
| `file_catalog.c/h` | Shared-file metadata |
| `file_storage.c/h` | Local chunk storage |
| `file_transfer.c/h` | Chunk requests and transfers |
| `files_helper.c/h` | File distribution and supporting operations |

### Packet Format

Each UDP application packet contains a 20-byte header and a payload of up to 1452 bytes.

| Field | Size |
|---|---|
| Version | 1 byte |
| Type | 1 byte |
| Flags | 2 bytes |
| Sender ID | 4 bytes |
| Sequence Number | 4 bytes |
| ACK Number | 4 bytes |
| Payload Length | 2 bytes |
| Checksum | 2 bytes |

-> The protocol uses an additive checksum.

### Packet Types

The application-layer protocol defines 13 packet types. Each packet is identified by a unique numeric type value in the packet header.

| Message Type | Value | Description |
|---|---:|---|
| `JOIN` | 1 | Requests to join an existing peer group. |
| `PEER_LIST` | 2 | Exchanges information about known peers. |
| `LEAVE` | 3 | Notifies other peers when a participant leaves the group. |
| `HEARTBEAT` | 4 | Periodically checks peer availability and detects inactive peers. |
| `CHAT` | 5 | Carries group chat messages between peers. |
| `ACK` | 6 | Acknowledges received packets to support reliable delivery. |
| `FILE_LIST` | 7 | Exchanges metadata about shared files, including file names, IDs, sizes, and authors. |
| `CHUNK_MAP` | 8 | Communicates information about the chunks available at a peer. |
| `CHUNK_ANNOUNCE` | 9 | Announces newly stored chunks to other peers. |
| `CHUNK_REQUEST` | 10 | Requests a specific chunk of a shared file. |
| `CHUNK_DATA` | 11 | Transfers the requested file chunk to another peer. |
| `PEER_ANNOUNCE` | 12 | Announces peer information to other participants. |
| `CHUNK_ASSIGN` | 13 | Assigns file chunks to participating peers for distributed storage and replication. |

These message types collectively support peer discovery, membership management, group communication, reliable packet delivery, and distributed file sharing.


## 3. Requirements

- Linux or WSL Ubuntu.
- GCC compiler.
- POSIX threads support.
- UDP networking support.

## 4. Compilation

Open a terminal in the project root directory and compile using:

```bash
gcc src/main.c src/protocol.c src/membership.c src/reliability.c src/chat.c \
src/files.c src/file_catalog.c src/file_storage.c \
src/file_transfer.c -o peer -pthread -Wall -Wextra
```

If compilation succeeds, an executable named `peer` is generated.

## 5. Running the Application

Each peer runs in a separate terminal.

### Starting the first peer

```bash
./peer Alice 5001
```

### Starting additional peers

A new peer can join using the address and port of an existing peer:

```bash
./peer Bob 5002 127.0.0.1 5001
```

```bash
./peer John 5003 127.0.0.1 5001
```

```bash
./peer Ellie 5004 127.0.0.1 5001
```

For testing on different computers, replace `127.0.0.1` with the actual IP address of the existing peer.

## 6. Available Commands

| Command | Description |
|---|---|
| `/help` | Display available commands. |
| `/peers` | Display known peers and their status. |
| `/join IP PORT` | Connect to another peer. |
| `/share FILEPATH` | Share a local file with the group. |
| `/files` | Display available local and remote files. |
| `/download FILE_ID` | Download a shared file using its file ID. |
| `/quit` | Leave the application and shut down the peer. |

Use `/help` inside the application to display the supported commands and their syntax.

### Sharing a File

Use the `/share` command to add a file to the P2P network.

**Command format:**

```bash
/share "FILE_PATH"
```

**Important:** Use the Linux/WSL file path format, not the normal Windows path format.

For files stored on the Windows C: drive, use `/mnt/c/` followed by the rest of the path.

**Example:**

Windows file path:

```text
C:\Users\YourUsername\Downloads\test_file.pdf
```
Corresponding WSL file path:
```text
/mnt/c/Users/YourUsername/Downloads/test_file.pdf
```

Command to share the file:
```bash
/share "/mnt/c/Users/YourUsername/Downloads/Test_file.pdf"
```

Replace `YourUsername` with your Windows username and adjust the path according to where your file is stored.

The file must already exist and be accessible from WSL. The application registers the file and distributes its chunks among the active peers.

## 7. Basic Demonstration Flow

1. Compile the application.
2. Start four peers in separate terminals.
3. Verify membership using `/peers`.
4. Exchange chat messages between participants.
5. Use `/share` to announce files to the group.
6. Use `/files` to view shared files and their IDs.
7. Download a file using its file ID.
8. Verify the downloaded file.
9. Disconnect a peer during a download to observe source failover.

### Basic Flow Diagram

```mermaid
flowchart TD
    A([Compile application]) --> B[Start first peer]
    B --> C[Start additional peers]
    C --> D[Discover and join group]
    D --> E[Exchange peer information]
    E --> F[Group chat]
    F --> G[Share files]
    G --> H[Exchange file lists and chunk maps]
    H --> I[Request and distribute chunks]
    I --> J[Download from multiple peers]
    J --> K[Verify downloaded file]
    K --> L([End])
```

## 8. File Sharing Details

Files are divided into fixed-size chunks of 16 KB. Chunks are stored across different peers rather than requiring every peer to store the entire file.

Each file is identified using a 32-bit content-based ID generated with FNV-1a.

The system maintains chunk availability information and uses replicas to improve file availability. During downloads, if one source becomes unavailable, another available source can be used.

## 9. Notes

- Run each peer using a different UDP port.
- All peers must use the same protocol implementation.
- For local testing, peers can communicate through `127.0.0.1`.
- Keep the shared files available at their original paths on the peers that initially share them.