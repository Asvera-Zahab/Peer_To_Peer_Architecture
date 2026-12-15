# Protocol Specification (Updated Version)

## 1. Packet Structure

Every packet consists of a **20-byte header** followed by a payload.

- Maximum packet size: **1472 bytes**
- Header size: **20 bytes**
- Maximum payload size: **1452 bytes**
- Byte order: All multi-byte header fields are encoded in **big-endian (network byte order)**.

The maximum packet size is based on the Ethernet MTU of 1500 bytes, minus the 20-byte IPv4 header and 8-byte UDP header.

## 2. Packet Header (20 Bytes)

| Field | Size | Description |
|---|---:|---|
| Version | 1 byte | Protocol version. Currently always `1`. |
| Type | 1 byte | Identifies the message type. |
| Flags | 2 bytes | Packet control flags. |
| Sender ID | 4 bytes | Unique identifier of the sending peer. |
| Sequence Number | 4 bytes | Sequence number associated with the packet. |
| ACK Number | 4 bytes | Sequence number being acknowledged. |
| Length | 2 bytes | Payload length in bytes. |
| Checksum | 2 bytes | Additive checksum of the complete packet, using the lowest 16 bits. |

### 2.1 Flags

The 16-bit Flags field supports the following bits:

| Bit | Meaning |
|---|---|
| Bit 0 | ACK required |
| Bit 1 | Retransmission |
| Bit 2 | Reply |

The remaining bits are currently unused.

### 2.2 Checksum

The implementation uses a **16-bit additive checksum**, not CRC32.

1. The header is initially encoded with the checksum field set to zero.
2. The payload is copied into the packet.
3. All packet bytes, including the header and payload, are added together.
4. The lowest 16 bits of the sum are stored in the checksum field.
5. The receiver temporarily clears the checksum field and recalculates the checksum.
6. If the calculated checksum does not match the received checksum, the packet is rejected.

Packets with an incorrect protocol version, invalid packet length, or incorrect checksum are rejected.

## 3. Message Types

| Type | Name | Description |
|---:|---|---|
| 1 | JOIN | Requests to join the peer group. Contains the listening port and peer name. |
| 2 | PEER_LIST | Provides information about known peers, including their IDs, IP addresses, and ports. |
| 3 | LEAVE | Notifies other peers that a peer is leaving the group. |
| 4 | HEARTBEAT | Periodic message used to indicate that a peer is still active. |
| 5 | CHAT | Carries a chat message. Uses reliable delivery and acknowledgment. |
| 6 | ACK | Acknowledgment packet. The acknowledged sequence number is stored in the header's ACK Number field. |
| 7 | FILE_LIST | Requests or provides shared-file information, including file ID, size, number of chunks, and filename. |
| 8 | CHUNK_MAP | Requests or communicates information about which chunks of a file a peer holds. |
| 9 | CHUNK_ANNOUNCE | Announces the available chunk ranges for a file. |
| 10 | CHUNK_REQUEST | Requests a specific chunk of a file using its file ID and chunk index. |
| 11 | CHUNK_DATA | Transfers chunk data, including the file ID, chunk index, and binary chunk data. |
| 12 | PEER_ANNOUNCE | Announces a peer's presence and information to other peers. |
| 13 | CHUNK_ASSIGN | Assigns chunks to peers for file distribution. |

### 3.1 Payload Information

The payload format depends on the message type.

- **JOIN:** Listening port and peer name.
- **PEER_LIST:** List of known peers, including peer ID, IP address, and port.
- **LEAVE:** Empty payload.
- **HEARTBEAT:** Empty payload.
- **CHAT:** Text message.
- **ACK:** Empty payload. The acknowledgment number is carried in the header.
- **FILE_LIST:** Empty payload for a request; file metadata for a response.
- **CHUNK_MAP:** File ID and chunk availability information.
- **CHUNK_ANNOUNCE:** File ID and available chunk ranges.
- **CHUNK_REQUEST:** File ID and requested chunk index.
- **CHUNK_DATA:** File ID, chunk index, fragment information, and binary chunk data.
- **PEER_ANNOUNCE:** Peer information announcement.
- **CHUNK_ASSIGN:** Chunk assignment information for distribution.

The exact field encoding and payload layouts are defined by the corresponding packet-handling functions in the source code.

## 4. Reliability and Message Ordering

### 4.1 Acknowledgments

Packets that require reliable delivery are marked using **Flag Bit 0**.

The receiver sends an ACK containing the sequence number of the received packet in the ACK Number field.

### 4.2 Retransmission

- The sender waits **500 milliseconds** for an acknowledgment.
- If no ACK is received, the packet is retransmitted.
- A maximum of **5 retransmission attempts** is allowed.
- If acknowledgments are still not received, the destination peer is treated as unreachable by the reliability mechanism.

### 4.3 Chat Ordering

Chat messages are delivered in sequence order for each sender.

- A sequence number lower than the expected number indicates a duplicate. The message is ignored but acknowledged.
- A sequence number equal to the expected number is delivered.
- A sequence number higher than expected is buffered until the missing messages arrive.

This provides ordered, duplicate-free chat delivery, assuming missing messages can eventually be recovered.

## 5. Expected Message Sequences

The following sequences describe the main communication operations supported by the protocol.

| Operation | Message Sequence |
|---|---|
| Peer Joining | `JOIN → PEER_LIST → PEER_ANNOUNCE → HEARTBEAT` |
| File Synchronization | `FILE_LIST → CHUNK_MAP → CHUNK_ANNOUNCE` |
| Group Chat | `CHAT → ACK` |
| Private Messaging | `CHAT (private) → ACK` |
| File Sharing | `FILE_LIST → CHUNK_MAP → CHUNK_ASSIGN → CHUNK_REQUEST → CHUNK_DATA` |
| File Download | `CHUNK_REQUEST → CHUNK_DATA` |
| Heartbeat | `HEARTBEAT` (periodically exchanged between peers) |
| Peer Leaving | `LEAVE → Membership Update` |
| Failure Detection | Missing heartbeats for more than 6 seconds → Peer marked inactive |
| Reliable Delivery | `Reliable Packet → ACK`; if no ACK arrives, retransmission occurs. |
| Join-Time Takeover | `FILE_LIST → CHUNK_MAP → CHUNK_REQUEST → CHUNK_DATA` |

File downloads can request chunks from multiple peers in parallel. If a source becomes unavailable, another peer holding the required chunk can be selected.

## 6. Default Configuration

| Parameter | Value |
|---|---:|
| Protocol version | 1 |
| Maximum packet size | 1472 bytes |
| Header size | 20 bytes |
| Maximum payload size | 1452 bytes |
| Chunk size | 16 KB (16,384 bytes) |
| Download request window | 8 |
| ACK timeout | 500 ms |
| Maximum retransmission attempts | 5 |
| Heartbeat interval | 2 seconds |
| Peer timeout | 6 seconds |
| Minimum chunk replication | 2 peers |

## 7. Implementation Notes

- Communication uses UDP sockets.
- Header fields use big-endian byte order.
- Payloads can contain text or binary data.
- `send_packet_ex()` supports custom sequence numbers, acknowledgment numbers, flags, and binary payloads.
- `send_packet()` supports text-based payloads.
- `validate_packet()` checks packet boundaries, protocol version, payload length, and checksum.
- File downloads support parallel chunk requests and source failover.
