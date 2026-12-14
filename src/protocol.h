#ifndef PROTOCOL_H
#define PROTOCOL_H

#include <stdint.h>
#include <netinet/in.h>

#define VERSION 1
#define MAX_PACKET_SIZE 1472   //(1500(Ethernet MTU)-20(IP Header)-8(UDP Header))
#define HEADER_SIZE 20
#define MAX_PAYLOAD (MAX_PACKET_SIZE - HEADER_SIZE)   //1452 Bytes

#define JOIN 1
#define PEER_LIST 2
#define LEAVE 3
#define HEARTBEAT 4
#define CHAT 5
#define ACK 6
#define FILE_LIST 7
#define CHUNK_MAP 8
#define CHUNK_ANNOUNCE 9
#define CHUNK_REQUEST 10
#define CHUNK_DATA 11
#define PEER_ANNOUNCE 12
#define CHUNK_ASSIGN 13

typedef struct
{
    uint8_t version;
    uint8_t type;
    uint16_t flags;

    uint32_t sender_id;
    uint32_t seq_no;
    uint32_t ack_no;

    uint16_t length;
    uint16_t checksum;

} PacketHeader;

void encode_header(PacketHeader *header, unsigned char *buffer);

void decode_header(unsigned char *buffer, PacketHeader *header);

uint16_t calculate_checksum(unsigned char *data, int length);

/* New function: send a packet with custom sequence and ACK numbers.
   Payload can contain text or binary data. */
int send_packet_ex(int sockfd,
                   struct sockaddr_in *destination,
                   uint8_t type,
                   uint32_t sender_id,
                   uint32_t seq_no,
                   uint32_t ack_no,
                   uint16_t flags,
                   const void *payload,
                   uint16_t payload_length);
                   
int send_packet(int sockfd, struct sockaddr_in *destination,
                uint8_t type, uint32_t sender_id,
                const char *payload);

int validate_packet(unsigned char *packet, int packet_length,
                    PacketHeader *header);
#endif