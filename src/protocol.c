#include <stdio.h>
#include <string.h>
#include <arpa/inet.h>
#include "protocol.h"

void encode_header(PacketHeader *h, unsigned char *buffer)
{
    buffer[0] = h->version;
    buffer[1] = h->type;

    uint16_t flags = htons(h->flags);
    memcpy(buffer + 2, &flags, 2);

    uint32_t sender = htonl(h->sender_id);
    memcpy(buffer + 4, &sender, 4);

    uint32_t seq = htonl(h->seq_no);
    memcpy(buffer + 8, &seq, 4);

    uint32_t ack = htonl(h->ack_no);
    memcpy(buffer + 12, &ack, 4);

    uint16_t length = htons(h->length);
    memcpy(buffer + 16, &length, 2);

    uint16_t checksum = htons(h->checksum);
    memcpy(buffer + 18, &checksum, 2);
}

void decode_header(unsigned char *buffer, PacketHeader *h)
{
    h->version = buffer[0];
    h->type = buffer[1];

    uint16_t temp16;
    uint32_t temp32;

    memcpy(&temp16, buffer + 2, 2);
    h->flags = ntohs(temp16);

    memcpy(&temp32, buffer + 4, 4);
    h->sender_id = ntohl(temp32);

    memcpy(&temp32, buffer + 8, 4);
    h->seq_no = ntohl(temp32);

    memcpy(&temp32, buffer + 12, 4);
    h->ack_no = ntohl(temp32);

    memcpy(&temp16, buffer + 16, 2);
    h->length = ntohs(temp16);

    memcpy(&temp16, buffer + 18, 2);
    h->checksum = ntohs(temp16);
}

uint16_t calculate_checksum(unsigned char *data, int length)
{
    uint32_t sum = 0;

    for(int i = 0; i < length; i++)
        sum += data[i];

    return (uint16_t)(sum & 0xFFFF);
}


/* Send a packet with custom sequence number, ACK number and payload length. */
int send_packet_ex(int sockfd,
                   struct sockaddr_in *destination,
                   uint8_t type,
                   uint32_t sender_id,
                   uint32_t seq_no,
                   uint32_t ack_no,
                   uint16_t flags,
                   const void *payload,
                   uint16_t payload_length)
{
    unsigned char packet[MAX_PACKET_SIZE];

    if (destination == NULL)
        return -1;

    if (payload_length > MAX_PAYLOAD)
        return -1;

    if (payload_length > 0 && payload == NULL)
        return -1;

    PacketHeader header = {
        .version = VERSION,
        .type = type,
        .flags = flags,
        .sender_id = sender_id,
        .seq_no = seq_no,
        .ack_no = ack_no,
        .length = payload_length,
        .checksum = 0
    };

    /* Encode header with checksum initially set to zero. */
    encode_header(&header, packet);

    /* Copy payload as raw bytes. */
    if (payload_length > 0)
    {
        memcpy(packet + HEADER_SIZE, payload, payload_length);
    }

    /* Calculate checksum over header and payload. */
    header.checksum = calculate_checksum(
        packet, HEADER_SIZE + payload_length
    );

    /* Encode header again with calculated checksum. */
    encode_header(&header, packet);

    return sendto(sockfd,
                  packet,
                  HEADER_SIZE + payload_length,
                  0,
                  (struct sockaddr *)destination,
                  sizeof(*destination));
}



/* Backward-compatible function for existing text-based code. */
int send_packet(int sockfd,
                struct sockaddr_in *destination,
                uint8_t type,
                uint32_t sender_id,
                const char *payload)
{
    uint16_t payload_length = 0;

    if (payload != NULL)
    {
        size_t length = strlen(payload);

        if (length > MAX_PAYLOAD)
            return -1;

        payload_length = (uint16_t)length;
    }

    return send_packet_ex(sockfd, destination,
                          type, sender_id,
                          0, 0, 0,
                          payload, payload_length);
}

int validate_packet(unsigned char *packet, int packet_length,
                    PacketHeader *header) {
    if (packet == NULL || header == NULL)
        return 0;
    
    if (packet_length < HEADER_SIZE || packet_length > MAX_PACKET_SIZE)
        return 0;

    decode_header(packet, header);

    if (header->version != VERSION)
        return 0;

    if (header->length != packet_length - HEADER_SIZE)
        return 0;

    uint16_t received_checksum = header->checksum;
    unsigned char temp[MAX_PACKET_SIZE];
    memcpy(temp, packet, packet_length);
    
    temp[18] = 0;
    temp[19] = 0;

    uint16_t calculated = calculate_checksum(temp, packet_length);

    if (received_checksum != calculated)
        return 0;

    return 1;
}