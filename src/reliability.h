#ifndef RELIABILITY_H
#define RELIABILITY_H

#include "protocol.h"
#include <stdint.h>
#include <netinet/in.h>

#define MAX_PENDING_PACKETS 2048
#define MAX_TRACKED_PEERS 64
#define MAX_RECENT_SEQUENCES 512

#define MAX_RETRIES 5
#define RETRANSMISSION_TIMEOUT_MS 500

void reliability_init(int socket_fd, uint32_t local_id);

/* Send a reliable packet to one peer */
int reliability_send(struct sockaddr_in *destination,
                     uint8_t type,
                     uint16_t flags,
                     const void *payload,
                     uint16_t payload_length);

/* Process an incoming ACK */
void reliability_handle_ack(const PacketHeader *header,
                            const struct sockaddr_in *source);

/* Acknowledge incoming reliable data and detect duplicates.
   Returns 1 for a new packet and 0 for a duplicate. */
int reliability_handle_data(const PacketHeader *header,
                            const struct sockaddr_in *source);

/* Check for packets that need retransmission */
void reliability_check_timeouts(void);

#endif
