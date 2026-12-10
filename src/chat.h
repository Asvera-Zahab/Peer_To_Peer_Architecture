#ifndef CHAT_H
#define CHAT_H

#include <stdint.h>

#include "protocol.h"

#define MAX_CHAT_PEERS 64
#define CHAT_BUFFER_SIZE 256

/* Allocate a sequence number for each destination peer */
uint32_t chat_get_next_sequence(uint32_t peer_id);

/* Process and display an incoming chat message in sender order */
void chat_handle_message(uint32_t sender_id,
                         uint32_t seq_no,
                         const char *sender_name,
                         const char *message);

/* Reset chat ordering state */
void chat_init(void);

#endif
