#ifndef FILES_H
#define FILES_H

#include <stdint.h>
#include <stddef.h>
#include <netinet/in.h>

/* Initialize file-sharing modules */
int files_init(uint32_t peer_id);

/* Handle incoming file-sharing packets */
int files_handle_packet(
    const unsigned char *packet,
    size_t packet_length,
    const struct sockaddr_in *sender
);

/* Handle file-sharing commands */
int files_handle_command(const char *command);

/* Clean up file-sharing modules */
void files_cleanup(void);

#endif