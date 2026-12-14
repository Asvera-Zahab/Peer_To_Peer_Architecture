#ifndef FILE_TRANSFER_H
#define FILE_TRANSFER_H

#include <stdint.h>
#include <stddef.h>

#define TRANSFER_CHUNK_SIZE 16384
#define FRAGMENT_DATA_SIZE 1200
#define FRAGMENT_HEADER_SIZE 16

#define MAX_FRAGMENTS 14
#define MAX_ACTIVE_REASSEMBLIES 16

/* Initialize transfer state */
void file_transfer_init(void);

/* Calculate fragments needed for a chunk */
uint16_t file_transfer_fragment_count(size_t chunk_length);

/* Build one fragment payload */
int file_transfer_build_fragment(
    uint32_t file_id,
    uint32_t chunk_index,
    const unsigned char *chunk_data,
    size_t chunk_length,
    uint16_t fragment_index,
    unsigned char *output,
    size_t output_capacity
);

/*
 * Accept one incoming fragment.
 * Returns:
 *  1 = complete chunk reconstructed
 *  0 = more fragments needed or duplicate fragment
 * -1 = invalid fragment or no available assembly slot
 */
int file_transfer_accept_fragment(
    const unsigned char *payload,
    size_t payload_length,
    unsigned char *completed_chunk,
    size_t output_capacity,
    size_t *completed_length,
    uint32_t *file_id,
    uint32_t *chunk_index
);

/* Create a chunk request payload */
int file_transfer_build_request(
    uint32_t file_id,
    uint32_t chunk_index,
    unsigned char *output,
    size_t capacity
);

/* Decode a chunk request payload */
int file_transfer_decode_request(
    const unsigned char *payload,
    size_t length,
    uint32_t *file_id,
    uint32_t *chunk_index
);

/* Clear incomplete reassembly state */
void file_transfer_reset(void);

#endif