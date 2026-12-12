#include "files.h"

#include "file_catalog.h"
#include "file_storage.h"
#include "file_transfer.h"
#include "protocol.h"
#include "reliability.h"

#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <stddef.h>

int files_init(uint32_t peer_id)
{
    file_catalog_init();

    if (file_storage_init(peer_id) != 0) {
        printf("[FILES] Storage initialization failed.\n");
        file_catalog_cleanup();
        return -1;
    }

    file_transfer_init();

    printf("[FILES] File-sharing modules initialized.\n");

    return 0;
}


int files_handle_packet(
    const unsigned char* packet,
    size_t packet_length,
    const struct sockaddr_in* sender)
{
    if (packet == NULL || sender == NULL ||
        packet_length < HEADER_SIZE ||
        packet_length > MAX_PACKET_SIZE)
        return -1;

    PacketHeader header;

    if (!validate_packet((unsigned char*)packet,
        (int)packet_length,
        &header))
        return -1;

    const unsigned char* payload = packet + HEADER_SIZE;

    /* Handle an incoming chunk request */
    if (header.type == CHUNK_REQUEST) {

        uint32_t file_id;
        uint32_t chunk_index;

        if (file_transfer_decode_request(
            payload,
            header.length,
            &file_id,
            &chunk_index) != 0) {

            printf("[FILES] Invalid chunk request.\n");
            return -1;
        }

        unsigned char chunk[TRANSFER_CHUNK_SIZE];
        size_t chunk_length = 0;

        /*
         * First check whether this peer already
         * stores the requested chunk.
         */
        if (file_storage_load(
            file_id,
            chunk_index,
            chunk,
            sizeof(chunk),
            &chunk_length) != 0) {

            /*
             * If not stored separately, check whether
             * the chunk belongs to an original file.
             */
            if (file_catalog_read_chunk(
                file_id,
                chunk_index,
                chunk,
                sizeof(chunk),
                &chunk_length) != 0) {

                printf("[FILES] Requested chunk unavailable. "
                    "File ID: %u, Chunk: %u\n",
                    file_id, chunk_index);

                return -1;
            }
        }

        uint16_t fragment_count =
            file_transfer_fragment_count(chunk_length);

        if (fragment_count == 0) {
            printf("[FILES] Invalid chunk length.\n");
            return -1;
        }

        struct sockaddr_in destination = *sender;

        printf("[FILES] Sending file %u, chunk %u "
            "(%u fragments).\n",
            file_id, chunk_index, fragment_count);

        /* Send each fragment reliably */
        for (uint16_t i = 0; i < fragment_count; i++) {

            unsigned char fragment[
                FRAGMENT_HEADER_SIZE + FRAGMENT_DATA_SIZE
            ];

            int fragment_length =
                file_transfer_build_fragment(
                    file_id,
                    chunk_index,
                    chunk,
                    chunk_length,
                    i,
                    fragment,
                    sizeof(fragment)
                );

            if (fragment_length < 0) {
                printf("[FILES] Could not build fragment.\n");
                return -1;
            }

            if (reliability_send(
                &destination,
                CHUNK_DATA,
                0,
                fragment,
                (uint16_t)fragment_length) < 0) {

                printf("[FILES] Failed to send fragment %u.\n", i);
                return -1;
            }
        }

        return 1;
    }

    /* Handle incoming chunk data */
    if (header.type == CHUNK_DATA) {

        unsigned char completed_chunk[TRANSFER_CHUNK_SIZE];

        size_t completed_length = 0;

        uint32_t file_id;
        uint32_t chunk_index;

        int result = file_transfer_accept_fragment(
            payload,
            header.length,
            completed_chunk,
            sizeof(completed_chunk),
            &completed_length,
            &file_id,
            &chunk_index
        );

        if (result < 0) {
            printf("[FILES] Invalid chunk fragment.\n");
            return -1;
        }

        if (result == 0) {
            /* More fragments are still needed */
            return 1;
        }

        /* All fragments have arrived */
        if (file_storage_store(
            file_id,
            chunk_index,
            completed_chunk,
            completed_length) != 0) {

            printf("[FILES] Could not store completed chunk.\n");
            return -1;
        }

        printf("[FILES] Chunk received and stored. "
            "File ID: %u, Chunk: %u, Size: %zu bytes\n",
            file_id,
            chunk_index,
            completed_length);

        return 1;
    }

    /*
     * FILE_LIST, CHUNK_MAP and CHUNK_ANNOUNCE
     * will be implemented once their payload formats
     * are defined.
     */
    return 0;
}


int files_handle_command(const char* command)
{
    if (command == NULL)
        return 0;

    if (strncmp(command, "/share ", 7) == 0) {

        const char* filepath = command + 7;

        if (*filepath == '\0') {
            printf("Usage: /share FILEPATH\n");
            return 1;
        }

        uint32_t file_id;

        if (file_catalog_add(filepath, &file_id) != 0) {
            printf("[FILES] Could not register file.\n");
            return 1;
        }

        printf("[FILES] File registered locally. "
            "Network announcement is not implemented yet.\n");

        return 1;
    }

    if (strcmp(command, "/files") == 0) {
        file_catalog_show();
        return 1;
    }

    if (strncmp(command, "/download ", 10) == 0) {
        printf("[FILES] Download command integration is not "
            "implemented yet.\n");
        return 1;
    }

    return 0;
}


void files_cleanup(void)
{
    file_transfer_reset();
    file_catalog_cleanup();

    printf("[FILES] File-sharing modules cleaned up.\n");
}