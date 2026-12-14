#include "file_transfer.h"

#include <string.h>
#include <arpa/inet.h>
#include <time.h>

typedef struct {
    int active;

    uint32_t file_id;
    uint32_t chunk_index;

    uint16_t total_fragments;
    uint16_t received_count;

    uint16_t fragment_lengths[MAX_FRAGMENTS];
    unsigned char received[MAX_FRAGMENTS];

    unsigned char data[TRANSFER_CHUNK_SIZE];
    long long last_update_ms;
} ChunkAssembly;

static ChunkAssembly assemblies[MAX_ACTIVE_REASSEMBLIES];

/* Read and write integers without relying on struct padding */
static void write_u32(unsigned char *p, uint32_t value)
{
    value = htonl(value);
    memcpy(p, &value, sizeof(value));
}

static uint32_t read_u32(const unsigned char *p)
{
    uint32_t value;
    memcpy(&value, p, sizeof(value));
    return ntohl(value);
}

static void write_u16(unsigned char *p, uint16_t value)
{
    value = htons(value);
    memcpy(p, &value, sizeof(value));
}

static uint16_t read_u16(const unsigned char *p)
{
    uint16_t value;
    memcpy(&value, p, sizeof(value));
    return ntohs(value);
}

void file_transfer_init(void)
{
    memset(assemblies, 0, sizeof(assemblies));
}

uint16_t file_transfer_fragment_count(size_t chunk_length)
{
    if (chunk_length == 0 ||
        chunk_length > TRANSFER_CHUNK_SIZE)
        return 0;

    return (uint16_t)(
        (chunk_length + FRAGMENT_DATA_SIZE - 1) /
        FRAGMENT_DATA_SIZE
    );
}

int file_transfer_build_fragment(
    uint32_t file_id,
    uint32_t chunk_index,
    const unsigned char *chunk_data,
    size_t chunk_length,
    uint16_t fragment_index,
    unsigned char *output,
    size_t output_capacity)
{
    if (chunk_data == NULL || output == NULL)
        return -1;

    uint16_t total = file_transfer_fragment_count(chunk_length);

    if (total == 0 || fragment_index >= total)
        return -1;

    size_t offset = (size_t)fragment_index * FRAGMENT_DATA_SIZE;

    size_t data_length = chunk_length - offset;

    if (data_length > FRAGMENT_DATA_SIZE)
        data_length = FRAGMENT_DATA_SIZE;

    size_t payload_length = FRAGMENT_HEADER_SIZE + data_length;

    if (output_capacity < payload_length)
        return -1;

    /* Fragment header */
    write_u32(output, file_id);
    write_u32(output + 4, chunk_index);
    write_u16(output + 8, fragment_index);
    write_u16(output + 10, total);
    write_u16(output + 12, (uint16_t)data_length);
    write_u16(output + 14, 0);

    /* Fragment data */
    memcpy(output + FRAGMENT_HEADER_SIZE,
           chunk_data + offset,
           data_length);

    return (int)payload_length;
}

int file_transfer_accept_fragment(
    const unsigned char *payload,
    size_t payload_length,
    unsigned char *completed_chunk,
    size_t output_capacity,
    size_t *completed_length,
    uint32_t *file_id,
    uint32_t *chunk_index)
{
    if (payload == NULL || completed_chunk == NULL ||
        completed_length == NULL || file_id == NULL ||
        chunk_index == NULL)
        return -1;

    if (payload_length < FRAGMENT_HEADER_SIZE)
        return -1;

    uint32_t received_file_id = read_u32(payload);
    uint32_t received_chunk_index = read_u32(payload + 4);

    uint16_t fragment_index = read_u16(payload + 8);
    uint16_t total = read_u16(payload + 10);
    uint16_t data_length = read_u16(payload + 12);

    if (received_file_id == 0 ||
        total == 0 || total > MAX_FRAGMENTS ||
        fragment_index >= total)
        return -1;

    if (data_length == 0 || data_length > FRAGMENT_DATA_SIZE)
        return -1;

    if (payload_length != (size_t)FRAGMENT_HEADER_SIZE + (size_t)data_length)
        return -1;

    /* Every non-final fragment must contain 1200 bytes */
    if (fragment_index < total - 1 &&
        data_length != FRAGMENT_DATA_SIZE)
        return -1;

    size_t offset = (size_t)fragment_index * FRAGMENT_DATA_SIZE;

    if (offset + data_length > TRANSFER_CHUNK_SIZE)
        return -1;

    ChunkAssembly *assembly = NULL;
    ChunkAssembly *free_slot = NULL;

    for (int i = 0; i < MAX_ACTIVE_REASSEMBLIES; i++) {

        if (assemblies[i].active &&
            assemblies[i].file_id == received_file_id &&
            assemblies[i].chunk_index == received_chunk_index) {

            assembly = &assemblies[i];
            break;
        }

        if (!assemblies[i].active && free_slot == NULL)
            free_slot = &assemblies[i];
    }

    /* Create an assembly record if this is a new chunk */
        if (assembly == NULL) {

        if (free_slot == NULL) {
            /* Evict the stalest partial chunk instead of failing forever. */
            free_slot = &assemblies[0];
            for (int i = 1; i < MAX_ACTIVE_REASSEMBLIES; i++)
                if (assemblies[i].last_update_ms < free_slot->last_update_ms)
                    free_slot = &assemblies[i];
        }

        assembly = free_slot;
        memset(assembly, 0, sizeof(ChunkAssembly));

        assembly->active = 1;
        assembly->file_id = received_file_id;
        assembly->chunk_index = received_chunk_index;
        assembly->total_fragments = total;
    }

    {
        struct timespec ts;
        clock_gettime(CLOCK_MONOTONIC, &ts);
        assembly->last_update_ms =
            (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
    }

    if (assembly->total_fragments != total)
        return -1;

    /* Ignore duplicate fragments */
    if (assembly->received[fragment_index])
        return 0;

    memcpy(assembly->data + offset,
           payload + FRAGMENT_HEADER_SIZE,
           data_length);

    assembly->received[fragment_index] = 1;
    assembly->fragment_lengths[fragment_index] = data_length;
    assembly->received_count++;

    if (assembly->received_count != total)
        return 0;

    size_t final_length =
        (size_t)(total - 1) * FRAGMENT_DATA_SIZE +
        assembly->fragment_lengths[total - 1];

    if (final_length > TRANSFER_CHUNK_SIZE ||
        output_capacity < final_length) {
        return -1;
    }

    memcpy(completed_chunk, assembly->data, final_length);

    *completed_length = final_length;
    *file_id = assembly->file_id;
    *chunk_index = assembly->chunk_index;

    /* Release this assembly slot */
    memset(assembly, 0, sizeof(ChunkAssembly));

    return 1;
}

int file_transfer_build_request(
    uint32_t file_id,
    uint32_t chunk_index,
    unsigned char *output,
    size_t capacity)
{
    if (output == NULL || capacity < 8 || file_id == 0)
        return -1;

    write_u32(output, file_id);
    write_u32(output + 4, chunk_index);

    return 8;
}

int file_transfer_decode_request(
    const unsigned char *payload,
    size_t length,
    uint32_t *file_id,
    uint32_t *chunk_index)
{
    if (payload == NULL || file_id == NULL ||
        chunk_index == NULL || length != 8)
        return -1;

    *file_id = read_u32(payload);
    *chunk_index = read_u32(payload + 4);

    return *file_id == 0 ? -1 : 0;
}

void file_transfer_reset(void)
{
    memset(assemblies, 0, sizeof(assemblies));
}