/* file_catalog.h */
#ifndef FILE_CATALOG_H
#define FILE_CATALOG_H

#include <stdint.h>
#include <stddef.h>
#include "membership.h"

#define MAX_FILES 32
#define MAX_FILENAME 255
#define MAX_FILEPATH 1024

#define CHUNK_SIZE 16384
#define MAX_CHUNKS_PER_FILE 100000
#define MAX_REPLICAS 2

typedef struct {
    uint32_t chunk_index;
    uint32_t peer_ids[MAX_REPLICAS];
    int replica_count;
} ChunkInfo;

typedef struct {
    uint32_t file_id;
    char filename[MAX_FILENAME + 1];
    char author[MAX_NAME_LENGTH + 1];
    char filepath[MAX_FILEPATH];

    uint64_t file_size;
    uint32_t total_chunks;

    ChunkInfo* chunks;
} SharedFile;

/* Initialize and clean up the catalog */
void file_catalog_init(void);
void file_catalog_cleanup(void);

/* Register a file and return its generated ID */
int file_catalog_add(
    const char *filepath,
    const char *author,
    uint32_t *file_id
);

/* Display all registered files */
void file_catalog_show(void);

/* Find a file by its ID */
const SharedFile* file_catalog_find(uint32_t file_id);

/* Assign a replica of a chunk to a peer */
int file_catalog_assign_replica(
    uint32_t file_id,
    uint32_t chunk_index,
    uint32_t peer_id
);

/* Retrieve information about a chunk */
int file_catalog_get_chunk(
    uint32_t file_id,
    uint32_t chunk_index,
    ChunkInfo* info
);

/* Read a logical chunk from the original file */
int file_catalog_read_chunk(
    uint32_t file_id,
    uint32_t chunk_index,
    unsigned char* buffer,
    size_t capacity,
    size_t* bytes_read
);

size_t file_catalog_count(void);
const SharedFile *file_catalog_at(size_t index);

#endif
