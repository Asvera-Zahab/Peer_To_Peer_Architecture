/*file_storage.h */
#ifndef FILE_STORAGE_H
#define FILE_STORAGE_H

#include <stdint.h>
#include <stddef.h>

#define STORAGE_CHUNK_SIZE 4096
#define STORAGE_PATH_SIZE 1024

typedef struct {
    uint32_t file_id;
    uint32_t chunk_index;
} StoredChunk;

/* Initialize storage for this peer */
int file_storage_init(uint32_t peer_id);

/* Save a received chunk */
int file_storage_store(
    uint32_t file_id,
    uint32_t chunk_index,
    const unsigned char* data,
    size_t length
);

/* Load a stored chunk */
int file_storage_load(
    uint32_t file_id,
    uint32_t chunk_index,
    unsigned char* buffer,
    size_t capacity,
    size_t* bytes_read
);

/* Check whether a chunk exists locally */
int file_storage_has(
    uint32_t file_id,
    uint32_t chunk_index
);

/* Delete a stored chunk */
int file_storage_delete(
    uint32_t file_id,
    uint32_t chunk_index
);

/* List locally stored chunks */
size_t file_storage_list(
    StoredChunk* output,
    size_t capacity
);

#endif#pragma once
