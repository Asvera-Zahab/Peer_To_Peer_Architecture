/* file_catalog.c*/
#include "file_catalog.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <inttypes.h>

static SharedFile files[MAX_FILES];
static int file_count = 0;

/* Generate a content-based 32-bit file ID using FNV-1a */
static uint32_t generate_file_id(const char* filepath)
{
    FILE* fp = fopen(filepath, "rb");

    if (fp == NULL)
        return 0;

    uint32_t hash = 2166136261u;
    unsigned char buffer[CHUNK_SIZE];

    size_t bytes;

    while ((bytes = fread(buffer, 1, sizeof(buffer), fp)) > 0) {
        for (size_t i = 0; i < bytes; i++) {
            hash ^= buffer[i];
            hash *= 16777619u;
        }
    }

    fclose(fp);

    return hash == 0 ? 1 : hash;
}

void file_catalog_init(void)
{
    memset(files, 0, sizeof(files));
    file_count = 0;
}

void file_catalog_cleanup(void)
{
    for (int i = 0; i < file_count; i++) {
        free(files[i].chunks);
        files[i].chunks = NULL;
    }

    memset(files, 0, sizeof(files));
    file_count = 0;
}

int file_catalog_add(const char* filepath, const char* author, uint32_t* file_id)
{
    if (filepath == NULL || author == NULL ||
        author[0] == '\0' || file_id == NULL)
        return -1;

    if (file_count >= MAX_FILES)
        return -1;

    struct stat file_stat;

    if (stat(filepath, &file_stat) != 0 ||
        !S_ISREG(file_stat.st_mode)) {
        return -1;
    }

    if (file_stat.st_size < 0)
        return -1;

    uint64_t size = (uint64_t)file_stat.st_size;

    uint64_t chunk_count =
        (size + CHUNK_SIZE - 1) / CHUNK_SIZE;

    if (chunk_count > MAX_CHUNKS_PER_FILE)
        return -1;

    uint32_t id = generate_file_id(filepath);

    if (id == 0)
        return -1;

    /* Prevent registering the same content twice */
    for (int i = 0; i < file_count; i++) {
        if (files[i].file_id == id) {
            *file_id = id;
            return 0;
        }
    }

    SharedFile* file = &files[file_count];

    memset(file, 0, sizeof(SharedFile));

    const char* filename = strrchr(filepath, '/');
    filename = filename ? filename + 1 : filepath;

    if (strlen(filename) > MAX_FILENAME ||
        strlen(filepath) >= MAX_FILEPATH) {
        return -1;
    }

    strncpy(file->filename, filename, MAX_FILENAME);
    file->filename[MAX_FILENAME] = '\0';

    strncpy(file->filepath, filepath, MAX_FILEPATH - 1);
    file->filepath[MAX_FILEPATH - 1] = '\0';

    strncpy(file->author, author, MAX_NAME_LENGTH);
    file->author[MAX_NAME_LENGTH] = '\0';

    file->file_id = id;
    file->file_size = size;
    file->total_chunks = (uint32_t)chunk_count;

    if (file->total_chunks > 0) {
        file->chunks = calloc(
            file->total_chunks,
            sizeof(ChunkInfo)
        );

        if (file->chunks == NULL)
            return -1;

        for (uint32_t i = 0; i < file->total_chunks; i++)
            file->chunks[i].chunk_index = i;
    }

    file_count++;

    *file_id = id;

    printf("[CATALOG] Registered: %s\n", file->filename);
    printf("[CATALOG] File ID: %u\n", file->file_id);
    printf("[CATALOG] Size: %" PRIu64 " bytes\n", file->file_size);
    printf("[CATALOG] Chunks: %u\n", file->total_chunks);

    return 0;
}

void file_catalog_show(void)
{
    printf("\n========== SHARED FILE CATALOG ==========\n");

    if (file_count == 0)
        printf("No files registered.\n");

    for (int i = 0; i < file_count; i++) {
        printf("\nName: %s\n", files[i].filename);
        printf("ID: %u\n", files[i].file_id);
        printf("Author: %s\n", files[i].author);
        printf("Size: %" PRIu64 " bytes\n", files[i].file_size);
        printf("Chunks: %u\n", files[i].total_chunks);
    }

    printf("=========================================\n");
}

const SharedFile* file_catalog_find(uint32_t file_id)
{
    for (int i = 0; i < file_count; i++) {
        if (files[i].file_id == file_id)
            return &files[i];
    }

    return NULL;
}

int file_catalog_assign_replica(
    uint32_t file_id,
    uint32_t chunk_index,
    uint32_t peer_id)
{
    if (peer_id == 0)
        return -1;

    for (int i = 0; i < file_count; i++) {
        SharedFile* file = &files[i];

        if (file->file_id != file_id)
            continue;

        if (chunk_index >= file->total_chunks)
            return -1;

        ChunkInfo* chunk = &file->chunks[chunk_index];

        for (int j = 0; j < chunk->replica_count; j++) {
            if (chunk->peer_ids[j] == peer_id)
                return 0;
        }

        if (chunk->replica_count >= MAX_REPLICAS)
            return -1;

        chunk->peer_ids[chunk->replica_count] = peer_id;
        chunk->replica_count++;

        return 0;
    }

    return -1;
}

int file_catalog_get_chunk(
    uint32_t file_id,
    uint32_t chunk_index,
    ChunkInfo* info)
{
    if (info == NULL)
        return -1;

    const SharedFile* file = file_catalog_find(file_id);

    if (file == NULL || chunk_index >= file->total_chunks)
        return -1;

    *info = file->chunks[chunk_index];

    return 0;
}

int file_catalog_read_chunk(
    uint32_t file_id,
    uint32_t chunk_index,
    unsigned char* buffer,
    size_t capacity,
    size_t* bytes_read)
{
    if (buffer == NULL || bytes_read == NULL)
        return -1;

    const SharedFile* file = file_catalog_find(file_id);

    if (file == NULL || chunk_index >= file->total_chunks)
        return -1;

    uint64_t offset = (uint64_t)chunk_index * CHUNK_SIZE;

    size_t required = CHUNK_SIZE;

    if (file->file_size - offset < CHUNK_SIZE)
        required = (size_t)(file->file_size - offset);

    if (capacity < required)
        return -1;

    FILE* fp = fopen(file->filepath, "rb");

    if (fp == NULL)
        return -1;

    if (fseek(fp, (long)offset, SEEK_SET) != 0) {
        fclose(fp);
        return -1;
    }

    size_t count = fread(buffer, 1, required, fp);

    fclose(fp);

    if (count != required)
        return -1;

    *bytes_read = count;

    return 0;
}

size_t file_catalog_count(void)
{
    return file_count;
}

const SharedFile *file_catalog_at(size_t index)
{
    if (index >= (size_t)file_count)
        return NULL;

    return &files[index];
}