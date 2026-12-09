/* test_catalog.h */

#include "../src/file_catalog.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>

/* Test one file regardless of its size */
int test_catalog_file(const char* path)
{
    uint32_t file_id;

    FILE* original = fopen(path, "rb");

    if (original == NULL) {
        printf("[FAIL] Could not open %s\n", path);
        return 1;
    }

    /* Get original file size */
    fseek(original, 0, SEEK_END);
    long file_size = ftell(original);
    rewind(original);

    if (file_size <= 0) {
        printf("[FAIL] Invalid or empty file: %s\n", path);
        fclose(original);
        return 1;
    }

    /* Register file */
    if (file_catalog_add(path, &file_id) != 0) {
        printf("[FAIL] Could not register %s\n", path);
        fclose(original);
        return 1;
    }

    const SharedFile* file = file_catalog_find(file_id);

    if (file == NULL) {
        printf("[FAIL] File not found in catalog.\n");
        fclose(original);
        return 1;
    }

    /* Calculate expected number of chunks */
    uint32_t expected_chunks =
        ((uint64_t)file_size + CHUNK_SIZE - 1) / CHUNK_SIZE;

    if (file->file_size != (uint64_t)file_size ||
        file->total_chunks != expected_chunks) {

        printf("[FAIL] Incorrect metadata for %s\n", path);
        fclose(original);
        return 1;
    }

    /* Read and compare every chunk */
    unsigned char buffer[CHUNK_SIZE];
    unsigned char expected[CHUNK_SIZE];

    for (uint32_t i = 0; i < expected_chunks; i++) {

        uint64_t offset = (uint64_t)i * CHUNK_SIZE;
        uint64_t remaining = (uint64_t)file_size - offset;

        size_t expected_size =
            remaining < CHUNK_SIZE ?
            (size_t)remaining : CHUNK_SIZE;

        /* Read expected bytes from original file */
        fseek(original, (long)offset, SEEK_SET);

        if (fread(expected, 1, expected_size, original)
            != expected_size) {

            printf("[FAIL] Could not read original chunk %u\n", i);
            fclose(original);
            return 1;
        }

        size_t bytes_read = 0;

        /* Read chunk through catalog */
        if (file_catalog_read_chunk(
            file_id, i, buffer,
            sizeof(buffer), &bytes_read) != 0) {

            printf("[FAIL] Could not read catalog chunk %u\n", i);
            fclose(original);
            return 1;
        }

        /* Check chunk size and contents */
        if (bytes_read != expected_size ||
            memcmp(buffer, expected, expected_size) != 0) {

            printf("[FAIL] Chunk %u is incorrect.\n", i);
            fclose(original);
            return 1;
        }
    }

    printf("[PASS] %s | Size: %ld bytes | Chunks: %u\n",
        path, file_size, expected_chunks);

    fclose(original);
    return 0;
}

int main(void)
{
    file_catalog_init();

    printf("\n========== CATALOG TEST ==========\n");

    /* Test multiple files with different sizes */
    const char* files[] = {
        "shared_files/originals/file_1.bin",
        "shared_files/originals/file_2.bin",
        "shared_files/originals/file_3.bin",
        "shared_files/originals/file_4.bin"
    };

    int total_files = sizeof(files) / sizeof(files[0]);

    for (int i = 0; i < total_files; i++) {

        if (test_catalog_file(files[i]) != 0) {
            file_catalog_cleanup();
            return 1;
        }
    }

    printf("\n[PASS] All files registered and all chunks verified.\n");

    /* Replica tests using the first file */
    uint32_t file_id;

    if (file_catalog_add(files[0], &file_id) != 0) {
        printf("[FAIL] Could not register file for replica test.\n");
        file_catalog_cleanup();
        return 1;
    }

    if (file_catalog_assign_replica(file_id, 0, 1001) != 0 ||
        file_catalog_assign_replica(file_id, 0, 1002) != 0) {

        printf("[FAIL] Could not assign replicas.\n");
        file_catalog_cleanup();
        return 1;
    }

    ChunkInfo info;

    if (file_catalog_get_chunk(file_id, 0, &info) != 0 ||
        info.replica_count != 2 ||
        info.peer_ids[0] == info.peer_ids[1]) {

        printf("[FAIL] Replica information incorrect.\n");
        file_catalog_cleanup();
        return 1;
    }

    printf("[PASS] Two different replicas assigned.\n");

    /* Reject a third replica */
    if (file_catalog_assign_replica(file_id, 0, 1003) == 0) {
        printf("[FAIL] Third replica should be rejected.\n");
        file_catalog_cleanup();
        return 1;
    }

    printf("[PASS] Replica limit enforced.\n");

    /* Reject invalid chunk index */
    if (file_catalog_get_chunk(file_id, UINT32_MAX, &info) == 0) {
        printf("[FAIL] Invalid chunk accepted.\n");
        file_catalog_cleanup();
        return 1;
    }

    printf("[PASS] Invalid chunk rejected.\n");

    file_catalog_show();
    file_catalog_cleanup();

    printf("\nALL CATALOG TESTS PASSED.\n");

    return 0;
}