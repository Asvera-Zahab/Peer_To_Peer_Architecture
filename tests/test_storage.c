/* test_storage.c */

#include "../src/file_storage.h"

#include <stdio.h>
#include <string.h>
#include <stdlib.h>

int main(void)
{
    printf("\n========== STORAGE TEST ==========\n");

    /* Initialize storage for a test peer */
    if (file_storage_init(9001) != 0) {
        printf("[FAIL] Storage initialization failed.\n");
        return 1;
    }

    unsigned char original[STORAGE_CHUNK_SIZE];
    unsigned char received[STORAGE_CHUNK_SIZE];

    /* Generate predictable test data */
    for (int i = 0; i < STORAGE_CHUNK_SIZE; i++)
        original[i] = (unsigned char)(i % 256);

    /* Test 1: Store chunk */
    if (file_storage_store(
        12345, 0, original, sizeof(original)) != 0) {

        printf("[FAIL] Could not store chunk.\n");
        return 1;
    }

    printf("[PASS] Chunk stored.\n");

    /* Test 2: Check chunk existence */
    if (!file_storage_has(12345, 0)) {
        printf("[FAIL] Stored chunk not found.\n");
        return 1;
    }

    printf("[PASS] Chunk existence verified.\n");

    /* Test 3: Load chunk */
    size_t bytes_read = 0;

    if (file_storage_load(
        12345, 0,
        received, sizeof(received),
        &bytes_read) != 0) {

        printf("[FAIL] Could not load chunk.\n");
        return 1;
    }

    printf("[PASS] Chunk loaded.\n");

    /* Test 4: Compare original and received data */
    if (bytes_read != sizeof(original) ||
        memcmp(original, received, sizeof(original)) != 0) {

        printf("[FAIL] Chunk data does not match.\n");
        return 1;
    }

    printf("[PASS] Chunk data matches exactly.\n");

    /* Test 5: Reject oversized chunk */
    if (file_storage_store(
        12345, 1, original,
        STORAGE_CHUNK_SIZE + 1) == 0) {

        printf("[FAIL] Oversized chunk accepted.\n");
        return 1;
    }

    printf("[PASS] Oversized chunk rejected.\n");

    /* Test 6: List stored chunks */
    StoredChunk chunks[10];

    size_t count = file_storage_list(chunks, 10);

    if (count != 1 ||
        chunks[0].file_id != 12345 ||
        chunks[0].chunk_index != 0) {

        printf("[FAIL] Stored chunk inventory incorrect.\n");
        return 1;
    }

    printf("[PASS] Stored chunk inventory correct.\n");

    /* Test 7: Delete chunk */
    if (file_storage_delete(12345, 0) != 0) {
        printf("[FAIL] Could not delete chunk.\n");
        return 1;
    }

    if (file_storage_has(12345, 0)) {
        printf("[FAIL] Chunk still exists after deletion.\n");
        return 1;
    }

    printf("[PASS] Chunk deleted successfully.\n");

    printf("\nALL STORAGE TESTS PASSED.\n");

    return 0;
}