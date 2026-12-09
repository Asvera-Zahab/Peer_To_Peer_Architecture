#include "../src/file_transfer.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define TEST_CHUNK_SIZE 4096
#define TEST_BUFFER_SIZE 4096
#define TEST_FRAGMENT_SIZE 1216

int main(void)
{
    printf("\n========== TRANSFER TEST ==========\n");

    file_transfer_init();

    unsigned char original[TEST_CHUNK_SIZE];
    unsigned char reconstructed[TEST_BUFFER_SIZE];

    unsigned char fragments[MAX_FRAGMENTS][TEST_FRAGMENT_SIZE];
    int fragment_lengths[MAX_FRAGMENTS];

    /* Generate predictable original chunk */
    for (int i = 0; i < TEST_CHUNK_SIZE; i++)
        original[i] = (unsigned char)(i % 251);

    /* Test 1: Calculate fragment count */
    uint16_t total =
        file_transfer_fragment_count(TEST_CHUNK_SIZE);

    if (total != 4) {
        printf("[FAIL] Expected 4 fragments, got %u.\n", total);
        return 1;
    }

    printf("[PASS] Correct fragment count.\n");

    /* Test 2: Build all fragments */
    for (uint16_t i = 0; i < total; i++) {

        fragment_lengths[i] = file_transfer_build_fragment(
            12345,
            7,
            original,
            sizeof(original),
            i,
            fragments[i],
            sizeof(fragments[i])
        );

        if (fragment_lengths[i] < 0) {
            printf("[FAIL] Could not build fragment %u.\n", i);
            return 1;
        }
    }

    printf("[PASS] All fragments created.\n");

    /* Test 3: Receive fragments out of order */
    int order[] = {2, 0, 3, 1};

    size_t completed_length = 0;
    uint32_t received_file_id = 0;
    uint32_t received_chunk_index = 0;

    int result = 0;

    for (int i = 0; i < 4; i++) {

        int index = order[i];

        result = file_transfer_accept_fragment(
            fragments[index],
            (size_t)fragment_lengths[index],
            reconstructed,
            sizeof(reconstructed),
            &completed_length,
            &received_file_id,
            &received_chunk_index
        );

        if (result < 0) {
            printf("[FAIL] Fragment reception failed.\n");
            return 1;
        }

        if (i < 3 && result != 0) {
            printf("[FAIL] Chunk completed too early.\n");
            return 1;
        }
    }

    if (result != 1) {
        printf("[FAIL] Chunk was not reconstructed.\n");
        return 1;
    }

    printf("[PASS] Out-of-order fragments reassembled.\n");

    /* Test 4: Verify reconstructed data */
    if (completed_length != TEST_CHUNK_SIZE ||
        received_file_id != 12345 ||
        received_chunk_index != 7 ||
        memcmp(original, reconstructed, TEST_CHUNK_SIZE) != 0) {

        printf("[FAIL] Reconstructed chunk is incorrect.\n");
        return 1;
    }

    printf("[PASS] Reconstructed chunk matches original.\n");

    /* Test 5: Test duplicate fragment */
    file_transfer_reset();

    result = file_transfer_accept_fragment(
        fragments[0],
        (size_t)fragment_lengths[0],
        reconstructed,
        sizeof(reconstructed),
        &completed_length,
        &received_file_id,
        &received_chunk_index
    );

    if (result != 0) {
        printf("[FAIL] First fragment was not accepted correctly.\n");
        return 1;
    }

    result = file_transfer_accept_fragment(
        fragments[0],
        (size_t)fragment_lengths[0],
        reconstructed,
        sizeof(reconstructed),
        &completed_length,
        &received_file_id,
        &received_chunk_index
    );

    if (result != 0) {
        printf("[FAIL] Duplicate fragment was not ignored.\n");
        return 1;
    }

    printf("[PASS] Duplicate fragment ignored.\n");

    /* Test 6: Reject malformed fragment */
    unsigned char invalid[8] = {0};

    result = file_transfer_accept_fragment(
        invalid,
        sizeof(invalid),
        reconstructed,
        sizeof(reconstructed),
        &completed_length,
        &received_file_id,
        &received_chunk_index
    );

    if (result != -1) {
        printf("[FAIL] Invalid fragment accepted.\n");
        return 1;
    }

    printf("[PASS] Invalid fragment rejected.\n");

    file_transfer_reset();

    printf("\nALL TRANSFER TESTS PASSED.\n");

    return 0;
}