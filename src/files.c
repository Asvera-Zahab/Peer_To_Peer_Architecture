#include "files.h"

#include "file_catalog.h"
#include "file_storage.h"
#include "file_transfer.h"

#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <stddef.h>
#include <netinet/in.h>

int files_init(uint32_t peer_id)
{
    file_catalog_init();

    if (file_storage_init(peer_id) != 0) {
        printf("[FILES] Storage initialization failed.\n");
        return -1;
    }

    file_transfer_init();

    printf("[FILES] File-sharing modules initialized.\n");

    return 0;
}

int files_handle_command(const char *command)
{
    if (command == NULL)
        return 0;

    if (strncmp(command, "/share ", 7) == 0) {

        const char *filepath = command + 7;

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
               "Network distribution is not connected yet.\n");

        return 1;
    }

    if (strcmp(command, "/files") == 0) {
        file_catalog_show();
        return 1;
    }

    if (strncmp(command, "/download ", 10) == 0) {
        printf("[FILES] Download integration is not implemented yet.\n");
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