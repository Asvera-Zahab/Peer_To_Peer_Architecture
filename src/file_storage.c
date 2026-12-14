#include "file_storage.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <ctype.h>
#include <sys/stat.h>
#include <dirent.h>
#include <errno.h>
#include <unistd.h>

static char storage_directory[STORAGE_PATH_SIZE];

static int create_directory(const char* path)
{
    if (mkdir(path, 0775) == 0 || errno == EEXIST)
        return 0;

    return -1;
}

/* Convert username into a safe directory name. */
static int make_safe_username(
    const char *username,
    char *safe_name,
    size_t capacity)
{
    if (username == NULL || safe_name == NULL ||
        capacity == 0 || username[0] == '\0')
        return -1;

    size_t length = strlen(username);

    if (length >= capacity)
        return -1;

    for (size_t i = 0; i < length; i++) {
        unsigned char c = (unsigned char)username[i];

        if (isalnum(c) || c == '_' || c == '-')
            safe_name[i] = (char)c;
        else
            safe_name[i] = '_';
    }

    safe_name[length] = '\0';

    return 0;
}

static int get_chunk_path(
    uint32_t file_id,
    uint32_t chunk_index,
    char* path,
    size_t capacity)
{
    int result = snprintf(
        path,
        capacity,
        "%s/%u_%u.chunk",
        storage_directory,
        file_id,
        chunk_index
    );

    return result >= 0 && (size_t)result < capacity ? 0 : -1;
}

int file_storage_init(const char *username)
{
    char safe_name[128];

    if (make_safe_username(
            username, safe_name, sizeof(safe_name)) != 0)
        return -1;

    if (create_directory("shared_files") != 0)
        return -1;

    if (create_directory("shared_files/chunks") != 0)
        return -1;

    int result = snprintf(
        storage_directory,
        sizeof(storage_directory),
        "shared_files/chunks/%s",
        safe_name
    );

    if (result < 0 || (size_t)result >= sizeof(storage_directory))
        return -1;

    return create_directory(storage_directory);
}

int file_storage_store(
    uint32_t file_id,
    uint32_t chunk_index,
    const unsigned char* data,
    size_t length)
{
    if (data == NULL || length == 0 ||
        length > STORAGE_CHUNK_SIZE)
        return -1;

    char path[STORAGE_PATH_SIZE];
    char temporary_path[STORAGE_PATH_SIZE];

    if (get_chunk_path(file_id, chunk_index,
        path, sizeof(path)) != 0)
        return -1;

    int result = snprintf(
        temporary_path,
        sizeof(temporary_path),
        "%s.tmp",
        path
    );

    if (result < 0 || (size_t)result >= sizeof(temporary_path))
        return -1;

    FILE* fp = fopen(temporary_path, "wb");

    if (fp == NULL)
        return -1;

    size_t written = fwrite(data, 1, length, fp);
    int close_result = fclose(fp);

    if (written != length || close_result != 0) {
        remove(temporary_path);
        return -1;
    }

    if (rename(temporary_path, path) != 0) {
        remove(temporary_path);
        return -1;
    }

    return 0;
}

int file_storage_load(
    uint32_t file_id,
    uint32_t chunk_index,
    unsigned char* buffer,
    size_t capacity,
    size_t* bytes_read)
{
    if (buffer == NULL || bytes_read == NULL)
        return -1;

    char path[STORAGE_PATH_SIZE];

    if (get_chunk_path(file_id, chunk_index,
        path, sizeof(path)) != 0)
        return -1;

    FILE* fp = fopen(path, "rb");

    if (fp == NULL)
        return -1;

    if (fseek(fp, 0, SEEK_END) != 0) {
        fclose(fp);
        return -1;
    }

    long size = ftell(fp);

    if (size <= 0 || size > STORAGE_CHUNK_SIZE ||
        (size_t)size > capacity) {
        fclose(fp);
        return -1;
    }

    rewind(fp);

    size_t count = fread(buffer, 1, (size_t)size, fp);

    fclose(fp);

    if (count != (size_t)size)
        return -1;

    *bytes_read = count;

    return 0;
}

int file_storage_has(uint32_t file_id, uint32_t chunk_index)
{
    char path[STORAGE_PATH_SIZE];

    if (get_chunk_path(file_id, chunk_index,
        path, sizeof(path)) != 0)
        return 0;

    struct stat info;

    return stat(path, &info) == 0 && S_ISREG(info.st_mode);
}

int file_storage_delete(uint32_t file_id, uint32_t chunk_index)
{
    char path[STORAGE_PATH_SIZE];

    if (get_chunk_path(file_id, chunk_index,
        path, sizeof(path)) != 0)
        return -1;

    return remove(path);
}

size_t file_storage_list(StoredChunk* output, size_t capacity)
{
    if (output == NULL || capacity == 0)
        return 0;

    DIR* directory = opendir(storage_directory);

    if (directory == NULL)
        return 0;

    struct dirent* entry;
    size_t count = 0;

    while ((entry = readdir(directory)) != NULL) {
        unsigned int file_id;
        unsigned int chunk_index;
        char extra;

        if (sscanf(entry->d_name,
            "%u_%u.chunk%c",
            &file_id,
            &chunk_index,
            &extra) != 2)
            continue;

        if (count < capacity) {
            output[count].file_id = file_id;
            output[count].chunk_index = chunk_index;
        }

        count++;
    }

    closedir(directory);

    return count;
}
