#include "files.h"
#include "membership.h"
#include "file_catalog.h"
#include "file_storage.h"
#include "file_transfer.h"
#include "protocol.h"
#include "reliability.h"

#include <stdio.h>
#include <stdint.h>
#include <string.h>
#include <stdlib.h>
#include <stddef.h>
#include <errno.h>
#include <arpa/inet.h>
#include <ctype.h>
#include <time.h>
#include <sys/stat.h>

#define MAX_REMOTE_FILES 32
#define FILE_LIST_REQUEST 1
#define MAP_SIZE ((MAX_PAYLOAD - 14) * 8)

#define DOWNLOAD_WINDOW_SIZE 4
#define CHUNK_REQUEST_TIMEOUT 3

typedef struct {
    uint32_t id;
    struct sockaddr_in address;
    unsigned char map[(MAX_CHUNKS_PER_FILE + 7) / 8];
} FileSource;

typedef struct {
    uint32_t id;
    uint64_t size;
    uint32_t total_chunks;
    char name[MAX_FILENAME + 1];
    char author[MAX_NAME_LENGTH + 1];

    FileSource sources[MAX_PEERS];
    int source_count;
} RemoteFile;

static RemoteFile remote_files[MAX_REMOTE_FILES];
static char download_path[MAX_FILEPATH];
static int remote_count = 0;

static uint32_t downloading = 0;
static uint32_t total_chunks = 0;
static uint64_t download_size = 0;
static int next_source_index = 0;
static FILE *download_output = NULL;

/* Each active request represents one chunk being downloaded. */
typedef struct {
    int active;
    uint32_t chunk_index;
    int source_index;
    time_t request_time;
} PendingChunk;

static PendingChunk pending_chunks[DOWNLOAD_WINDOW_SIZE];

/* Tracks attempted sources independently for every chunk. */
static uint32_t attempted_sources[MAX_CHUNKS_PER_FILE];

typedef struct {
    uint32_t file_id;
    uint32_t chunk_index;
    struct sockaddr_in source;
} DistributionItem;

static DistributionItem distribution_queue[MAX_CHUNKS_PER_FILE];
static int distribution_count = 0;
static int distribution_position = 0;
static int distribution_waiting = 0;

static uint32_t local_peer_id;
static char local_username[MAX_NAME_LENGTH + 1];

static uint32_t original_source_ids[MAX_REMOTE_FILES];
static int original_source_count = 0;

/* Forward declaration. */
static void announce_chunk(
    uint32_t file_id,
    uint32_t chunk_index,
    const struct sockaddr_in *sender
);

static void put32(unsigned char *p, uint32_t value)
{
    value = htonl(value);
    memcpy(p, &value, 4);
}

static uint32_t get32(const unsigned char *p)
{
    uint32_t value;
    memcpy(&value, p, 4);
    return ntohl(value);
}

static void put16(unsigned char *p, uint16_t value)
{
    value = htons(value);
    memcpy(p, &value, 2);
}

static uint16_t get16(const unsigned char *p)
{
    uint16_t value;
    memcpy(&value, p, 2);
    return ntohs(value);
}

static RemoteFile *find_remote_file(uint32_t id)
{
    for (int i = 0; i < remote_count; i++) {
        if (remote_files[i].id == id)
            return &remote_files[i];
    }

    return NULL;
}

static RemoteFile *add_remote_file(uint32_t id)
{
    RemoteFile *file = find_remote_file(id);

    if (file != NULL)
        return file;

    if (remote_count >= MAX_REMOTE_FILES)
        return NULL;

    file = &remote_files[remote_count++];
    memset(file, 0, sizeof(*file));
    file->id = id;

    return file;
}

static int original_source_enabled(uint32_t file_id)
{
    for (int i = 0; i < original_source_count; i++) {
        if (original_source_ids[i] == file_id)
            return 1;
    }

    return 0;
}

static void disable_original_source(uint32_t file_id)
{
    for (int i = 0; i < original_source_count; i++) {

        if (original_source_ids[i] == file_id) {

            original_source_ids[i] =
                original_source_ids[--original_source_count];

            printf("\n[DISTRIBUTION] All chunks have two "
                   "confirmed replicas. Original source disabled.\n");

            return;
        }
    }
}

static uint32_t get_peer_id(const struct sockaddr_in *address)
{
    Peer peers[MAX_PEERS];

    int count = membership_copy_active_peer_info(
        peers, MAX_PEERS
    );

    for (int i = 0; i < count; i++) {

        if (peers[i].address.sin_addr.s_addr ==
                address->sin_addr.s_addr &&
            peers[i].address.sin_port == address->sin_port) {

            return peers[i].id;
        }
    }

    return 0;
}

static void check_replication_complete(uint32_t file_id)
{
    const SharedFile *file = file_catalog_find(file_id);

    if (file == NULL || !original_source_enabled(file_id))
        return;

    for (uint32_t i = 0; i < file->total_chunks; i++) {

        ChunkInfo info;

        if (file_catalog_get_chunk(file_id, i, &info) != 0 ||
            info.replica_count < MAX_REPLICAS) {

            return;
        }
    }

    disable_original_source(file_id);
}

/* Request the next assigned chunk. */
static void request_next_assigned_chunk(void)
{
    distribution_waiting = 0;

    while (distribution_position < distribution_count) {

        DistributionItem *item =
            &distribution_queue[distribution_position];

        if (file_storage_has(item->file_id, item->chunk_index)) {
            distribution_position++;
            continue;
        }

        unsigned char request[8];

        put32(request, item->file_id);
        put32(request + 4, item->chunk_index);

        if (reliability_send(
                &item->source,
                CHUNK_REQUEST,
                0,
                request,
                sizeof(request)) < 0) {

            printf("[DISTRIBUTION] Request failed for chunk %u.\n",
                   item->chunk_index);
            return;
        }

        distribution_waiting = 1;

        printf("[DISTRIBUTION] Requested chunk %u.\n",
               item->chunk_index);

        return;
    }

    printf("[DISTRIBUTION] All assigned chunks received!\n");

    distribution_count = 0;
    distribution_position = 0;
    distribution_waiting = 0;
}

/* Display download progress. */
static void show_download_progress(void)
{
    RemoteFile *file = find_remote_file(downloading);

    if (file == NULL || downloading == 0)
        return;

    uint32_t received = 0;

    for (uint32_t i = 0; i < total_chunks; i++) {
        if (file_storage_has(downloading, i))
            received++;
    }

    int percent = (int)((received * 100ULL) / total_chunks);
    int bars = percent / 5;

    printf("\r\033[2KDownloading %s [", file->name);

    for (int i = 0; i < 20; i++)
        printf("%c", i < bars ? '#' : '-');

    printf("] %d%% (%u/%u chunks)",
           percent, received, total_chunks);

    fflush(stdout);
}

int files_init(uint32_t peer_id, const char *username)
{
    if (username == NULL || username[0] == '\0' ||
        strlen(username) > MAX_NAME_LENGTH) {

        printf("[FILES] Invalid username.\n");
        return -1;
    }

    local_peer_id = peer_id;

    snprintf(local_username, sizeof(local_username), "%s", username);

    file_catalog_init();

    if (file_storage_init(username) != 0) {
        printf("[FILES] Storage initialization failed.\n");
        file_catalog_cleanup();
        return -1;
    }

    file_transfer_init();

    printf("[FILES] File-sharing modules initialized.\n");

    return 0;
}

/* Send the chunk map for a locally shared file. */
static void send_chunk_map(
    const struct sockaddr_in *peer,
    const SharedFile *file)
{
    uint32_t start = 0;

    while (start < file->total_chunks) {

        uint32_t count = file->total_chunks - start;

        if (count > MAP_SIZE)
            count = MAP_SIZE;

        size_t map_bytes = (count + 7) / 8;

        unsigned char payload[MAX_PAYLOAD] = {0};

        put32(payload, file->file_id);
        put32(payload + 4, file->total_chunks);
        put32(payload + 8, start);
        put16(payload + 12, (uint16_t)count);

        for (uint32_t i = 0; i < count; i++) {

            uint32_t chunk = start + i;

            if (file_storage_has(file->file_id, chunk)) {
                payload[14 + i / 8] |= (1 << (i % 8));
            }
        }

        struct sockaddr_in destination = *peer;

        reliability_send(
            &destination,
            CHUNK_MAP,
            0,
            payload,
            (uint16_t)(14 + map_bytes)
        );

        start += count;
    }
}

/* Send chunk maps for downloaded files. */
static void send_stored_chunk_map(
    const struct sockaddr_in *peer,
    const RemoteFile *file,
    const StoredChunk *stored,
    size_t stored_count)
{
    for (uint32_t start = 0; start < file->total_chunks;) {

        uint32_t count = file->total_chunks - start;

        if (count > MAP_SIZE)
            count = MAP_SIZE;

        size_t map_bytes = (count + 7) / 8;

        unsigned char payload[MAX_PAYLOAD] = {0};

        put32(payload, file->id);
        put32(payload + 4, file->total_chunks);
        put32(payload + 8, start);
        put16(payload + 12, (uint16_t)count);

        for (size_t i = 0; i < stored_count; i++) {

            if (stored[i].file_id != file->id)
                continue;

            uint32_t chunk = stored[i].chunk_index;

            if (chunk >= start && chunk < start + count) {

                uint32_t bit = chunk - start;

                payload[14 + bit / 8] |= (1 << (bit % 8));
            }
        }

        struct sockaddr_in destination = *peer;

        reliability_send(
            &destination,
            CHUNK_MAP,
            0,
            payload,
            (uint16_t)(14 + map_bytes)
        );

        start += count;
    }
}

/* Advertise a downloaded file. */
static void send_stored_file(
    const struct sockaddr_in *peer,
    const RemoteFile *file,
    const StoredChunk *stored,
    size_t stored_count)
{
    int has_chunks = 0;

    for (size_t i = 0; i < stored_count; i++) {

        if (stored[i].file_id == file->id) {
            has_chunks = 1;
            break;
        }
    }

    if (!has_chunks)
        return;

    unsigned char payload[MAX_PAYLOAD];

    size_t name_length = strlen(file->name);
    size_t author_length = strlen(file->author);

    size_t length = 18 + name_length + author_length;

    if (name_length == 0 ||
        author_length == 0 ||
        length > sizeof(payload))
        return;

    put32(payload, file->id);
    put32(payload + 4, (uint32_t)(file->size >> 32));
    put32(payload + 8, (uint32_t)file->size);
    put32(payload + 12, file->total_chunks);

    payload[16] = (unsigned char)name_length;
    payload[17] = (unsigned char)author_length;

    memcpy(payload + 18, file->name, name_length);
    memcpy(payload + 18 + name_length,
        file->author, author_length);

    struct sockaddr_in destination = *peer;

    reliability_send(
        &destination,
        FILE_LIST,
        0,
        payload,
        (uint16_t)length
    );

    send_stored_chunk_map(peer, file, stored, stored_count);
}

/* Send local file information to another peer. */
static void send_file_list(const struct sockaddr_in *peer)
{
    for (size_t i = 0; i < file_catalog_count(); i++) {

        const SharedFile *file = file_catalog_at(i);

        if (file == NULL)
            continue;

        unsigned char payload[MAX_PAYLOAD];

        size_t name_length = strlen(file->filename);
        size_t author_length = strlen(file->author);

        size_t length = 18 + name_length + author_length;

        if (name_length == 0 ||
            author_length == 0 ||
            length > sizeof(payload))
            continue;

        put32(payload, file->file_id);
        put32(payload + 4, (uint32_t)(file->file_size >> 32));
        put32(payload + 8, (uint32_t)file->file_size);
        put32(payload + 12, file->total_chunks);

        payload[16] = (unsigned char)name_length;
        payload[17] = (unsigned char)author_length;

        memcpy(payload + 18, file->filename, name_length);
        memcpy(payload + 18 + name_length,
            file->author, author_length);

        struct sockaddr_in destination = *peer;

        reliability_send(
            &destination,
            FILE_LIST,
            0,
            payload,
            (uint16_t)length
        );

        send_chunk_map(peer, file);
    }

    StoredChunk first;

    size_t stored_count = file_storage_list(&first, 1);

    if (stored_count == 0)
        return;

    StoredChunk *stored =
        malloc(stored_count * sizeof(StoredChunk));

    if (stored == NULL)
        return;

    file_storage_list(stored, stored_count);

    for (int i = 0; i < remote_count; i++) {

        RemoteFile *remote = &remote_files[i];
        int already_shared = 0;

        for (size_t j = 0; j < file_catalog_count(); j++) {

            const SharedFile *local = file_catalog_at(j);

            if (local != NULL && local->file_id == remote->id) {
                already_shared = 1;
                break;
            }
        }

        if (!already_shared) {
            send_stored_file(peer, remote, stored, stored_count);
        }
    }

    free(stored);
}

/* Add a remote source for a file. */
static void add_remote_source(
    RemoteFile *file,
    const struct sockaddr_in *sender)
{
    for (int i = 0; i < file->source_count; i++) {

        if (file->sources[i].address.sin_addr.s_addr ==
                sender->sin_addr.s_addr &&
            file->sources[i].address.sin_port == sender->sin_port) {

            return;
        }
    }

    if (file->source_count >= MAX_PEERS)
        return;

    FileSource *source = &file->sources[file->source_count++];

    memset(source, 0, sizeof(*source));
    source->address = *sender;
}

/* Announce a newly stored chunk to every active peer. */
static void announce_chunk(
    uint32_t file_id,
    uint32_t chunk_index,
    const struct sockaddr_in *sender)
{
    (void)sender;

    unsigned char payload[8];

    put32(payload, file_id);
    put32(payload + 4, chunk_index);

    struct sockaddr_in peers[MAX_PEERS];

    int count = membership_copy_active_peers(peers, MAX_PEERS);

    for (int i = 0; i < count; i++) {

        reliability_send(
            &peers[i],
            CHUNK_ANNOUNCE,
            0,
            payload,
            sizeof(payload)
        );
    }
}

/* Distribute every chunk to two different peers. */
static void distribute_file_chunks(const SharedFile *file)
{
    Peer peers[MAX_PEERS + 1] = {0};

    peers[0].id = local_peer_id;

    int remote_peers = membership_copy_active_peer_info(
        &peers[1], MAX_PEERS
    );

    int peer_count = remote_peers + 1;

    if (peer_count < 4) {
        printf("[DISTRIBUTION] At least four peers are required.\n");
        return;
    }

    printf("\n[DISTRIBUTION] Distributing %s across %d peers.\n",
           file->filename, peer_count);

    unsigned char chunk_data[TRANSFER_CHUNK_SIZE];

    for (uint32_t chunk = 0; chunk < file->total_chunks; chunk++) {

        int first = chunk % peer_count;
        int second = (first + 1) % peer_count;

        int targets[2] = {first, second};

        for (int i = 0; i < 2; i++) {

            int target = targets[i];

            /* Local peer stores its assigned chunk. */
            if (target == 0) {

                size_t length = 0;

                if (file_catalog_read_chunk(
                        file->file_id,
                        chunk,
                        chunk_data,
                        sizeof(chunk_data),
                        &length) != 0 ||
                    file_storage_store(
                        file->file_id,
                        chunk,
                        chunk_data,
                        length) != 0) {

                    printf("[DISTRIBUTION] Failed to store "
                           "local chunk %u.\n", chunk);

                    continue;
                }

                file_catalog_assign_replica(
                    file->file_id,
                    chunk,
                    local_peer_id
                );

                announce_chunk(file->file_id, chunk, NULL);
            }
            else {

                unsigned char payload[8];

                put32(payload, file->file_id);
                put32(payload + 4, chunk);

                if (reliability_send(
                        &peers[target].address,
                        CHUNK_ASSIGN,
                        0,
                        payload,
                        sizeof(payload)) < 0) {

                    printf("[DISTRIBUTION] Failed to assign "
                           "chunk %u to peer %u.\n",
                           chunk, peers[target].id);
                }
            }
        }
    }

    printf("[DISTRIBUTION] Chunk assignments sent.\n");
}

static int request_next_chunk(void)
{
    RemoteFile *file = find_remote_file(downloading);

    if (file == NULL)
        return -1;

    int pending_count = 0;
    int requested = 0;

    /* Count currently active requests. */
    for (int i = 0; i < DOWNLOAD_WINDOW_SIZE; i++) {
        if (pending_chunks[i].active)
            pending_count++;
    }

    /* Request chunks until the download window is full. */
    for (uint32_t chunk = 0;
         chunk < total_chunks &&
         pending_count < DOWNLOAD_WINDOW_SIZE;
         chunk++) {

        /* Skip chunks already stored locally. */
        if (file_storage_has(downloading, chunk))
            continue;

        /* Skip chunks that are already being downloaded. */
        int already_pending = 0;

        for (int i = 0; i < DOWNLOAD_WINDOW_SIZE; i++) {
            if (pending_chunks[i].active &&
                pending_chunks[i].chunk_index == chunk) {

                already_pending = 1;
                break;
            }
        }

        if (already_pending)
            continue;

        /* Try sources using round-robin selection. */
        for (int offset = 0;
             offset < file->source_count;
             offset++) {

            int source_index =
                (next_source_index + offset) % file->source_count;

            uint32_t source_bit = (1U << source_index);

            /* Do not retry a source already attempted for this chunk. */
            if (attempted_sources[chunk] & source_bit)
                continue;

            FileSource *source = &file->sources[source_index];

            /* Check whether this source has the required chunk. */
            if (!(source->map[chunk / 8] &
                  (1 << (chunk % 8)))) {
                continue;
            }

            /* Find an available download slot. */
            int slot = -1;

            for (int i = 0; i < DOWNLOAD_WINDOW_SIZE; i++) {
                if (!pending_chunks[i].active) {
                    slot = i;
                    break;
                }
            }

            if (slot < 0)
                break;

            unsigned char payload[8];

            put32(payload, downloading);
            put32(payload + 4, chunk);

            struct sockaddr_in destination = source->address;

            attempted_sources[chunk] |= source_bit;

            if (reliability_send(
                    &destination,
                    CHUNK_REQUEST,
                    0,
                    payload,
                    sizeof(payload)) < 0) {

                printf("[FILES] Could not request chunk %u "
                       "from source %d.\n",
                       chunk, source_index);

                continue;
            }

            pending_chunks[slot].active = 1;
            pending_chunks[slot].chunk_index = chunk;
            pending_chunks[slot].source_index = source_index;
            pending_chunks[slot].request_time = time(NULL);

            char source_ip[INET_ADDRSTRLEN];

            inet_ntop(
                AF_INET,
                &source->address.sin_addr,
                source_ip,
                sizeof(source_ip)
            );

            printf(
                "\n[FILES] Requesting chunk %u from %s:%u\n",
                chunk,
                source_ip,
                ntohs(source->address.sin_port)
            );

            /* Next new chunk starts with the next source. */
            next_source_index =
                (source_index + 1) % file->source_count;

            pending_count++;
            requested = 1;

            break;
        }
    }

    show_download_progress();

    /* All chunks are already available locally. */
    if (pending_count == 0 && !requested) {

        for (uint32_t i = 0; i < total_chunks; i++) {
            if (!file_storage_has(downloading, i))
                return -1;
        }

        return 1;
    }

    return 0;
}

/* Reconstruct the complete file from stored chunks. */
static int finish_download(void)
{
    unsigned char chunk[TRANSFER_CHUNK_SIZE];
    uint64_t remaining = download_size;

    if (download_output == NULL)
        return -1;

    for (uint32_t i = 0; i < total_chunks; i++) {

        size_t bytes_read = 0;

        if (file_storage_load(
                downloading,
                i,
                chunk,
                sizeof(chunk),
                &bytes_read) != 0) {

            printf("[FILES] Missing chunk %u during reconstruction.\n", i);

            fclose(download_output);
            download_output = NULL;
            downloading = 0;

            memset(pending_chunks, 0, sizeof(pending_chunks));

            return -1;
        }

        size_t expected = remaining > TRANSFER_CHUNK_SIZE
                        ? TRANSFER_CHUNK_SIZE
                        : (size_t)remaining;

        if (bytes_read != expected ||
            fwrite(chunk, 1, bytes_read, download_output) != bytes_read) {

            printf("[FILES] Error writing downloaded file.\n");

            fclose(download_output);
            download_output = NULL;
            downloading = 0;

            memset(pending_chunks, 0, sizeof(pending_chunks));

            return -1;
        }

        remaining -= bytes_read;
    }

    if (fclose(download_output) != 0) {

        download_output = NULL;
        downloading = 0;

        memset(pending_chunks, 0, sizeof(pending_chunks));

        return -1;
    }

    download_output = NULL;

    printf("\r\033[2K[SUCCESS] Download complete! Saved to: %s\n",
           download_path);

    downloading = 0;
    total_chunks = 0;
    download_size = 0;

    memset(pending_chunks, 0, sizeof(pending_chunks));
    memset(attempted_sources, 0, sizeof(attempted_sources));

    return 0;
}

/* Start downloading a remote file. */
static int start_download(uint32_t file_id)
{
    if (downloading != 0) {
        printf("[FILES] Another download is already in progress.\n");
        return -1;
    }

    RemoteFile *file = find_remote_file(file_id);

    if (file == NULL) {
        printf("[FILES] File ID %u is not in the remote file list.\n",
               file_id);
        return -1;
    }

    if (file->total_chunks == 0 ||
        file->total_chunks > MAX_CHUNKS_PER_FILE) {

        printf("[FILES] Invalid file chunk information.\n");
        return -1;
    }

    if (file->size == 0 ||
        file->size > (uint64_t)file->total_chunks * TRANSFER_CHUNK_SIZE ||
        file->size <= (uint64_t)(file->total_chunks - 1) *
                      TRANSFER_CHUNK_SIZE) {

        printf("[FILES] Invalid file size information.\n");
        return -1;
    }

    if (mkdir("downloads", 0777) != 0 && errno != EEXIST) {
        printf("[FILES] Could not create downloads directory.\n");
        return -1;
    }

    char peer_directory[MAX_FILEPATH];

    int result = snprintf(
        peer_directory,
        sizeof(peer_directory),
        "downloads/%s",
        local_username
    );

    if (result < 0 || (size_t)result >= sizeof(peer_directory)) {
        printf("[FILES] Invalid download directory path.\n");
        return -1;
    }

    if (mkdir(peer_directory, 0777) != 0 && errno != EEXIST) {
        printf("[FILES] Could not create peer download directory.\n");
        return -1;
    }

    char safe_name[MAX_FILENAME + 1];

    size_t name_length = strlen(file->name);

    for (size_t i = 0; i < name_length; i++) {
        char c = file->name[i];
        safe_name[i] = (c == '/' || c == '\\') ? '_' : c;
    }

    safe_name[name_length] = '\0';

    char path[MAX_FILEPATH];

    result = snprintf(
        path,
        sizeof(path),
        "%s/%s",
        peer_directory,
        safe_name
    );

    if (result < 0 || (size_t)result >= sizeof(path)) {
        printf("[FILES] Download path is too long.\n");
        return -1;
    }

    snprintf(download_path, sizeof(download_path), "%s", path);

    download_output = fopen(path, "wb");

    if (download_output == NULL) {
        printf("[FILES] Could not create output file: %s\n", path);
        return -1;
    }

    downloading = file_id;
    total_chunks = file->total_chunks;
    download_size = file->size;

    memset(pending_chunks, 0, sizeof(pending_chunks));
    memset(attempted_sources, 0, sizeof(attempted_sources));

    printf("[FILES] Starting download: %s (%u chunks).\n",
           file->name, total_chunks);

    show_download_progress();

    result = request_next_chunk();

    if (result == 1)
        return finish_download();

    if (result < 0) {

        printf("[FILES] Could not find sources for the required chunks.\n");

        fclose(download_output);
        download_output = NULL;
        downloading = 0;

        memset(pending_chunks, 0, sizeof(pending_chunks));

        return -1;
    }

    return 0;
}

int files_handle_packet(
    const unsigned char *packet,
    size_t packet_length,
    const struct sockaddr_in *sender)
{
    if (packet == NULL || sender == NULL ||
        packet_length < HEADER_SIZE ||
        packet_length > MAX_PACKET_SIZE) {

        return -1;
    }

    PacketHeader header;

    if (!validate_packet(
            (unsigned char *)packet,
            (int)packet_length,
            &header)) {

        return -1;
    }

    const unsigned char *payload = packet + HEADER_SIZE;

    /* FILE LIST */
    if (header.type == FILE_LIST) {

        if (header.flags & FILE_LIST_REQUEST) {
            send_file_list(sender);
            return 1;
        }

        if (header.length < 18)
            return -1;

        uint32_t file_id = get32(payload);

        uint64_t file_size =
            ((uint64_t)get32(payload + 4) << 32) |
            get32(payload + 8);

        uint32_t chunks = get32(payload + 12);

        uint8_t name_length = payload[16];
        uint8_t author_length = payload[17];

        if (name_length == 0 ||
            author_length == 0 ||
            author_length > MAX_NAME_LENGTH ||
            header.length != 18 + name_length + author_length ||
            chunks == 0 ||
            chunks > MAX_CHUNKS_PER_FILE) {

            return -1;
        }

        RemoteFile *file = add_remote_file(file_id);

        if (file == NULL)
            return -1;

        file->size = file_size;
        file->total_chunks = chunks;

        memcpy(file->name, payload + 18, name_length);
        file->name[name_length] = '\0';

        memcpy(file->author,
            payload + 18 + name_length,
            author_length);

        file->author[author_length] = '\0';

        add_remote_source(file, sender);

        printf("[FILES] Remote file available: %s (Author: %s, ID: %u)\n",
            file->name, file->author, file->id);

        return 1;
    }

    /* CHUNK MAP */
    if (header.type == CHUNK_MAP) {

        if (header.length < 14)
            return -1;

        uint32_t file_id = get32(payload);
        uint32_t chunks = get32(payload + 4);
        uint32_t start = get32(payload + 8);
        uint16_t count = get16(payload + 12);

        size_t map_bytes = (count + 7) / 8;

        if (count == 0 ||
            count > MAP_SIZE ||
            header.length != 14 + map_bytes ||
            chunks > MAX_CHUNKS_PER_FILE ||
            start > chunks ||
            count > chunks - start) {

            return -1;
        }

        RemoteFile *file = find_remote_file(file_id);

        if (file == NULL || file->total_chunks != chunks)
            return -1;

        add_remote_source(file, sender);

        FileSource *source = NULL;

        for (int i = 0; i < file->source_count; i++) {

            if (file->sources[i].address.sin_addr.s_addr ==
                    sender->sin_addr.s_addr &&
                file->sources[i].address.sin_port == sender->sin_port) {

                source = &file->sources[i];
                break;
            }
        }

        if (source == NULL)
            return -1;

        for (uint32_t i = 0; i < count; i++) {

            uint32_t chunk = start + i;

            if (payload[14 + i / 8] & (1 << (i % 8))) {

                source->map[chunk / 8] |=
                    (1 << (chunk % 8));

            } else {

                source->map[chunk / 8] &=
                    ~(1 << (chunk % 8));
            }
        }

        printf("[FILES] Received chunk map for file %u from peer.\n",
               file_id);

        return 1;
    }

    /* CHUNK ANNOUNCE */
    if (header.type == CHUNK_ANNOUNCE) {

        if (header.length != 8)
            return -1;

        uint32_t file_id = get32(payload);
        uint32_t chunk_index = get32(payload + 4);

        RemoteFile *file = find_remote_file(file_id);

        if (file == NULL || chunk_index >= file->total_chunks)
            return -1;

        add_remote_source(file, sender);

        FileSource *source = NULL;

        for (int i = 0; i < file->source_count; i++) {

            if (file->sources[i].address.sin_addr.s_addr ==
                    sender->sin_addr.s_addr &&
                file->sources[i].address.sin_port == sender->sin_port) {

                source = &file->sources[i];
                break;
            }
        }

        if (source == NULL)
            return -1;

        source->map[chunk_index / 8] |=
            (1 << (chunk_index % 8));

        if (file_catalog_find(file_id) != NULL) {

            uint32_t peer_id = get_peer_id(sender);

            if (peer_id != 0) {

                file_catalog_assign_replica(
                    file_id,
                    chunk_index,
                    peer_id
                );

                check_replication_complete(file_id);
            }
        }

        return 1;
    }

    /* CHUNK ASSIGN */
    if (header.type == CHUNK_ASSIGN) {

        if (header.length != 8)
            return -1;

        uint32_t file_id = get32(payload);
        uint32_t chunk_index = get32(payload + 4);

        RemoteFile *file = find_remote_file(file_id);

        if (file == NULL || chunk_index >= file->total_chunks)
            return -1;

        if (file_storage_has(file_id, chunk_index))
            return 1;

        for (int i = 0; i < distribution_count; i++) {

            if (distribution_queue[i].file_id == file_id &&
                distribution_queue[i].chunk_index == chunk_index) {

                return 1;
            }
        }

        if (distribution_count > 0 &&
            distribution_queue[0].file_id != file_id) {

            printf("[DISTRIBUTION] Another file is still queued.\n");
            return -1;
        }

        if (distribution_count >= MAX_CHUNKS_PER_FILE) {

            printf("[DISTRIBUTION] Assignment queue is full.\n");
            return -1;
        }

        DistributionItem *item =
            &distribution_queue[distribution_count++];

        item->file_id = file_id;
        item->chunk_index = chunk_index;
        item->source = *sender;

        printf("[DISTRIBUTION] Queued chunk %u.\n", chunk_index);

        if (!distribution_waiting)
            request_next_assigned_chunk();

        return 1;
    }

    /* CHUNK REQUEST */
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

        if (file_storage_load(
                file_id,
                chunk_index,
                chunk,
                sizeof(chunk),
                &chunk_length) != 0) {

            if (!original_source_enabled(file_id) ||
                file_catalog_read_chunk(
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

    /* CHUNK DATA */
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

        if (result == 0)
            return 1;

        if (file_storage_store(
                file_id,
                chunk_index,
                completed_chunk,
                completed_length) != 0) {

            printf("[FILES] Could not store completed chunk.\n");
            return -1;
        }

        if (downloading == file_id)
            show_download_progress();

        announce_chunk(file_id, chunk_index, NULL);

        /* Advance the distribution queue. */
        if (distribution_waiting &&
            distribution_position < distribution_count) {

            DistributionItem *item =
                &distribution_queue[distribution_position];

            if (item->file_id == file_id &&
                item->chunk_index == chunk_index) {

                distribution_position++;
                request_next_assigned_chunk();
            }
        }

        /* Advance the active parallel download. */
        if (downloading == file_id) {

            /* Release the request slot for this completed chunk. */
            for (int i = 0; i < DOWNLOAD_WINDOW_SIZE; i++) {

                if (pending_chunks[i].active &&
                    pending_chunks[i].chunk_index == chunk_index) {

                    pending_chunks[i].active = 0;
                    break;
                }
            }

            int download_result = request_next_chunk();

            if (download_result == 1) {

                finish_download();

            } else if (download_result < 0) {

                printf("\n[FILES] Download stopped: no available "
                       "source for a required chunk.\n");

                if (download_output != NULL)
                    fclose(download_output);

                download_output = NULL;
                downloading = 0;

                memset(pending_chunks, 0, sizeof(pending_chunks));
            }
        }

        return 1;
    }

    return 0;
}

int files_handle_command(const char *command)
{
    if (command == NULL)
        return 0;

    /* SHARE */
    if (strncmp(command, "/share ", 7) == 0) {

        char filepath[MAX_FILEPATH];

        const char *path = command + 7;

        while (isspace((unsigned char)*path))
            path++;

        size_t length = strlen(path);

        while (length > 0 &&
            isspace((unsigned char)path[length - 1]))
            length--;

        if (length >= 2 && path[0] == '"' && path[length - 1] == '"') {
            path++;
            length -= 2;
        }

        if (length == 0 || length >= sizeof(filepath)) {
            printf("Usage: /share FILEPATH\n");
            return 1;
        }

        memcpy(filepath, path, length);
        filepath[length] = '\0';

        if (*filepath == '\0') {
            printf("Usage: /share FILEPATH\n");
            return 1;
        }

        uint32_t file_id;

        if (file_catalog_add(filepath, local_username, &file_id) != 0) {
            printf("[FILES] Could not register file.\n");
            return 1;
        }

        const SharedFile *file = file_catalog_find(file_id);

        if (file == NULL)
            return 1;

        Peer peers[MAX_PEERS];

        int peer_count = membership_copy_active_peer_info(
            peers, MAX_PEERS
        );

        if (peer_count < 3) {
            printf("[DISTRIBUTION] At least four total peers "
                   "(including yourself) must be active.\n");
            return 1;
        }

        RemoteFile *remote = add_remote_file(file_id);

        if (remote == NULL) {
            printf("[FILES] Remote file table is full.\n");
            return 1;
        }

        remote->size = file->file_size;
        remote->total_chunks = file->total_chunks;

        strncpy(remote->name, file->filename, MAX_FILENAME);
        remote->name[MAX_FILENAME] = '\0';

        strncpy(remote->author, file->author, MAX_NAME_LENGTH);
        remote->author[MAX_NAME_LENGTH] = '\0';

        if (!original_source_enabled(file_id) &&
            original_source_count < MAX_REMOTE_FILES) {

            original_source_ids[original_source_count++] = file_id;
        }

        printf("[FILES] File registered locally.\n");

        files_announce_to_all_peers();

        distribute_file_chunks(file);

        return 1;
    }

    /* FILES */
    if (strcmp(command, "/files") == 0) {

        printf("\n========== AVAILABLE FILES ==========\n");

        printf("\n--- Local Files ---\n");
        file_catalog_show();

        printf("\n--- Remote Files ---\n");

        if (remote_count == 0)
            printf("No remote files available.\n");

        for (int i = 0; i < remote_count; i++) {

            printf("\nName: %s\n", remote_files[i].name);
            printf("ID: %u\n", remote_files[i].id);
            printf("Author: %s\n", remote_files[i].author);
            printf("Size: %llu bytes\n",
                   (unsigned long long)remote_files[i].size);
            printf("Chunks: %u\n", remote_files[i].total_chunks);
            printf("Sources: %d\n", remote_files[i].source_count);
        }

        printf("=====================================\n");

        return 1;
    }

    /* DOWNLOAD */
    if (strncmp(command, "/download ", 10) == 0) {

        char *end;
        unsigned long id = strtoul(command + 10, &end, 10);

        if (end == command + 10 ||
            *end != '\0' ||
            id > UINT32_MAX) {

            printf("Usage: /download FILE_ID\n");
            return 1;
        }

        start_download((uint32_t)id);

        return 1;
    }

    return 0;
}

void files_cleanup(void)
{
    if (download_output != NULL) {
        fclose(download_output);
        download_output = NULL;
    }

    downloading = 0;

    memset(pending_chunks, 0, sizeof(pending_chunks));
    memset(attempted_sources, 0, sizeof(attempted_sources));

    original_source_count = 0;
    remote_count = 0;

    distribution_count = 0;
    distribution_position = 0;
    distribution_waiting = 0;

    local_peer_id = 0;

    total_chunks = 0;
    download_size = 0;

    file_transfer_reset();
    file_catalog_cleanup();

    printf("[FILES] File-sharing modules cleaned up.\n");
}

void files_announce_to_peer(const struct sockaddr_in *peer)
{
    if (peer == NULL)
        return;

    struct sockaddr_in destination = *peer;

    reliability_send(
        &destination,
        FILE_LIST,
        FILE_LIST_REQUEST,
        NULL,
        0
    );
}

void files_announce_to_all_peers(void)
{
    struct sockaddr_in peers[MAX_PEERS];

    int count = membership_copy_active_peers(peers, MAX_PEERS);

    for (int i = 0; i < count; i++)
        send_file_list(&peers[i]);
}

/* Check timeouts independently for every pending chunk. */
void files_tick(void)
{
    if (!downloading)
        return;

    int timed_out = 0;

    for (int i = 0; i < DOWNLOAD_WINDOW_SIZE; i++) {

        if (!pending_chunks[i].active)
            continue;

        if (difftime(
                time(NULL),
                pending_chunks[i].request_time) >=
                CHUNK_REQUEST_TIMEOUT) {

            printf(
                "\n[FILES] Chunk %u request timed out. "
                "Trying another source...\n",
                pending_chunks[i].chunk_index
            );

            pending_chunks[i].active = 0;
            timed_out = 1;
        }
    }

    if (timed_out) {

        int result = request_next_chunk();

        if (result == 1) {

            finish_download();

        } else if (result < 0) {

            printf("[FILES] Download stopped: no available source.\n");

            if (download_output != NULL)
                fclose(download_output);

            download_output = NULL;
            downloading = 0;

            memset(pending_chunks, 0, sizeof(pending_chunks));
        }
    }
}
