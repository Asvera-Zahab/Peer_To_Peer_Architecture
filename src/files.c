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
#include <errno.h>
#include <arpa/inet.h>
#include <ctype.h>
#include <time.h>
#include <pthread.h>
#include <sys/stat.h>

#define MAX_REMOTE_FILES 32
#define FILE_LIST_REQUEST 1
#define MAP_SIZE ((MAX_PAYLOAD - 14) * 8)
#define BITMAP_BYTES ((MAX_CHUNKS_PER_FILE + 7) / 8)

/* Raise to 16 only after raising net.core.rmem_max (see notes). */
#define DOWNLOAD_WINDOW_SIZE        8
#define CHUNK_REQUEST_TIMEOUT_MS    4000
#define DOWNLOAD_STALL_TIMEOUT_MS   30000
#define SOURCE_BLOCK_MS             10000
#define PUMP_INTERVAL_MS            500
#define PROGRESS_INTERVAL_MS        200
#define ANNOUNCE_INTERVAL_MS        500

#define DISTRIBUTION_WINDOW         8
#define DISTRIBUTION_TIMEOUT_MS     4000
#define DISTRIBUTION_MAX_TRIES      5
#define ASSIGN_BATCH                300   /* 4 + 300*4 = 1204 bytes */

/* Join-time chunk takeover */
#define JOIN_SYNC_INTERVAL_MS   3000
#define JOIN_SYNC_WINDOW_MS     30000
#define TAKEOVER_DELAY_MS       4000
#define TAKEOVER_RETRY_MS       3000
#define TAKEOVER_MAX_TRIES      5
#define MIN_GROUP_SIZE          4

/* ------------------------------------------------------------------ */
/* Types and state                                                     */
/* ------------------------------------------------------------------ */

typedef struct {
    struct sockaddr_in address;
    unsigned char map[BITMAP_BYTES];
    int timeouts;
    long long blocked_until_ms;
    uint32_t chunks_received;  
} FileSource;

typedef struct {
    uint32_t id;
    uint64_t size;
    uint32_t total_chunks;
    char name[MAX_FILENAME + 1];
    char author[MAX_NAME_LENGTH + 1];

    FileSource sources[MAX_PEERS];
    int source_count;

    unsigned char have[BITMAP_BYTES];    /* chunks stored on this peer   */
    unsigned char queued[BITMAP_BYTES];  /* chunks assigned to this peer */
    uint32_t have_count;

    int dirty;                           /* new chunks not yet announced */
    uint32_t dirty_lo, dirty_hi;         /* [lo, hi)                     */
    long long last_announce_ms;

    int assigned;                /* got CHUNK_ASSIGN or shared it ourselves */
    int takeover_done;
    int takeover_tries;
    long long first_seen_ms;
    long long last_takeover_ms;
} RemoteFile;

typedef struct {
    int active;
    uint32_t chunk_index;
    int source_index;
    long long request_ms;
} PendingChunk;

typedef struct {
    uint32_t file_id;
    uint32_t chunk_index;
    struct sockaddr_in source;
    int state;               /* 0 queued, 1 requested, 2 finished */
    int tries;
    long long request_ms;
} DistributionItem;

static pthread_mutex_t files_lock = PTHREAD_MUTEX_INITIALIZER;

static RemoteFile remote_files[MAX_REMOTE_FILES];
static int remote_count = 0;

static uint32_t local_peer_id;
static char local_username[MAX_NAME_LENGTH + 1];

static uint32_t original_source_ids[MAX_REMOTE_FILES];
static int original_source_count = 0;

/* Active download */
static uint32_t downloading = 0;
static uint32_t total_chunks = 0;
static uint64_t download_size = 0;
static char download_path[MAX_FILEPATH];
static FILE* download_output = NULL;
static uint32_t scan_start = 0;
static int next_source_index = 0;
static int download_ready = 0;
static long long last_progress_ms = 0;
static long long last_pump_ms = 0;
static long long last_print_ms = 0;

static PendingChunk pending_chunks[DOWNLOAD_WINDOW_SIZE];
static unsigned char chunk_pending[MAX_CHUNKS_PER_FILE];
static uint32_t attempted_sources[MAX_CHUNKS_PER_FILE];

/* Chunks assigned to us by a sharer (or taken over after joining) */
static DistributionItem distribution_queue[MAX_CHUNKS_PER_FILE];
static int distribution_count = 0;
static int distribution_head = 0;
static int distribution_next = 0;
static int distribution_inflight = 0;

/* Join-time sync */
static long long sync_until_ms = 0;
static long long last_sync_ms = 0;
static int pick_rr = 0;

/* ------------------------------------------------------------------ */
/* Small helpers                                                       */
/* ------------------------------------------------------------------ */

static long long now_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static int bit_get(const unsigned char* m, uint32_t i)
{
    return (m[i >> 3] >> (i & 7)) & 1;
}

static void bit_set(unsigned char* m, uint32_t i)
{
    m[i >> 3] |= (unsigned char)(1u << (i & 7));
}

static void bit_clear(unsigned char* m, uint32_t i)
{
    m[i >> 3] &= (unsigned char)~(1u << (i & 7));
}

static void put32(unsigned char* p, uint32_t v)
{
    v = htonl(v);
    memcpy(p, &v, 4);
}

static uint32_t get32(const unsigned char* p)
{
    uint32_t v;
    memcpy(&v, p, 4);
    return ntohl(v);
}

static void put16(unsigned char* p, uint16_t v)
{
    v = htons(v);
    memcpy(p, &v, 2);
}

static uint16_t get16(const unsigned char* p)
{
    uint16_t v;
    memcpy(&v, p, 2);
    return ntohs(v);
}

static int same_addr(const struct sockaddr_in* a, const struct sockaddr_in* b)
{
    return a->sin_addr.s_addr == b->sin_addr.s_addr &&
        a->sin_port == b->sin_port;
}

static RemoteFile* find_remote_file(uint32_t id)
{
    for (int i = 0; i < remote_count; i++)
        if (remote_files[i].id == id)
            return &remote_files[i];
    return NULL;
}

static RemoteFile* add_remote_file(uint32_t id)
{
    RemoteFile* file = find_remote_file(id);

    if (file != NULL)
        return file;

    if (remote_count >= MAX_REMOTE_FILES)
        return NULL;

    file = &remote_files[remote_count++];
    memset(file, 0, sizeof(*file));
    file->id = id;
    return file;
}

static FileSource* get_source(RemoteFile* f,
    const struct sockaddr_in* addr,
    int create)
{
    for (int i = 0; i < f->source_count; i++)
        if (same_addr(&f->sources[i].address, addr))
            return &f->sources[i];

    if (!create || f->source_count >= MAX_PEERS)
        return NULL;

    FileSource* s = &f->sources[f->source_count++];
    memset(s, 0, sizeof(*s));
    s->address = *addr;
    return s;
}

/* Record that a chunk is now stored locally and needs announcing. */
static void mark_have(RemoteFile* f, uint32_t chunk)
{
    if (chunk >= f->total_chunks || bit_get(f->have, chunk))
        return;

    bit_set(f->have, chunk);
    f->have_count++;

    if (!f->dirty) {
        f->dirty = 1;
        f->dirty_lo = chunk;
        f->dirty_hi = chunk + 1;
    }
    else {
        if (chunk < f->dirty_lo) f->dirty_lo = chunk;
        if (chunk + 1 > f->dirty_hi) f->dirty_hi = chunk + 1;
    }
}

/* One-time scan of the storage directory (no per-chunk stat calls). */
static void sync_have_from_disk(RemoteFile* f)
{
    StoredChunk probe;
    size_t n = file_storage_list(&probe, 1);

    if (n == 0)
        return;

    StoredChunk* list = malloc(n * sizeof(StoredChunk));

    if (list == NULL)
        return;

    size_t got = file_storage_list(list, n);

    if (got > n)
        got = n;

    for (size_t i = 0; i < got; i++) {
        if (list[i].file_id == f->id &&
            list[i].chunk_index < f->total_chunks &&
            !bit_get(f->have, list[i].chunk_index)) {

            bit_set(f->have, list[i].chunk_index);
            f->have_count++;
        }
    }

    free(list);
}

static int original_source_enabled(uint32_t file_id)
{
    for (int i = 0; i < original_source_count; i++)
        if (original_source_ids[i] == file_id)
            return 1;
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

static uint32_t get_peer_id(const struct sockaddr_in* address)
{
    Peer peers[MAX_PEERS];
    int count = membership_copy_active_peer_info(peers, MAX_PEERS);

    for (int i = 0; i < count; i++)
        if (same_addr(&peers[i].address, address))
            return peers[i].id;

    return 0;
}

/* Pick an active source that holds the chunk (round-robin). */
static int pick_source(RemoteFile* f, uint32_t chunk,
    struct sockaddr_in* out)
{
    for (int k = 0; k < f->source_count; k++) {
        int idx = (pick_rr + k) % f->source_count;
        FileSource* s = &f->sources[idx];

        if (!bit_get(s->map, chunk))
            continue;

        if (get_peer_id(&s->address) == 0)   /* not an active peer */
            continue;

        *out = s->address;
        pick_rr = idx + 1;
        return 1;
    }

    return 0;
}

static void check_replication_complete(uint32_t file_id)
{
    const SharedFile* file = file_catalog_find(file_id);

    if (file == NULL || !original_source_enabled(file_id))
        return;

    for (uint32_t i = 0; i < file->total_chunks; i++) {
        ChunkInfo info;

        if (file_catalog_get_chunk(file_id, i, &info) != 0 ||
            info.replica_count < MAX_REPLICAS)
            return;
    }

    disable_original_source(file_id);
}

static int send_chunk_request(const struct sockaddr_in* dst,
    uint32_t file_id, uint32_t chunk)
{
    unsigned char payload[8];
    struct sockaddr_in d = *dst;

    put32(payload, file_id);
    put32(payload + 4, chunk);

    return reliability_send(&d, CHUNK_REQUEST, 0,
        payload, sizeof(payload)) < 0 ? -1 : 0;
}

static void request_file_list(const struct sockaddr_in* peer)
{
    struct sockaddr_in d = *peer;
    reliability_send(&d, FILE_LIST, FILE_LIST_REQUEST, NULL, 0);
}

/* ------------------------------------------------------------------ */
/* Advertising what we hold                                            */
/* ------------------------------------------------------------------ */

/* Send the map for chunks [lo, hi) of one file. */
static void send_map_range(const struct sockaddr_in* peer,
    const RemoteFile* f,
    uint32_t lo, uint32_t hi)
{
    for (uint32_t start = lo; start < hi;) {

        uint32_t count = hi - start;

        if (count > MAP_SIZE)
            count = MAP_SIZE;

        size_t map_bytes = (count + 7) / 8;
        unsigned char payload[MAX_PAYLOAD] = { 0 };

        put32(payload, f->id);
        put32(payload + 4, f->total_chunks);
        put32(payload + 8, start);
        put16(payload + 12, (uint16_t)count);

        for (uint32_t i = 0; i < count; i++)
            if (bit_get(f->have, start + i))
                payload[14 + i / 8] |= (unsigned char)(1u << (i % 8));

        struct sockaddr_in dst = *peer;

        reliability_send(&dst, CHUNK_MAP, 0, payload,
            (uint16_t)(14 + map_bytes));

        start += count;
    }
}

static void send_file_info(const struct sockaddr_in* peer,
    const RemoteFile* f)
{
    unsigned char payload[MAX_PAYLOAD];

    size_t name_length = strlen(f->name);
    size_t author_length = strlen(f->author);
    size_t length = 18 + name_length + author_length;

    if (name_length == 0 || author_length == 0 || length > sizeof(payload))
        return;

    put32(payload, f->id);
    put32(payload + 4, (uint32_t)(f->size >> 32));
    put32(payload + 8, (uint32_t)f->size);
    put32(payload + 12, f->total_chunks);

    payload[16] = (unsigned char)name_length;
    payload[17] = (unsigned char)author_length;

    memcpy(payload + 18, f->name, name_length);
    memcpy(payload + 18 + name_length, f->author, author_length);

    struct sockaddr_in dst = *peer;

    reliability_send(&dst, FILE_LIST, 0, payload, (uint16_t)length);

    if (f->have_count > 0)
        send_map_range(peer, f, 0, f->total_chunks);
}

static void send_file_list(const struct sockaddr_in* peer)
{
    for (int i = 0; i < remote_count; i++) {
        const RemoteFile* f = &remote_files[i];

        if (f->have_count > 0 || file_catalog_find(f->id) != NULL)
            send_file_info(peer, f);
    }
}

static void announce_to_all_peers(void)
{
    struct sockaddr_in peers[MAX_PEERS];
    int count = membership_copy_active_peers(peers, MAX_PEERS);

    for (int i = 0; i < count; i++)
        send_file_list(&peers[i]);
}

/* Batched announcement of newly stored chunks (replaces one packet per
   chunk per peer). */
static void flush_announcements(long long now)
{
    for (int i = 0; i < remote_count; i++) {
        RemoteFile* f = &remote_files[i];

        if (!f->dirty || now - f->last_announce_ms < ANNOUNCE_INTERVAL_MS)
            continue;

        struct sockaddr_in peers[MAX_PEERS];
        int count = membership_copy_active_peers(peers, MAX_PEERS);

        for (int j = 0; j < count; j++)
            send_map_range(&peers[j], f, f->dirty_lo, f->dirty_hi);

        f->dirty = 0;
        f->last_announce_ms = now;
    }
}

/* ------------------------------------------------------------------ */
/* Distribution: sharer side                                           */
/* ------------------------------------------------------------------ */

static void send_assignments(const struct sockaddr_in* dst,
    uint32_t file_id,
    const uint32_t* list, int count)
{
    unsigned char payload[MAX_PAYLOAD];
    struct sockaddr_in d = *dst;

    put32(payload, file_id);

    for (int i = 0; i < count; i++)
        put32(payload + 4 + 4 * i, list[i]);

    if (reliability_send(&d, CHUNK_ASSIGN, 0, payload,
        (uint16_t)(4 + 4 * count)) < 0)
        printf("[DISTRIBUTION] Could not send assignments (send queue full).\n");
}

static void distribute_file_chunks(const SharedFile* file)
{
    RemoteFile* rf = find_remote_file(file->file_id);

    if (rf == NULL)
        return;

    Peer peers[MAX_PEERS + 1];
    memset(peers, 0, sizeof(peers));

    peers[0].id = local_peer_id;

    int n = membership_copy_active_peer_info(&peers[1], MAX_PEERS) + 1;

    if (n < 4) {
        printf("[DISTRIBUTION] At least four peers are required.\n");
        return;
    }

    printf("\n[DISTRIBUTION] Distributing %s across %d peers.\n",
        file->filename, n);

    /* 1. One batched assignment message per target peer. */
    for (int t = 1; t < n; t++) {
        uint32_t list[ASSIGN_BATCH];
        int k = 0;

        for (uint32_t c = 0; c < file->total_chunks; c++) {
            int first = (int)(c % (uint32_t)n);
            int second = (first + 1) % n;

            if (first != t && second != t)
                continue;

            list[k++] = c;

            if (k == ASSIGN_BATCH) {
                send_assignments(&peers[t].address, file->file_id, list, k);
                k = 0;
            }
        }

        if (k > 0)
            send_assignments(&peers[t].address, file->file_id, list, k);
    }

    /* 2. Store our own share of the chunks. */
    unsigned char data[TRANSFER_CHUNK_SIZE];

    for (uint32_t c = 0; c < file->total_chunks; c++) {
        int first = (int)(c % (uint32_t)n);
        int second = (first + 1) % n;

        if (first != 0 && second != 0)
            continue;

        if (!bit_get(rf->have, c)) {
            size_t length = 0;

            if (file_catalog_read_chunk(file->file_id, c, data,
                sizeof(data), &length) != 0 ||
                file_storage_store(file->file_id, c, data, length) != 0) {

                printf("[DISTRIBUTION] Failed to store local chunk %u.\n", c);
                continue;
            }

            mark_have(rf, c);
        }

        file_catalog_assign_replica(file->file_id, c, local_peer_id);
    }

    printf("[DISTRIBUTION] Chunk assignments sent.\n");
}

/* ------------------------------------------------------------------ */
/* Distribution: receiver side (pipelined)                             */
/* ------------------------------------------------------------------ */

static void pump_distribution(void)
{
    while (distribution_head < distribution_count &&
        distribution_queue[distribution_head].state == 2)
        distribution_head++;

    while (distribution_inflight < DISTRIBUTION_WINDOW &&
        distribution_next < distribution_count) {

        DistributionItem* it = &distribution_queue[distribution_next];
        RemoteFile* rf = find_remote_file(it->file_id);

        if (rf == NULL)
            break;      /* FILE_LIST not received yet; retried every tick */

        if (it->chunk_index >= rf->total_chunks ||
            bit_get(rf->have, it->chunk_index)) {

            it->state = 2;
            distribution_next++;
            continue;
        }

        if (send_chunk_request(&it->source, it->file_id,
            it->chunk_index) != 0)
            break;

        it->state = 1;
        it->tries = 1;
        it->request_ms = now_ms();
        distribution_inflight++;
        distribution_next++;
    }

    while (distribution_head < distribution_count &&
        distribution_queue[distribution_head].state == 2)
        distribution_head++;

    if (distribution_count > 0 && distribution_head == distribution_count) {
        printf("[DISTRIBUTION] All assigned chunks received!\n");

        distribution_count = 0;
        distribution_head = 0;
        distribution_next = 0;
        distribution_inflight = 0;
    }
}

static void distribution_chunk_done(uint32_t file_id, uint32_t chunk)
{
    for (int i = distribution_head;
        i < distribution_next && i < distribution_count; i++) {

        DistributionItem* it = &distribution_queue[i];

        if (it->state == 1 && it->file_id == file_id &&
            it->chunk_index == chunk) {

            it->state = 2;
            distribution_inflight--;
            break;
        }
    }

    pump_distribution();
}

static void tick_distribution(long long now)
{
    for (int i = distribution_head;
        i < distribution_next && i < distribution_count; i++) {

        DistributionItem* it = &distribution_queue[i];

        if (it->state != 1 ||
            now - it->request_ms < DISTRIBUTION_TIMEOUT_MS)
            continue;

        if (it->tries >= DISTRIBUTION_MAX_TRIES) {
            printf("[DISTRIBUTION] Giving up on chunk %u.\n", it->chunk_index);
            it->state = 2;
            distribution_inflight--;
            continue;
        }

        /* After a failed attempt, try a different replica. */
        if (it->tries >= 2) {
            RemoteFile* rf = find_remote_file(it->file_id);
            struct sockaddr_in alt;

            if (rf != NULL && pick_source(rf, it->chunk_index, &alt))
                it->source = alt;
        }

        if (send_chunk_request(&it->source, it->file_id,
            it->chunk_index) == 0) {
            it->tries++;
            it->request_ms = now;
        }
    }

    pump_distribution();
}

/* ------------------------------------------------------------------ */
/* Join-time chunk takeover                                            */
/* ------------------------------------------------------------------ */

typedef struct {
    uint32_t chunk;
    int rep;            /* number of active peers holding the chunk */
    uint32_t tie;       /* deterministic per-peer scatter for equal rarity */
} RareEntry;

static RareEntry rare_list[MAX_CHUNKS_PER_FILE];

static int rare_cmp(const void* a, const void* b)
{
    const RareEntry* x = a;
    const RareEntry* y = b;

    if (x->rep != y->rep)
        return x->rep < y->rep ? -1 : 1;
    if (x->tie != y->tie)
        return x->tie < y->tie ? -1 : 1;
    return 0;
}

/* Rarest-first takeover: store the chunks that the fewest peers hold. */
static void run_takeover(RemoteFile* f, long long now)
{
    Peer peers[MAX_PEERS];
    int m = membership_copy_active_peer_info(peers, MAX_PEERS);
    int n = m + 1;

    if (n < MIN_GROUP_SIZE)
        return;                       /* try again on a later tick */

    f->last_takeover_ms = now;
    f->takeover_tries++;

    /* Which known sources are currently active peers (computed once). */
    int src_active[MAX_PEERS];
    uint32_t src_load[MAX_PEERS];

    for (int s = 0; s < f->source_count; s++) {
        src_active[s] = 0;
        src_load[s] = 0;

        for (int i = 0; i < m; i++) {
            if (same_addr(&peers[i].address, &f->sources[s].address)) {
                src_active[s] = 1;
                break;
            }
        }
    }

    /* My quota: about 2/n of the file, never the whole file. */
    uint32_t target = (2u * f->total_chunks + (uint32_t)n - 1) / (uint32_t)n;
    uint32_t already = 0;
    size_t cand = 0;

    for (uint32_t c = 0; c < f->total_chunks; c++) {

        if (bit_get(f->have, c) || bit_get(f->queued, c)) {
            already++;
            continue;
        }

        int rep = 0;

        for (int s = 0; s < f->source_count; s++)
            if (src_active[s] && bit_get(f->sources[s].map, c))
                rep++;

        if (rep == 0)
            continue;                 /* nobody can serve it right now */

        rare_list[cand].chunk = c;
        rare_list[cand].rep = rep;
        rare_list[cand].tie = (c * 2654435761u) ^ (local_peer_id * 40503u);
        cand++;
    }

    qsort(rare_list, cand, sizeof(RareEntry), rare_cmp);

    uint32_t needed = target > already ? target - already : 0;
    uint32_t queued_now = 0;
    int rarest = cand > 0 ? rare_list[0].rep : 0;

    for (size_t i = 0; i < cand && queued_now < needed; i++) {

        uint32_t c = rare_list[i].chunk;

        if (distribution_count >= MAX_CHUNKS_PER_FILE)
            break;

        /* Least-loaded active holder of this chunk. */
        int best = -1;

        for (int s = 0; s < f->source_count; s++) {
            if (!src_active[s] || !bit_get(f->sources[s].map, c))
                continue;

            if (best < 0 || src_load[s] < src_load[best])
                best = s;
        }

        if (best < 0)
            continue;

        DistributionItem* it = &distribution_queue[distribution_count++];

        it->file_id = f->id;
        it->chunk_index = c;
        it->source = f->sources[best].address;
        it->state = 0;
        it->tries = 0;
        it->request_ms = 0;

        src_load[best]++;
        bit_set(f->queued, c);
        queued_now++;
    }

    uint32_t shortfall = needed > queued_now ? needed - queued_now : 0;

    if (queued_now > 0)
        printf("\n[JOIN] Taking over %u rarest chunks of %s "
            "(rarest held by %d peer%s).\n",
            queued_now, f->name, rarest, rarest == 1 ? "" : "s");

    if (shortfall == 0 || f->takeover_tries >= TAKEOVER_MAX_TRIES) {
        f->takeover_done = 1;

        if (shortfall > 0)
            printf("[JOIN] %u chunks of %s could not be taken over "
                "(no available source).\n", shortfall, f->name);
    }

    pump_distribution();
}

static void tick_takeover(long long now)
{
    for (int i = 0; i < remote_count; i++) {
        RemoteFile* f = &remote_files[i];

        if (f->assigned || f->takeover_done || f->source_count == 0)
            continue;

        if (file_catalog_find(f->id) != NULL)
            continue;

        if (now - f->first_seen_ms < TAKEOVER_DELAY_MS)
            continue;

        if (f->last_takeover_ms != 0 &&
            now - f->last_takeover_ms < TAKEOVER_RETRY_MS)
            continue;

        run_takeover(f, now);
    }
}

static void sync_with_peers(void)
{
    struct sockaddr_in peers[MAX_PEERS];
    int count = membership_copy_active_peers(peers, MAX_PEERS);

    for (int i = 0; i < count; i++)
        request_file_list(&peers[i]);
}

/* ------------------------------------------------------------------ */
/* Downloading                                                         */
/* ------------------------------------------------------------------ */

static void reset_download_state(void)
{
    downloading = 0;
    total_chunks = 0;
    download_size = 0;
    download_ready = 0;
    scan_start = 0;

    memset(pending_chunks, 0, sizeof(pending_chunks));
    memset(chunk_pending, 0, sizeof(chunk_pending));
    memset(attempted_sources, 0, sizeof(attempted_sources));
}

static void abort_download(const char* reason)
{
    printf("\r\033[2K[FILES] Download stopped: %s\n", reason);

    if (download_output != NULL) {
        fclose(download_output);
        download_output = NULL;
        remove(download_path);
    }

    reset_download_state();
}

static void show_download_progress(int force)
{
    long long now = now_ms();

    RemoteFile* file = find_remote_file(downloading);

    if (file == NULL || downloading == 0 || total_chunks == 0)
        return;

    if (!force && now - last_print_ms < PROGRESS_INTERVAL_MS)
        return;

    last_print_ms = now;

    int percent = (int)((file->have_count * 100ULL) / total_chunks);
    int bars = percent / 5;

    char bar[21];

    for (int i = 0; i < 20; i++)
        bar[i] = i < bars ? '#' : '-';

    bar[20] = '\0';

    /* Short name so the whole line stays under ~60 columns. */
    char name[17];
    snprintf(name, sizeof(name), "%.16s", file->name);

    printf("\r\033[2K%-16s [%s] %3d%% %u/%u",
        name, bar, percent, file->have_count, total_chunks);

    fflush(stdout);
}

/* Pick a source that has the chunk and has not been tried yet. */
static int choose_source(RemoteFile* file, uint32_t chunk, long long now)
{
    if (file->source_count == 0)
        return -1;

    for (int pass = 0; pass < 2; pass++) {

        for (int k = 0; k < file->source_count; k++) {
            int idx = (next_source_index + k) % file->source_count;
            FileSource* s = &file->sources[idx];

            if (attempted_sources[chunk] & (1u << idx))
                continue;
            if (!bit_get(s->map, chunk))
                continue;
            if (s->blocked_until_ms > now)
                continue;

            return idx;
        }

        /* Every holder was tried once: start a new round instead of failing. */
        if (attempted_sources[chunk] == 0)
            break;

        attempted_sources[chunk] = 0;
    }

    return -1;
}

/* Keep the request window full. Returns 1 when every chunk is stored. */
static int request_next_chunk(void)
{
    RemoteFile* file = find_remote_file(downloading);

    if (file == NULL)
        return 0;

    while (scan_start < total_chunks && bit_get(file->have, scan_start))
        scan_start++;

    if (scan_start >= total_chunks)
        return 1;

    int pending_count = 0;

    for (int i = 0; i < DOWNLOAD_WINDOW_SIZE; i++)
        if (pending_chunks[i].active)
            pending_count++;

    if (pending_count >= DOWNLOAD_WINDOW_SIZE || file->source_count == 0)
        return 0;

    long long now = now_ms();

    for (uint32_t chunk = scan_start;
        chunk < total_chunks && pending_count < DOWNLOAD_WINDOW_SIZE;
        chunk++) {

        if (bit_get(file->have, chunk) || chunk_pending[chunk])
            continue;

        int idx = choose_source(file, chunk, now);

        if (idx < 0)
            continue;

        int slot = -1;

        for (int i = 0; i < DOWNLOAD_WINDOW_SIZE; i++) {
            if (!pending_chunks[i].active) {
                slot = i;
                break;
            }
        }

        if (slot < 0)
            break;

        if (send_chunk_request(&file->sources[idx].address,
            downloading, chunk) != 0)
            break;      /* send queue full: try again on the next tick */

        attempted_sources[chunk] |= (1u << idx);
        chunk_pending[chunk] = 1;

        pending_chunks[slot].active = 1;
        pending_chunks[slot].chunk_index = chunk;
        pending_chunks[slot].source_index = idx;
        pending_chunks[slot].request_ms = now;

        next_source_index = (idx + 1) % file->source_count;
        pending_count++;
    }

    show_download_progress(0);

    return 0;
}

static void release_pending(uint32_t chunk)
{
    chunk_pending[chunk] = 0;

    for (int i = 0; i < DOWNLOAD_WINDOW_SIZE; i++) {
        if (pending_chunks[i].active &&
            pending_chunks[i].chunk_index == chunk) {

            pending_chunks[i].active = 0;
            break;
        }
    }
}

/* Print how many chunks each peer delivered during this download. */
static void print_source_report(RemoteFile *f)
{
    Peer peers[MAX_PEERS];
    int n = membership_copy_active_peer_info(peers, MAX_PEERS);
    int contributors = 0;
    uint32_t total = 0;

    printf("\n===== DOWNLOAD SOURCES: %s =====\n", f->name);

    for (int s = 0; s < f->source_count; s++) {
        FileSource *src = &f->sources[s];

        if (src->chunks_received == 0)
            continue;

        const char *name = "(offline now)";
        char ip[INET_ADDRSTRLEN];

        for (int i = 0; i < n; i++)
            if (same_addr(&peers[i].address, &src->address))
                name = peers[i].name;

        inet_ntop(AF_INET, &src->address.sin_addr, ip, sizeof(ip));

        printf("  %-14s %s:%u -> %u chunks (%u%%)\n",
               name, ip, ntohs(src->address.sin_port),
               src->chunks_received,
               f->total_chunks ? src->chunks_received * 100 / f->total_chunks : 0);

        contributors++;
        total += src->chunks_received;
    }

    printf("  Distinct source peers: %d | chunks fetched from peers: %u of %u\n",
           contributors, total, f->total_chunks);
    printf("=====================================\n");
}

/* Reconstruct the file from stored chunks (called from files_tick). */
static void finish_download(void)
{
    unsigned char chunk[TRANSFER_CHUNK_SIZE];
    uint64_t remaining = download_size;

    if (download_output == NULL) {
        reset_download_state();
        return;
    }

    for (uint32_t i = 0; i < total_chunks; i++) {

        size_t bytes_read = 0;

        if (file_storage_load(downloading, i, chunk,
            sizeof(chunk), &bytes_read) != 0) {
            abort_download("a chunk is missing during reconstruction");
            return;
        }

        size_t expected = remaining > TRANSFER_CHUNK_SIZE
            ? TRANSFER_CHUNK_SIZE : (size_t)remaining;

        if (bytes_read != expected ||
            fwrite(chunk, 1, bytes_read, download_output) != bytes_read) {
            abort_download("error writing the downloaded file");
            return;
        }

        remaining -= bytes_read;
    }

    if (fclose(download_output) != 0) {
        download_output = NULL;
        abort_download("error closing the downloaded file");
        return;
    }

    download_output = NULL;

    printf("\r\033[2K[SUCCESS] Download complete! Saved to: %s\n",
        download_path);

    {
        RemoteFile *rf = find_remote_file(downloading);
        if (rf != NULL)
            print_source_report(rf);
    }

    reset_download_state();
}

static int start_download(uint32_t file_id)
{
    if (downloading != 0) {
        printf("[FILES] Another download is already in progress.\n");
        return -1;
    }

    RemoteFile* file = find_remote_file(file_id);

    if (file == NULL) {
        printf("[FILES] File ID %u is not in the remote file list.\n", file_id);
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

    int result = snprintf(peer_directory, sizeof(peer_directory),
        "downloads/%s", local_username);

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

    result = snprintf(path, sizeof(path), "%s/%s", peer_directory, safe_name);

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

    reset_download_state();
    for (int s = 0; s < file->source_count; s++)
        file->sources[s].chunks_received = 0;

    downloading = file_id;
    total_chunks = file->total_chunks;
    download_size = file->size;
    last_progress_ms = now_ms();
    last_pump_ms = last_progress_ms;

    printf("[FILES] Starting download: %s (%u chunks).\n",
        file->name, total_chunks);

    if (request_next_chunk() == 1)
        download_ready = 1;

    return 0;
}

static void tick_download(long long now)
{
    if (download_ready) {
        finish_download();
        return;
    }

    RemoteFile* file = find_remote_file(downloading);
    int timed_out = 0;

    for (int i = 0; i < DOWNLOAD_WINDOW_SIZE; i++) {
        PendingChunk* p = &pending_chunks[i];

        if (!p->active || now - p->request_ms < CHUNK_REQUEST_TIMEOUT_MS)
            continue;

        if (file != NULL && p->source_index < file->source_count) {
            FileSource* s = &file->sources[p->source_index];

            if (++s->timeouts >= 3) {
                s->blocked_until_ms = now + SOURCE_BLOCK_MS;
                s->timeouts = 0;
            }
        }

        chunk_pending[p->chunk_index] = 0;
        p->active = 0;
        timed_out++;
    }

    if (now - last_progress_ms > DOWNLOAD_STALL_TIMEOUT_MS) {
        abort_download("no progress for 30 seconds; no reachable peer "
            "holds the missing chunks");
        return;
    }

    if (timed_out || now - last_pump_ms >= PUMP_INTERVAL_MS) {
        last_pump_ms = now;

        if (request_next_chunk() == 1)
            download_ready = 1;
    }

    show_download_progress(0);
}

/* ------------------------------------------------------------------ */
/* Public API                                                          */
/* ------------------------------------------------------------------ */

int files_init(uint32_t peer_id, const char* username)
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

static int handle_packet_locked(const unsigned char* packet,
    size_t packet_length,
    const struct sockaddr_in* sender)
{
    if (packet == NULL || sender == NULL ||
        packet_length < HEADER_SIZE || packet_length > MAX_PACKET_SIZE)
        return -1;

    PacketHeader header;

    if (!validate_packet((unsigned char*)packet,
        (int)packet_length, &header))
        return -1;

    const unsigned char* payload = packet + HEADER_SIZE;

    /* ---------------- FILE_LIST ---------------- */
    if (header.type == FILE_LIST) {

        if (header.flags & FILE_LIST_REQUEST) {
            send_file_list(sender);
            return 1;
        }

        if (header.length < 18)
            return -1;

        uint32_t file_id = get32(payload);

        uint64_t file_size = ((uint64_t)get32(payload + 4) << 32) |
            get32(payload + 8);

        uint32_t chunks = get32(payload + 12);

        uint8_t name_length = payload[16];
        uint8_t author_length = payload[17];

        if (name_length == 0 || author_length == 0 ||
            author_length > MAX_NAME_LENGTH ||
            header.length != 18 + name_length + author_length ||
            chunks == 0 || chunks > MAX_CHUNKS_PER_FILE)
            return -1;

        RemoteFile* file = find_remote_file(file_id);
        int is_new = (file == NULL);

        if (is_new) {
            file = add_remote_file(file_id);

            if (file == NULL)
                return -1;

            file->size = file_size;
            file->total_chunks = chunks;

            memcpy(file->name, payload + 18, name_length);
            file->name[name_length] = '\0';

            memcpy(file->author, payload + 18 + name_length, author_length);
            file->author[author_length] = '\0';

            sync_have_from_disk(file);

            file->first_seen_ms = now_ms();

            /* If a sharer already assigned chunks to us, no takeover. */
            for (int q = 0; q < distribution_count; q++) {
                if (distribution_queue[q].file_id == file_id) {
                    file->assigned = 1;
                    break;
                }
            }

            printf("[FILES] Remote file available: %s (Author: %s, ID: %u)\n",
                file->name, file->author, file->id);
        }
        else if (file->total_chunks != chunks) {
            return -1;
        }

        get_source(file, sender, 1);

        return 1;
    }

    /* ---------------- CHUNK_MAP ---------------- */
    if (header.type == CHUNK_MAP) {

        if (header.length < 14)
            return -1;

        uint32_t file_id = get32(payload);
        uint32_t chunks = get32(payload + 4);
        uint32_t start = get32(payload + 8);
        uint16_t count = get16(payload + 12);

        size_t map_bytes = ((size_t)count + 7) / 8;

        if (count == 0 || count > MAP_SIZE ||
            header.length != 14 + map_bytes ||
            chunks > MAX_CHUNKS_PER_FILE ||
            start > chunks || count > chunks - start)
            return -1;

        RemoteFile* file = find_remote_file(file_id);

        if (file == NULL || file->total_chunks != chunks)
            return -1;

        FileSource* source = get_source(file, sender, 1);

        if (source == NULL)
            return -1;

        for (uint32_t i = 0; i < count; i++) {
            if (payload[14 + i / 8] & (1u << (i % 8)))
                bit_set(source->map, start + i);
            else
                bit_clear(source->map, start + i);
        }

        /* Replica confirmation for files we originally shared. */
        if (file_catalog_find(file_id) != NULL) {
            uint32_t peer_id = get_peer_id(sender);

            if (peer_id != 0) {
                for (uint32_t i = 0; i < count; i++)
                    if (payload[14 + i / 8] & (1u << (i % 8)))
                        file_catalog_assign_replica(file_id, start + i, peer_id);

                check_replication_complete(file_id);
            }
        }

        return 1;
    }

    /* ---------------- CHUNK_ANNOUNCE (single chunk, still accepted) ------ */
    if (header.type == CHUNK_ANNOUNCE) {

        if (header.length != 8)
            return -1;

        uint32_t file_id = get32(payload);
        uint32_t chunk_index = get32(payload + 4);

        RemoteFile* file = find_remote_file(file_id);

        if (file == NULL || chunk_index >= file->total_chunks)
            return -1;

        FileSource* source = get_source(file, sender, 1);

        if (source == NULL)
            return -1;

        bit_set(source->map, chunk_index);

        if (file_catalog_find(file_id) != NULL) {
            uint32_t peer_id = get_peer_id(sender);

            if (peer_id != 0) {
                file_catalog_assign_replica(file_id, chunk_index, peer_id);
                check_replication_complete(file_id);
            }
        }

        return 1;
    }

    /* ---------------- CHUNK_ASSIGN (batched: file_id + N indices) -------- */
    if (header.type == CHUNK_ASSIGN) {

        if (header.length < 8 || (header.length - 4) % 4 != 0)
            return -1;

        uint32_t file_id = get32(payload);
        int count = (header.length - 4) / 4;

        RemoteFile* file = find_remote_file(file_id);

        if (file != NULL)
            file->assigned = 1;

        if (file == NULL)
            request_file_list(sender);

        for (int i = 0; i < count; i++) {
            uint32_t idx = get32(payload + 4 + 4 * i);

            if (file != NULL) {
                if (idx >= file->total_chunks ||
                    bit_get(file->have, idx) ||
                    bit_get(file->queued, idx))
                    continue;

                bit_set(file->queued, idx);
            }

            if (distribution_count >= MAX_CHUNKS_PER_FILE) {
                printf("[DISTRIBUTION] Assignment queue is full.\n");
                break;
            }

            DistributionItem* item = &distribution_queue[distribution_count++];

            item->file_id = file_id;
            item->chunk_index = idx;
            item->source = *sender;
            item->state = 0;
            item->tries = 0;
            item->request_ms = 0;
        }

        pump_distribution();

        return 1;
    }

    /* ---------------- CHUNK_REQUEST ---------------- */
    if (header.type == CHUNK_REQUEST) {

        uint32_t file_id;
        uint32_t chunk_index;

        if (file_transfer_decode_request(payload, header.length,
            &file_id, &chunk_index) != 0)
            return -1;

        unsigned char chunk[TRANSFER_CHUNK_SIZE];
        size_t chunk_length = 0;

        if (file_storage_load(file_id, chunk_index, chunk,
            sizeof(chunk), &chunk_length) != 0) {

            if (!original_source_enabled(file_id) ||
                file_catalog_read_chunk(file_id, chunk_index, chunk,
                    sizeof(chunk), &chunk_length) != 0)
                return -1;
        }

        uint16_t fragment_count = file_transfer_fragment_count(chunk_length);

        if (fragment_count == 0)
            return -1;

        struct sockaddr_in destination = *sender;

        for (uint16_t i = 0; i < fragment_count; i++) {

            unsigned char fragment[FRAGMENT_HEADER_SIZE + FRAGMENT_DATA_SIZE];

            int fragment_length = file_transfer_build_fragment(
                file_id, chunk_index, chunk, chunk_length,
                i, fragment, sizeof(fragment));

            if (fragment_length < 0)
                return -1;

            /* If the send queue is full the requester simply times out
               and asks again / asks another source. */
            if (reliability_send(&destination, CHUNK_DATA, 0, fragment,
                (uint16_t)fragment_length) < 0)
                return -1;
        }

        return 1;
    }

    /* ---------------- CHUNK_DATA ---------------- */
    if (header.type == CHUNK_DATA) {

        /* Drop late/duplicate fragments of chunks we already hold, so they
           do not consume reassembly slots. */
        if (header.length >= 8) {
            RemoteFile* known = find_remote_file(get32(payload));
            uint32_t ci = get32(payload + 4);

            if (known != NULL && ci < known->total_chunks &&
                bit_get(known->have, ci))
                return 1;
        }

        unsigned char completed_chunk[TRANSFER_CHUNK_SIZE];
        size_t completed_length = 0;
        uint32_t file_id;
        uint32_t chunk_index;

        int result = file_transfer_accept_fragment(
            payload, header.length, completed_chunk,
            sizeof(completed_chunk), &completed_length,
            &file_id, &chunk_index);

        if (result < 0)
            return -1;

        if (result == 0)
            return 1;

        RemoteFile* file = find_remote_file(file_id);

        if (file == NULL || chunk_index >= file->total_chunks)
            return -1;

        size_t expected = (chunk_index == file->total_chunks - 1)
            ? (size_t)(file->size - (uint64_t)(file->total_chunks - 1) *
                TRANSFER_CHUNK_SIZE)
            : TRANSFER_CHUNK_SIZE;

        if (completed_length != expected)
            return -1;

        if (!bit_get(file->have, chunk_index)) {

            if (file_storage_store(file_id, chunk_index,
                completed_chunk, completed_length) != 0) {
                printf("[FILES] Could not store completed chunk.\n");
                return -1;
            }

            mark_have(file, chunk_index);
        }

        FileSource* src = get_source(file, sender, 0);

        if (src != NULL){
            src->timeouts = 0;
            src->chunks_received++;
        }

        if (downloading == file_id && !download_ready) {
            release_pending(chunk_index);
            last_progress_ms = now_ms();

            if (request_next_chunk() == 1)
                download_ready = 1;      /* finished from files_tick() */
        }

        distribution_chunk_done(file_id, chunk_index);

        return 1;
    }

    return 0;
}

int files_handle_packet(const unsigned char* packet,
    size_t packet_length,
    const struct sockaddr_in* sender)
{
    pthread_mutex_lock(&files_lock);
    int r = handle_packet_locked(packet, packet_length, sender);
    pthread_mutex_unlock(&files_lock);
    return r;
}

//////____________________________________________________________________________________________________________________________________________________________________-
static const char* peer_name_of(const struct sockaddr_in* a,
    const Peer* peers, int n)
{
    for (int i = 0; i < n; i++)
        if (same_addr(&peers[i].address, a))
            return peers[i].name;
    return NULL;                       /* not an active peer */
}

/* Show which active peers hold each chunk (as far as we know). */
static void show_chunk_map(RemoteFile* f, int full)
{
    Peer peers[MAX_PEERS];
    int n = membership_copy_active_peer_info(peers, MAX_PEERS);

    uint32_t hist[MAX_PEERS + 2] = { 0 };   /* hist[r] = chunks with r copies */
    uint32_t per_src[MAX_PEERS] = { 0 };
    uint32_t mine = 0;

    printf("\n===== CHUNK MAP: %s (ID %u, %u chunks) =====\n",
        f->name, f->id, f->total_chunks);

    for (uint32_t c = 0; c < f->total_chunks; c++) {
        char line[256];
        int len = 0, reps = 0;

        line[0] = '\0';

        if (bit_get(f->have, c)) {
            len += snprintf(line + len, sizeof(line) - len, " %s(me)",
                local_username);
            reps++;
            mine++;
        }

        for (int s = 0; s < f->source_count; s++) {
            const char* name;

            if (!bit_get(f->sources[s].map, c))
                continue;

            name = peer_name_of(&f->sources[s].address, peers, n);

            if (name == NULL)
                continue;

            if (len < (int)sizeof(line) - 40)
                len += snprintf(line + len, sizeof(line) - len, " %s", name);

            per_src[s]++;
            reps++;
        }

        hist[reps]++;

        if (full)
            printf("chunk %4u [%d]:%s\n", c, reps, reps ? line : " NONE");
    }

    printf("\nCopies per chunk:\n");

    for (int r = 0; r <= n + 1 && r < MAX_PEERS + 2; r++)
        if (hist[r] > 0)
            printf("  %d cop%s: %u chunks\n", r, r == 1 ? "y" : "ies", hist[r]);

    printf("\nChunks held per peer:\n");
    printf("  %-16s %u (%u%%)\n", local_username, mine,
        f->total_chunks ? mine * 100 / f->total_chunks : 0);

    for (int s = 0; s < f->source_count; s++) {
        const char* name = peer_name_of(&f->sources[s].address, peers, n);

        if (name != NULL)
            printf("  %-16s %u (%u%%)\n", name, per_src[s],
                f->total_chunks ? per_src[s] * 100 / f->total_chunks : 0);
    }

    printf("=============================================\n");
}
////______________________________________________________________________________________________________________________________________________________________________
static int handle_command_locked(const char* command)
{
    if (command == NULL)
        return 0;

    /* ---------------- /share ---------------- */
    if (strncmp(command, "/share ", 7) == 0) {

        char filepath[MAX_FILEPATH];
        const char* path = command + 7;

        while (isspace((unsigned char)*path))
            path++;

        size_t length = strlen(path);

        while (length > 0 && isspace((unsigned char)path[length - 1]))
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

        uint32_t file_id;

        if (file_catalog_add(filepath, local_username, &file_id) != 0) {
            printf("[FILES] Could not register file.\n");
            return 1;
        }

        const SharedFile* file = file_catalog_find(file_id);

        if (file == NULL)
            return 1;

        Peer peers[MAX_PEERS];
        int peer_count = membership_copy_active_peer_info(peers, MAX_PEERS);

        if (peer_count < 3) {
            printf("[DISTRIBUTION] At least four total peers "
                "(including yourself) must be active.\n");
            return 1;
        }

        RemoteFile* remote = add_remote_file(file_id);

        if (remote == NULL) {
            printf("[FILES] Remote file table is full.\n");
            return 1;
        }

        remote->size = file->file_size;
        remote->total_chunks = file->total_chunks;

        snprintf(remote->name, sizeof(remote->name), "%s", file->filename);
        snprintf(remote->author, sizeof(remote->author), "%s", file->author);

        remote->assigned = 1;
        remote->takeover_done = 1;

        if (!original_source_enabled(file_id) &&
            original_source_count < MAX_REMOTE_FILES)
            original_source_ids[original_source_count++] = file_id;

        printf("[FILES] File registered locally.\n");

        announce_to_all_peers();
        distribute_file_chunks(file);

        return 1;
    }

    /* ---------------- /files ---------------- */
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
            printf("Stored locally: %u\n", remote_files[i].have_count);
            printf("Sources: %d\n", remote_files[i].source_count);
        }

        printf("=====================================\n");
        return 1;
    }


    /* ---------------- /chunks ------------------ */
        /* ---------------- /chunks ---------------- */
    if (strncmp(command, "/chunks ", 8) == 0) {

        unsigned int id;
        char mode[16] = "";

        if (sscanf(command + 8, "%u %15s", &id, mode) < 1) {
            printf("Usage: /chunks FILE_ID [full]\n");
            return 1;
        }

        RemoteFile* f = find_remote_file(id);

        if (f == NULL)
            printf("[FILES] Unknown file ID %u.\n", id);
        else
            show_chunk_map(f, strcmp(mode, "full") == 0);

        return 1;
    }

    /* ---------------- /download ---------------- */
    if (strncmp(command, "/download ", 10) == 0) {

        char* end;
        unsigned long id = strtoul(command + 10, &end, 10);

        if (end == command + 10 || *end != '\0' || id > UINT32_MAX) {
            printf("Usage: /download FILE_ID\n");
            return 1;
        }

        start_download((uint32_t)id);
        return 1;
    }

    return 0;
}

int files_handle_command(const char* command)
{
    pthread_mutex_lock(&files_lock);
    int r = handle_command_locked(command);
    pthread_mutex_unlock(&files_lock);
    return r;
}

void files_announce_to_peer(const struct sockaddr_in* peer)
{
    if (peer == NULL)
        return;

    pthread_mutex_lock(&files_lock);

    sync_until_ms = now_ms() + JOIN_SYNC_WINDOW_MS;
    request_file_list(peer);

    pthread_mutex_unlock(&files_lock);
}

void files_announce_to_all_peers(void)
{
    pthread_mutex_lock(&files_lock);
    announce_to_all_peers();
    pthread_mutex_unlock(&files_lock);
}

/* Called every 100 ms. Everything here is O(window), never O(chunks). */
void files_tick(void)
{
    pthread_mutex_lock(&files_lock);

    long long now = now_ms();

    if (now < sync_until_ms &&
        now - last_sync_ms >= JOIN_SYNC_INTERVAL_MS) {
        last_sync_ms = now;
        sync_with_peers();
    }

    if (downloading != 0)
        tick_download(now);

    tick_takeover(now);
    tick_distribution(now);
    flush_announcements(now);

    pthread_mutex_unlock(&files_lock);
}

void files_cleanup(void)
{
    pthread_mutex_lock(&files_lock);

    if (download_output != NULL) {
        fclose(download_output);
        download_output = NULL;
    }

    reset_download_state();

    original_source_count = 0;
    remote_count = 0;

    distribution_count = 0;
    distribution_head = 0;
    distribution_next = 0;
    distribution_inflight = 0;

    sync_until_ms = 0;
    last_sync_ms = 0;
    pick_rr = 0;

    local_peer_id = 0;

    file_transfer_reset();
    file_catalog_cleanup();

    pthread_mutex_unlock(&files_lock);

    printf("[FILES] File-sharing modules cleaned up.\n");
}