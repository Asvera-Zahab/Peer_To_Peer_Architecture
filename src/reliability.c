#include <stdio.h>
#include <string.h>
#include <pthread.h>
#include <time.h>
#include <arpa/inet.h>

#include "reliability.h"

/* Information about an outgoing packet awaiting ACK */
typedef struct {
    int active;

    struct sockaddr_in destination;

    uint8_t type;
    uint16_t flags;

    uint32_t seq_no;

    unsigned char payload[MAX_PAYLOAD];
    uint16_t payload_length;

    int retries;
    struct timespec last_sent;

} PendingPacket;


/* Sequence number generator for each destination */
typedef struct {
    int active;
    struct sockaddr_in address;
    uint32_t next_seq_no;

} SendSequence;


/* Recently received sequence numbers from each peer */
typedef struct {
    int active;

    uint32_t sender_id;
    struct sockaddr_in address;

    uint32_t recent_sequences[MAX_RECENT_SEQUENCES];
    int sequence_count;
    int next_position;

} ReceivedPeer;


/* Module state */
static int sockfd;
static uint32_t my_id;

static PendingPacket pending[MAX_PENDING_PACKETS];
static SendSequence send_sequences[MAX_TRACKED_PEERS];
static ReceivedPeer received_peers[MAX_TRACKED_PEERS];

static pthread_mutex_t reliability_lock = PTHREAD_MUTEX_INITIALIZER;


/* Get current monotonic time */
static long long current_time_ms(void)
{
    struct timespec now;

    clock_gettime(CLOCK_MONOTONIC, &now);

    return (long long)now.tv_sec * 1000 +
           now.tv_nsec / 1000000;
}


/* Compare two network addresses */
static int same_address(const struct sockaddr_in *a,
                        const struct sockaddr_in *b)
{
    return a->sin_addr.s_addr == b->sin_addr.s_addr &&
           a->sin_port == b->sin_port;
}


/* Find or create a sequence generator for a destination */
static SendSequence *get_send_sequence(
    const struct sockaddr_in *destination)
{
    SendSequence *free_slot = NULL;

    for (int i = 0; i < MAX_TRACKED_PEERS; i++) {

        if (send_sequences[i].active) {

            if (same_address(&send_sequences[i].address,
                             destination))
                return &send_sequences[i];

        } else if (free_slot == NULL) {

            free_slot = &send_sequences[i];
        }
    }

    if (free_slot == NULL)
        return NULL;

    free_slot->active = 1;
    free_slot->address = *destination;
    free_slot->next_seq_no = 1;

    return free_slot;
}


/* Initialize reliability module */
void reliability_init(int socket_fd, uint32_t local_id)
{
    pthread_mutex_lock(&reliability_lock);

    sockfd = socket_fd;
    my_id = local_id;

    memset(pending, 0, sizeof(pending));
    memset(send_sequences, 0, sizeof(send_sequences));
    memset(received_peers, 0, sizeof(received_peers));

    pthread_mutex_unlock(&reliability_lock);

    //printf("[RELIABILITY] Module initialized.\n");
}


/* Send a reliable packet */
int reliability_send(struct sockaddr_in *destination,
                     uint8_t type,
                     uint16_t flags,
                     const void *payload,
                     uint16_t payload_length)
{
    if (destination == NULL)
        return -1;

    if (payload_length > MAX_PAYLOAD)
        return -1;

    if (payload_length > 0 && payload == NULL)
        return -1;

    pthread_mutex_lock(&reliability_lock);

    int slot = -1;

    for (int i = 0; i < MAX_PENDING_PACKETS; i++) {

        if (!pending[i].active) {
            slot = i;
            break;
        }
    }

    if (slot == -1) {
        pthread_mutex_unlock(&reliability_lock);
        //printf("[RELIABILITY] Pending packet limit reached.\n");
        return -1;
    }

    SendSequence *sequence = get_send_sequence(destination);

    if (sequence == NULL) {
        pthread_mutex_unlock(&reliability_lock);
        //printf("[RELIABILITY] Peer tracking limit reached.\n");
        return -1;
    }

    uint32_t seq_no = sequence->next_seq_no++;

    /* Reserve zero for non-reliable packets */
    if (sequence->next_seq_no == 0)
        sequence->next_seq_no = 1;

    PendingPacket *p = &pending[slot];

    p->active = 1;
    p->destination = *destination;
    p->type = type;
    p->flags = flags;
    p->seq_no = seq_no;
    p->payload_length = payload_length;
    p->retries = 0;

    if (payload_length > 0)
        memcpy(p->payload, payload, payload_length);

    /* Send the initial packet */
    int result = send_packet_ex(
        sockfd,
        &p->destination,
        p->type,
        my_id,
        p->seq_no,
        0,
        p->flags,
        p->payload,
        p->payload_length
    );

    if (result < 0) {

        p->active = 0;

        pthread_mutex_unlock(&reliability_lock);
        return -1;
    }

    clock_gettime(CLOCK_MONOTONIC, &p->last_sent);

    pthread_mutex_unlock(&reliability_lock);

    return (int)seq_no;
}


/* Process an incoming ACK */
void reliability_handle_ack(const PacketHeader *header,
                            const struct sockaddr_in *source)
{
    if (header == NULL || source == NULL)
        return;

    pthread_mutex_lock(&reliability_lock);

    for (int i = 0; i < MAX_PENDING_PACKETS; i++) {

        PendingPacket *p = &pending[i];

        if (!p->active)
            continue;

        if (p->seq_no == header->ack_no &&
            same_address(&p->destination, source)) {

            p->active = 0;

            //printf("[RELIABILITY] ACK received for sequence %u.\n",
            //       header->ack_no);

            break;
        }
    }

    pthread_mutex_unlock(&reliability_lock);
}


/* Find or create a received-peer record */
static ReceivedPeer *get_received_peer(
    const PacketHeader *header,
    const struct sockaddr_in *source)
{
    ReceivedPeer *free_slot = NULL;

    for (int i = 0; i < MAX_TRACKED_PEERS; i++) {

        if (received_peers[i].active) {

            if (received_peers[i].sender_id == header->sender_id &&
                same_address(&received_peers[i].address, source))
                return &received_peers[i];

        } else if (free_slot == NULL) {

            free_slot = &received_peers[i];
        }
    }

    if (free_slot == NULL)
        return NULL;

    free_slot->active = 1;
    free_slot->sender_id = header->sender_id;
    free_slot->address = *source;
    free_slot->sequence_count = 0;
    free_slot->next_position = 0;

    return free_slot;
}


/* Check whether a sequence number has already been received */
static int sequence_already_received(ReceivedPeer *peer,
                                     uint32_t seq_no)
{
    for (int i = 0; i < peer->sequence_count; i++) {

        if (peer->recent_sequences[i] == seq_no)
            return 1;
    }

    return 0;
}


/* Acknowledge incoming data and detect duplicates */
int reliability_handle_data(const PacketHeader *header,
                            const struct sockaddr_in *source)
{
    if (header == NULL || source == NULL)
        return 0;

    /* Sequence zero means this packet is not reliability-managed */
    if (header->seq_no == 0)
        return 1;

    pthread_mutex_lock(&reliability_lock);

    ReceivedPeer *peer = get_received_peer(header, source);

    int is_duplicate = 0;

    if (peer == NULL) {

        //printf("[RELIABILITY] Cannot track another peer.\n");

    } else {

        is_duplicate = sequence_already_received(peer,
                                                  header->seq_no);

        if (!is_duplicate) {

            peer->recent_sequences[peer->next_position] =
                header->seq_no;

            peer->next_position =
                (peer->next_position + 1) % MAX_RECENT_SEQUENCES;

            if (peer->sequence_count < MAX_RECENT_SEQUENCES)
                peer->sequence_count++;
        }
    }

    /* Always ACK, including duplicates */
    send_packet_ex(
        sockfd,
        (struct sockaddr_in *)source,
        ACK,
        my_id,
        0,
        header->seq_no,
        0,
        NULL,
        0
    );

    pthread_mutex_unlock(&reliability_lock);

    if (is_duplicate) {

        //printf("[RELIABILITY] Duplicate packet %u ignored.\n",
        //       header->seq_no);

        return 0;
    }

    return 1;
}


/* Check pending packets and retransmit when necessary */
void reliability_check_timeouts(void)
{
    long long now = current_time_ms();

    pthread_mutex_lock(&reliability_lock);

    for (int i = 0; i < MAX_PENDING_PACKETS; i++) {

        PendingPacket *p = &pending[i];

        if (!p->active)
            continue;

        long long last_sent =
            (long long)p->last_sent.tv_sec * 1000 +
            p->last_sent.tv_nsec / 1000000;

        if (now - last_sent < RETRANSMISSION_TIMEOUT_MS)
            continue;

        /* Stop after the maximum number of retries */
        if (p->retries >= MAX_RETRIES) {

            //printf("[RELIABILITY] No ACK for sequence %u. "
            //       "Giving up.\n", p->seq_no);

            p->active = 0;
            continue;
        }

        int result = send_packet_ex(
            sockfd,
            &p->destination,
            p->type,
            my_id,
            p->seq_no,
            0,
            p->flags,
            p->payload,
            p->payload_length
        );

        p->retries++;

        clock_gettime(CLOCK_MONOTONIC, &p->last_sent);

        if (result >= 0) {

            //printf("[RELIABILITY] Retransmitting sequence %u "
            //       "(attempt %d).\n",
            //       p->seq_no, p->retries);

        } else {

            //printf("[RELIABILITY] Retransmission failed "
            //       "for sequence %u.\n", p->seq_no);
        }
    }

    pthread_mutex_unlock(&reliability_lock);
}
