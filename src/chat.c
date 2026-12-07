#include <stdio.h>
#include <string.h>
#include <pthread.h>
#include <stdint.h>

#include "chat.h"
#include "membership.h"

/* One buffered message */
typedef struct {
    int active;
    uint32_t seq_no;

    char sender_name[MAX_NAME_LENGTH + 1];
    char message[MAX_PAYLOAD + 1];

} BufferedMessage;


/* Ordering information for one sender */
typedef struct {
    int active;

    uint32_t sender_id;
    uint32_t expected_seq;

    BufferedMessage buffer[CHAT_BUFFER_SIZE];

} ChatPeer;


static ChatPeer chat_peers[MAX_CHAT_PEERS];

static pthread_mutex_t chat_lock = PTHREAD_MUTEX_INITIALIZER;


/* Find an existing sender or create a new record */
static ChatPeer *get_chat_peer(uint32_t sender_id)
{
    ChatPeer *free_slot = NULL;

    for (int i = 0; i < MAX_CHAT_PEERS; i++) {

        if (chat_peers[i].active) {

            if (chat_peers[i].sender_id == sender_id)
                return &chat_peers[i];

        } else if (free_slot == NULL) {

            free_slot = &chat_peers[i];
        }
    }

    if (free_slot == NULL)
        return NULL;

    memset(free_slot, 0, sizeof(ChatPeer));

    free_slot->active = 1;
    free_slot->sender_id = sender_id;
    free_slot->expected_seq = 1;

    return free_slot;
}


/* Initialize chat state */
void chat_init(void)
{
    pthread_mutex_lock(&chat_lock);

    memset(chat_peers, 0, sizeof(chat_peers));

    pthread_mutex_unlock(&chat_lock);

    //printf("[CHAT] Module initialized.\n");
}


/* Handle an incoming chat message */
void chat_handle_message(uint32_t sender_id,
                         uint32_t seq_no,
                         const char *sender_name,
                         const char *message)
{
    if (sender_name == NULL || message == NULL)
        return;

    pthread_mutex_lock(&chat_lock);

    /* Sequence zero represents a non-reliable message */
    if (seq_no == 0) {

        printf("%s: %s\n", sender_name, message);

        pthread_mutex_unlock(&chat_lock);
        return;
    }

    ChatPeer *peer = get_chat_peer(sender_id);

    if (peer == NULL) {

        printf("[CHAT] Maximum tracked senders reached.\n");

        pthread_mutex_unlock(&chat_lock);
        return;
    }

    /* Ignore messages that have already been delivered */
    if (seq_no < peer->expected_seq) {

        pthread_mutex_unlock(&chat_lock);
        return;
    }

    /* Check whether the packet is outside our buffer window */
    if (seq_no - peer->expected_seq >= CHAT_BUFFER_SIZE) {

        printf("[CHAT] Message %u is outside the receive window.\n",
               seq_no);

        pthread_mutex_unlock(&chat_lock);
        return;
    }

    /* Select the buffer position for this sequence number */
    int index = seq_no % CHAT_BUFFER_SIZE;

    BufferedMessage *slot = &peer->buffer[index];

    /* Ignore an already-buffered copy */
    if (slot->active && slot->seq_no == seq_no) {

        pthread_mutex_unlock(&chat_lock);
        return;
    }

    /* Do not overwrite another buffered message */
    if (slot->active) {

        printf("[CHAT] Receive buffer is occupied.\n");

        pthread_mutex_unlock(&chat_lock);
        return;
    }

    /* Store the incoming message */
    slot->active = 1;
    slot->seq_no = seq_no;

    strncpy(slot->sender_name, sender_name,
            MAX_NAME_LENGTH);

    slot->sender_name[MAX_NAME_LENGTH] = '\0';

    strncpy(slot->message, message, MAX_PAYLOAD);

    slot->message[MAX_PAYLOAD] = '\0';


    /*
       Deliver messages in order.

       If sequence 2 arrives before sequence 1,
       sequence 2 remains buffered until sequence 1 arrives.
    */

    while (1) {

        int expected_index =
            peer->expected_seq % CHAT_BUFFER_SIZE;

        BufferedMessage *next =
            &peer->buffer[expected_index];

        if (!next->active ||
            next->seq_no != peer->expected_seq)
            break;

        printf("%s: %s\n",
               next->sender_name,
               next->message);

        next->active = 0;

        peer->expected_seq++;

        /* Reserve sequence zero */
        if (peer->expected_seq == 0)
            peer->expected_seq = 1;
    }

    pthread_mutex_unlock(&chat_lock);
}
