#include "membership.h"
#include "reliability.h"
#include "chat.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <arpa/inet.h>
#include <unistd.h>

static Peer peers[MAX_PEERS];
static int peer_count = 0;

static int sockfd;
static uint32_t my_id;
static char my_name[MAX_NAME_LENGTH + 1];
static int my_port;

/* store each destination's peer ID along with its addr */
typedef struct {
    uint32_t peer_id;
    struct sockaddr_in address;
} ChatDestination;

static pthread_mutex_t peer_lock = PTHREAD_MUTEX_INITIALIZER;

static void add_peer(uint32_t id, const char *name,
                     struct sockaddr_in address) {

    if (id == my_id || id == 0)
        return;

    pthread_mutex_lock(&peer_lock);

    for (int i = 0; i < peer_count; i++) {
        if (peers[i].id == id) {
            peers[i].last_seen = time(NULL);
            peers[i].active = 1;
            peers[i].address = address;
            pthread_mutex_unlock(&peer_lock);
            return;
        }
    }

    if (peer_count < MAX_PEERS) {
        peers[peer_count].id = id;
        strncpy(peers[peer_count].name, name, MAX_NAME_LENGTH);
        peers[peer_count].name[MAX_NAME_LENGTH] = '\0';
        peers[peer_count].address = address;
        peers[peer_count].last_seen = time(NULL);
        peers[peer_count].active = 1;

        printf("  [JOINED] %s\n", name);
        peer_count++;
    }

    pthread_mutex_unlock(&peer_lock);
}

static void send_announcement(struct sockaddr_in *destination) {
    char payload[128];

    snprintf(payload, sizeof(payload), "%u,%s,127.0.0.1,%d",
             my_id, my_name, my_port);

    send_packet(sockfd, destination, PEER_ANNOUNCE, my_id, payload);
}

static void send_peer_list(struct sockaddr_in *destination) {
    char payload[MAX_PAYLOAD];
    char ip[INET_ADDRSTRLEN];

    payload[0] = '\0';

    // Include this peer in the list.
    snprintf(payload, sizeof(payload), "%u,%s,127.0.0.1,%d",    //1001,Alice,127.0.0.1,5001
             my_id, my_name, my_port);

    pthread_mutex_lock(&peer_lock);

    for (int i = 0; i < peer_count; i++) {
        if (peers[i].active) {
            inet_ntop(AF_INET, &peers[i].address.sin_addr,
                      ip, sizeof(ip));

            char entry[128];

            snprintf(entry, sizeof(entry), ";%u,%s,%s,%d",
                     peers[i].id,
                     peers[i].name,
                     ip,
                     ntohs(peers[i].address.sin_port));

            strncat(payload, entry,
                    sizeof(payload) - strlen(payload) - 1);
        }
    }

    pthread_mutex_unlock(&peer_lock);

    send_packet(sockfd, destination, PEER_LIST, my_id, payload);
}

void membership_init(int socket_fd, uint32_t id,
                     const char *name, int port) {
    sockfd = socket_fd;
    my_id = id;
    my_port = port;

    strncpy(my_name, name, MAX_NAME_LENGTH);
    my_name[MAX_NAME_LENGTH] = '\0';
}

void membership_handle_packet(unsigned char *packet, int length,
                              struct sockaddr_in *source) {

    PacketHeader header;

    if (!validate_packet(packet, length, &header))
        return;

    char payload[MAX_PAYLOAD + 1];

    memcpy(payload, packet + HEADER_SIZE, header.length);
    payload[header.length] = '\0';

    if (header.sender_id == my_id)
        return;

    if (header.type == JOIN) {

        add_peer(header.sender_id, payload, *source);

        // Send the joining peer the existing membership list.
        send_peer_list(source);

        // Tell existing peers about the newcomer.
        pthread_mutex_lock(&peer_lock);

        for (int i = 0; i < peer_count; i++) {
            if (peers[i].active &&
                peers[i].id != header.sender_id) {
                send_announcement(&peers[i].address);
            }
        }

        pthread_mutex_unlock(&peer_lock);
    }

    else if (header.type == PEER_LIST) {

        char *saveptr;
        char *entry = strtok_r(payload, ";", &saveptr);

        while (entry != NULL) {
            unsigned int id;
            char name[32], ip[INET_ADDRSTRLEN];
            int port;

            if (sscanf(entry, "%u,%31[^,],%15[^,],%d",
                       &id, name, ip, &port) == 4) {

                struct sockaddr_in address = {0};

                address.sin_family = AF_INET;
                address.sin_port = htons(port);
                inet_pton(AF_INET, ip, &address.sin_addr);
                if (id == header.sender_id)
                    address.sin_addr = source->sin_addr;

                add_peer(id, name, address);
            }

            entry = strtok_r(NULL, ";", &saveptr);
        }

        // Introduce ourselves to the peers we just discovered.
        pthread_mutex_lock(&peer_lock);

        for (int i = 0; i < peer_count; i++) {
            if (peers[i].active)
                send_announcement(&peers[i].address);
        }

        pthread_mutex_unlock(&peer_lock);
    }

    else if (header.type == PEER_ANNOUNCE) {

        unsigned int id;
        char name[32], ip[INET_ADDRSTRLEN];
        int port;

        if (sscanf(payload, "%u,%31[^,],%15[^,],%d",
                   &id, name, ip, &port) == 4) {

            struct sockaddr_in address = {0};

            address.sin_family = AF_INET;
            address.sin_port = htons(port);
            inet_pton(AF_INET, ip, &address.sin_addr);
            if (id == header.sender_id)
                address.sin_addr = source->sin_addr;

            add_peer(id, name, address);
        }
    }

    else if (header.type == HEARTBEAT) {

        pthread_mutex_lock(&peer_lock);

        for (int i = 0; i < peer_count; i++) {
            if (peers[i].id == header.sender_id) {
                peers[i].last_seen = time(NULL);
                break;
            }
        }

        pthread_mutex_unlock(&peer_lock);
    }

    else if (header.type == LEAVE) {

        pthread_mutex_lock(&peer_lock);

        for (int i = 0; i < peer_count; i++) {
            if (peers[i].id == header.sender_id) {
                peers[i].active = 0;
                printf("  [LEFT] %s disconnected\n",
                       peers[i].name);
                break;
            }
        }

        pthread_mutex_unlock(&peer_lock);
    }

    else if (header.type == CHAT) {

        /* First 4 bytes contain the chat sequence number */
        if (header.length < sizeof(uint32_t))
            return;

        uint32_t network_chat_seq;

        memcpy(&network_chat_seq, 
            packet + HEADER_SIZE,
            sizeof(uint32_t));

        uint32_t chat_seq = ntohl(network_chat_seq);

        /* Extract the actual chat message */
        char message[MAX_PAYLOAD + 1];

        size_t message_length =
            header.length - sizeof(uint32_t);

        memcpy(message,
            packet + HEADER_SIZE + sizeof(uint32_t),
            message_length);

        message[message_length] = '\0';

        /* Find and copy the sender's name */
        char sender_name[MAX_NAME_LENGTH + 1] = "Unknown";

        pthread_mutex_lock(&peer_lock);

        for (int i = 0; i < peer_count; i++) {
            if (peers[i].id == header.sender_id) {
                strncpy(sender_name,
                    peers[i].name,
                    MAX_NAME_LENGTH);
                sender_name[MAX_NAME_LENGTH] = '\0';
                peers[i].last_seen = time(NULL);
                break;
            }
        }

        pthread_mutex_unlock(&peer_lock);

        chat_handle_message(
            header.sender_id,
            chat_seq,
            sender_name,
            message
        );
    }
}

void membership_send_heartbeat(void) {
    pthread_mutex_lock(&peer_lock);

    for (int i = 0; i < peer_count; i++) {
        if (peers[i].active) {
            send_packet(sockfd, &peers[i].address,
                        HEARTBEAT, my_id, "");
        }
    }

    pthread_mutex_unlock(&peer_lock);
}

void membership_check_timeouts(void) {
    pthread_mutex_lock(&peer_lock);

    time_t now = time(NULL);

    for (int i = 0; i < peer_count; i++) {
        if (peers[i].active &&
            now - peers[i].last_seen > 6) {

            peers[i].active = 0;

            printf("  [OFFLINE] %s disconnected\n",
                   peers[i].name);
        }
    }

    pthread_mutex_unlock(&peer_lock);
}

void membership_leave(void) {
    pthread_mutex_lock(&peer_lock);

    for (int i = 0; i < peer_count; i++) {
        if (peers[i].active) {
            send_packet(sockfd, &peers[i].address,
                        LEAVE, my_id, "");
        }
    }

    pthread_mutex_unlock(&peer_lock);
}

void membership_show(void) {
    pthread_mutex_lock(&peer_lock);

    printf("\n------ ACTIVE PEERS ------\n");

    for (int i = 0; i < peer_count; i++) {
        if (peers[i].active) {
            char ip[INET_ADDRSTRLEN];

            inet_ntop(AF_INET, &peers[i].address.sin_addr,
                      ip, sizeof(ip));

            printf("%s | ID: %u | %s:%d\n",
                   peers[i].name,
                   peers[i].id,
                   ip,
                   ntohs(peers[i].address.sin_port));
        }
    }

    printf("--------------------------\n");

    pthread_mutex_unlock(&peer_lock);
}


void membership_chat(const char *message) {

    if (message == NULL)
        return;

    size_t message_length = strlen(message);

    /* 4 bytes are reserved for the chat sequence */
    if (message_length + sizeof(uint32_t) > MAX_PAYLOAD) {
        printf("Message is too long.\n");
        return;
    }

    ChatDestination destinations[MAX_PEERS];
    int destination_count = 0;

    /* Collect active peer addresses */
    pthread_mutex_lock(&peer_lock);

    for (int i = 0; i < peer_count; i++) {

        if (peers[i].active) {
            destinations[destination_count].peer_id =
                peers[i].id;

            destinations[destination_count].address =
                peers[i].address;

            destination_count++;
        }
    }

    pthread_mutex_unlock(&peer_lock);

    /* Send the message separately to each active peer */
    for (int i = 0; i < destination_count; i++) {
        uint32_t chat_seq =
            chat_get_next_sequence(destinations[i].peer_id);

        if (chat_seq == 0) {
            printf("[CHAT] Could not allocate chat sequence.\n");
            continue;
        }

        /* Convert sequence to network byte order */
        uint32_t network_chat_seq = htonl(chat_seq);

        /* Construct payload: [chat sequence][message] */
        unsigned char payload[MAX_PAYLOAD];

        memcpy(payload, &network_chat_seq, sizeof(uint32_t));

        memcpy(payload + sizeof(uint32_t),
               message,
               message_length);

        uint16_t payload_length =
            (uint16_t)(sizeof(uint32_t) + message_length);

        if (reliability_send(
                &destinations[i].address,
                CHAT,
                0,
                payload,
                payload_length) < 0) {

            printf("[RELIABILITY] Failed to send message to a peer.\n");
        }
    }
}

/* Send a private message to one selected peer */
void membership_private_chat(const char *target,
                             const char *message)
{
    if (target == NULL || message == NULL ||
        strlen(message) == 0)
        return;

    size_t message_length = strlen(message);

    /* 4 bytes are reserved for the chat sequence */
    if (message_length + sizeof(uint32_t) > MAX_PAYLOAD) {
        printf("Message is too long.\n");
        return;
    }

    Peer destination;
    int found = 0;

    /* Check whether the target is a peer ID */
    char *end;
    unsigned long id = strtoul(target, &end, 10);

    int is_id = (*target != '\0' && *end == '\0' &&
                 id > 0 && id <= 0xFFFFFFFFUL);

    /* Prevent sending a private message to yourself */
    if ((is_id && id == my_id) ||
        (!is_id && strcmp(target, my_name) == 0)) {

        printf("[PRIVATE] You cannot send a private message to yourself.\n");
        return;
    }
    /* Find the selected active peer */
    pthread_mutex_lock(&peer_lock);

    for (int i = 0; i < peer_count; i++) {

        if (!peers[i].active)
            continue;

        if ((is_id && peers[i].id == (uint32_t)id) ||
            (!is_id && strcmp(peers[i].name, target) == 0)) {

            destination = peers[i];
            found = 1;
            break;
        }
    }

    pthread_mutex_unlock(&peer_lock);

    if (!found) {
        printf("[PRIVATE] Peer '%s' not found or offline.\n",
               target);
        return;
    }

    /* Allocate a sequence number for this destination */
    uint32_t chat_seq =
        chat_get_next_sequence(destination.id);

    if (chat_seq == 0) {
        printf("[PRIVATE] Could not allocate chat sequence.\n");
        return;
    }

    /* Convert sequence to network byte order */
    uint32_t network_chat_seq = htonl(chat_seq);

    /* Construct payload: [chat sequence][message] */
    unsigned char payload[MAX_PAYLOAD];

    memcpy(payload, &network_chat_seq, sizeof(uint32_t));

    memcpy(payload + sizeof(uint32_t),
           message,
           message_length);

    uint16_t payload_length =
        (uint16_t)(sizeof(uint32_t) + message_length);

    /* Send only to the selected peer */
    if (reliability_send(
            &destination.address,
            CHAT,
            0,
            payload,
            payload_length) < 0) {

        printf("[PRIVATE] Failed to send message to %s.\n",
               destination.name);
    }
}

int membership_copy_active_peers(
    struct sockaddr_in *output,
    int capacity
)
{
    if (output == NULL || capacity <= 0)
        return 0;

    int count = 0;

    pthread_mutex_lock(&peer_lock);

    for (int i = 0; i < peer_count && count < capacity; i++) {
        if (peers[i].active) {
            output[count] = peers[i].address;
            count++;
        }
    }

    pthread_mutex_unlock(&peer_lock);

    return count;
}

/* Helper function to copy peer's complete information */
int membership_copy_active_peer_info(Peer *output, int capacity)
{
    if (output == NULL || capacity <= 0)
        return 0;

    int count = 0;

    pthread_mutex_lock(&peer_lock);

    for (int i = 0; i < peer_count && count < capacity; i++) {
        if (peers[i].active) {
            output[count] = peers[i];
            count++;
        }
    }

    pthread_mutex_unlock(&peer_lock);

    return count;
}

void membership_touch(uint32_t sender_id)
{
    if (sender_id == 0 || sender_id == my_id)
        return;

    pthread_mutex_lock(&peer_lock);

    for (int i = 0; i < peer_count; i++) {
        if (peers[i].id == sender_id) {
            if (!peers[i].left) {
                peers[i].last_seen = time(NULL);

                if (!peers[i].active) {
                    peers[i].active = 1;
                    printf("  [ONLINE] %s reconnected\n", peers[i].name);
                }
            }
            break;
        }
    }

    pthread_mutex_unlock(&peer_lock);
}