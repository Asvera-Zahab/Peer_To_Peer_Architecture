#include "protocol.h"
#include "membership.h"
#include "reliability.h"
#include "chat.h"
#include "files.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <signal.h>
#include <pthread.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/time.h>

#include <time.h>
#include <ifaddrs.h>
#include <net/if.h>

volatile sig_atomic_t running = 1;

int sockfd;
uint32_t my_id;

void handle_signal(int signal_number) {
    (void)signal_number;
    running = 0;
}

void send_join_request(const char* ip, const char* port_text, const char* name)
{
    int port = atoi(port_text);

    if (port < 1 || port > 65535) {
        printf("Invalid port number.\n");
        return;
    }

    struct sockaddr_in bootstrap = { 0 };

    bootstrap.sin_family = AF_INET;
    bootstrap.sin_port = htons(port);

    if (inet_pton(AF_INET, ip, &bootstrap.sin_addr) != 1) {
        printf("Invalid bootstrap IP address.\n");
        return;
    }

    send_packet(sockfd, &bootstrap, JOIN, my_id, (char*)name);

    // /* Request the bootstrap peer's available files. */
    // files_announce_to_peer(&bootstrap);

    printf("[JOINING] Request sent to %s:%d\n", ip, port);
}

void show_help(const char* name, uint32_t id, int port) {

    printf("\n========== PEER INFORMATION ==========\n");

    printf("Name: %s\n", name);
    printf("ID:   %u\n", id);
    printf("Port: %d\n", port);

    printf("IP Address(es): ");

    struct ifaddrs* interfaces;
    struct ifaddrs* current;

    if (getifaddrs(&interfaces) == -1) {
        printf("Unable to retrieve IP address.\n");
    }
    else {

        int found = 0;

        for (current = interfaces; current != NULL; current = current->ifa_next) {

            if (current->ifa_addr == NULL)
                continue;

            if (current->ifa_addr->sa_family == AF_INET &&
                (current->ifa_flags & IFF_UP) &&
                !(current->ifa_flags & IFF_LOOPBACK)) {

                struct sockaddr_in* address =
                    (struct sockaddr_in*)current->ifa_addr;

                char ip[INET_ADDRSTRLEN];

                inet_ntop(AF_INET, &address->sin_addr, ip, sizeof(ip));

                printf("%s ", ip);
                found = 1;
            }
        }

        if (!found)
            printf("No active IPv4 address found.");

        freeifaddrs(interfaces);
    }

    printf("\n\n============== COMMANDS ==============\n");

    printf("/help             - Show peer information and commands\n");
    printf("/peers            - Show active peers\n");
    printf("/join IP PORT     - Join through an existing peer\n");
    printf("/msg NAME/ID MSG  - Send a private message\n");
    printf("/share FILEPATH   - Share a file\n");
    printf("/files            - Show available files\n");
    printf("/chunk ID         - Show chunk summary of file\n");
    printf("/download ID      - Download a file\n");
    printf("/quit             - Leave the group\n");
    printf("======================================\n");

    printf("You can also type a message to chat.\n\n");
}

int is_file_packet(uint8_t type)
{
    return type == FILE_LIST ||
        type == CHUNK_MAP ||
        type == CHUNK_ANNOUNCE ||
        type == CHUNK_REQUEST ||
        type == CHUNK_DATA ||
        type == CHUNK_ASSIGN;
}

void* receiver_thread(void* arg)
{
    (void)arg;

    unsigned char buffer[MAX_PACKET_SIZE];
    struct sockaddr_in sender;
    socklen_t sender_length;

    while (running) {

        sender_length = sizeof(sender);

        int length = recvfrom(sockfd, buffer, sizeof(buffer), 0,
            (struct sockaddr*)&sender,
            &sender_length);

        if (length <= 0)
            continue;

        PacketHeader header;

        if (!validate_packet(buffer, length, &header))
            continue;

        membership_touch(header.sender_id);

        /* Handle acknowledgements */
        if (header.type == ACK) {

            reliability_handle_ack(&header, &sender);
        }

        /* Handle chat packets */
        else if (header.type == CHAT) {

            if (reliability_handle_data(&header, &sender)) {

                membership_handle_packet(
                    buffer, length, &sender
                );
            }
        }

        /* Handle file-sharing packets */
        else if (is_file_packet(header.type)) {

            if (reliability_handle_data(&header, &sender)) {

                files_handle_packet(
                    buffer, (size_t)length, &sender
                );
            }
        }

        /* Handle membership packets */
        else {

            membership_handle_packet(
                buffer, length, &sender
            );

            if (header.type == JOIN ||
                header.type == PEER_ANNOUNCE ||
                header.type == PEER_LIST) {

                files_announce_to_peer(&sender);
            }
        }
    }

    return NULL;
}

void* heartbeat_thread(void* arg) {
    (void)arg;
    int counter = 0;
    while (running) {
        usleep(100000);  // 100 ms
        if (!running)
            break;
        reliability_check_timeouts();
        files_tick();
        counter++;
        if (counter >= 20) {
            membership_send_heartbeat();
            membership_check_timeouts();
            counter = 0;
        }
    }
    return NULL;
}

int main(int argc, char* argv[]) {
    if (argc != 3 && argc != 5) {
        printf("Usage: ./peer <name> <port> [bootstrap_ip bootstrap_port]\n");
        return 1;
    }

    char* name = argv[1];
    int port = atoi(argv[2]);

    if (port < 1 || port > 65535 || strlen(name) > MAX_NAME_LENGTH) {
        printf("Invalid name or port.\n");
        return 1;
    }

    my_id = ((uint32_t)time(NULL) ^ (uint32_t)getpid());
    if (my_id == 0)
        my_id = 1;

    signal(SIGINT, handle_signal);

    sockfd = socket(AF_INET, SOCK_DGRAM, 0);

    if (sockfd < 0) {
        perror("Socket creation failed");
        return 1;
    }

    struct timeval timeout = { 1, 0 };
    setsockopt(sockfd, SOL_SOCKET, SO_RCVTIMEO,
        &timeout, sizeof(timeout));

    struct sockaddr_in local_address = { 0 };

    local_address.sin_family = AF_INET;
    local_address.sin_addr.s_addr = INADDR_ANY;
    local_address.sin_port = htons(port);

    if (bind(sockfd, (struct sockaddr*)&local_address,
        sizeof(local_address)) < 0) {
        perror("Bind failed");
        close(sockfd);
        return 1;
    }

    int bufsize = 4 * 1024 * 1024;
    setsockopt(sockfd, SOL_SOCKET, SO_RCVBUF, &bufsize, sizeof(bufsize));
    setsockopt(sockfd, SOL_SOCKET, SO_SNDBUF, &bufsize, sizeof(bufsize));

    membership_init(sockfd, my_id, name, port);
    reliability_init(sockfd, my_id);
    chat_init();

    if (files_init(my_id, name) != 0) {
        printf("File-sharing initialization failed.\n");
        close(sockfd);
        return 1;
    }

    printf("\nPeer started successfully!\n");
    printf("Name: %s\n", name);
    printf("ID: %u\n", my_id);
    printf("Port: %d\n", port);

    pthread_t receiver, heartbeat;

    pthread_create(&receiver, NULL, receiver_thread, NULL);
    pthread_create(&heartbeat, NULL, heartbeat_thread, NULL);

    if (argc == 5) {
        send_join_request(argv[3], argv[4], name);
    }

    show_help(name, my_id, port);

    char input[MAX_PAYLOAD + 1];

    while (running) {
        if (fgets(input, sizeof(input), stdin) == NULL)
            break;

        input[strcspn(input, "\n")] = '\0';

        if (strcmp(input, "/help") == 0) {
            show_help(name, my_id, port);
        }

        else if (strcmp(input, "/peers") == 0) {
            membership_show();
        }

        else if (strncmp(input, "/join ", 6) == 0) {
            char ip[INET_ADDRSTRLEN];
            char port[16];
            char extra;

            if (sscanf(input, "/join %15s %15s %c", ip, port, &extra) != 2) {
                printf("Usage: /join IP PORT\n");
            }
            else {
                send_join_request(ip, port, name);
            }
        }

        else if (strncmp(input, "/msg ", 5) == 0) {

            char *args = input + 5;

            /* Skip leading spaces */
            while (*args == ' ')
                args++;

            char *target = args;

            /* Find the space separating the recipient and message */
            char *separator = strchr(target, ' ');

            if (separator == NULL) {
                printf("Usage: /msg NAME message\n");
            }
            else {
                *separator = '\0';

                char *message = separator + 1;

                /* Skip spaces before the message */
                while (*message == ' ')
                    message++;

                if (*target == '\0' || *message == '\0') {
                    printf("Usage: /msg PEER_NAME message\n");
                }
                else {
                    membership_private_chat(target, message);
                }
            }
        }

        else if (strcmp(input, "/quit") == 0) {
            membership_leave();
            break;
        }

        else if (files_handle_command(input)) {
            /* File-sharing command was handled */
        }

        else if (strlen(input) > 0) {
            membership_chat(input);
        }
    }

    running = 0;

    close(sockfd);

    pthread_join(receiver, NULL);
    pthread_join(heartbeat, NULL);

    files_cleanup();

    printf("\nPeer shutting down.\n");

    return 0;
}