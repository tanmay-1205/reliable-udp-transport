/*
Mini Project 1 Submission
Group Details:
Member 1 Name: Tanmay Amritkar
Member 1 Roll number: 23CS30066
Member 2 Name: Aditya Prakash
Member 2 Roll number: 23CS10088
*/

#include "ksocket.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

const char *eof_marker = "~";

extern int semid, shmid;
extern sockinfo* SM;

typedef struct {
    char *source_ip;
    int source_port;
    char *destination_ip;
    int destination_port;
    char *output_file;
} receiver_config;

static void validate_usage(int argc, char *argv[]) {
    if (argc != 6) {
        printf("Usage: %s <src_ip> <src_port> <dest_ip> <dest_port> <output_file>\n", argv[0]);
        exit(1);
    }
}

static void attach_shared_state(void) {
    key_t shared_memory_key = ftok(".", 'H');
    shmid = shmget(shared_memory_key, N * sizeof(sockinfo), IPC_CREAT | 0666);
    if (shmid >= 0) {
        SM = (sockinfo*) shmat(shmid, NULL, 0);
    } else {
        perror("shmget");
        exit(1);
    }
}

static receiver_config parse_receiver_config(char *argv[]) {
    receiver_config config;
    config.source_ip = strdup(argv[1]);
    config.source_port = atoi(argv[2]);
    config.destination_ip = strdup(argv[3]);
    config.destination_port = atoi(argv[4]);
    config.output_file = strdup(argv[5]);
    return config;
}

static void fill_address(struct sockaddr_in *address, const char *ip, int port) {
    memset(address, 0, sizeof(*address));
    address->sin_family = AF_INET;
    address->sin_port = htons(port);
    address->sin_addr.s_addr = inet_addr(ip);
}

static int create_bound_receiver_socket(const struct sockaddr_in *source_addr, const struct sockaddr_in *destination_addr) {
    int sockfd = k_socket(AF_INET, SOCK_KTP, 0);
    if (sockfd < 0) {
        perror("k_socket");
        exit(1);
    }

    if (k_bind(sockfd, (struct sockaddr *)source_addr, (struct sockaddr *)destination_addr) < 0) {
        perror("k_bind");
        exit(1);
    }

    return sockfd;
}

static FILE *open_output_file(const char *file_path) {
    FILE *output_stream = fopen(file_path, "wb");
    if (!output_stream) {
        perror("fopen");
        exit(1);
    }
    return output_stream;
}

static bool is_eof_marker(const char *payload) {
    return memcmp(payload, eof_marker, 1) == 0;
}

static void receive_to_file(FILE *output_stream, int socket_fd) {
    char payload[MSG_SIZE + 1];

    sleep(2); // wait for sender to be ready
    while (1) {
        payload[0] = '\0';
        ssize_t received_bytes = k_recvfrom(socket_fd, payload, MSG_SIZE, 0, NULL, NULL);
        if (received_bytes < 0) {
            if (errno == ENOMESSAGE || errno == EINVAL) {
                sleep(1); // wait and retry if no message to receive
                continue;
            }
            perror("k_recvfrom");
            exit(1);
        }
        payload[received_bytes] = '\0'; // null terminate the received message

        if (is_eof_marker(payload)) {
            printf("user2: EOF marker received\n");
            break;
        }

        fwrite(payload, 1, received_bytes, output_stream);
        fflush(output_stream);
        printf("Received %zu bytes\n", received_bytes);
        sleep(1); // simulate processing time
    }
}

int main(int argc, char *argv[]) {
    validate_usage(argc, argv);
    attach_shared_state();

    receiver_config config = parse_receiver_config(argv);
    struct sockaddr_in source_addr;
    struct sockaddr_in destination_addr;
    fill_address(&source_addr, config.source_ip, config.source_port);
    fill_address(&destination_addr, config.destination_ip, config.destination_port);

    int socket_fd = create_bound_receiver_socket(&source_addr, &destination_addr);
    FILE *output_stream = open_output_file(config.output_file);
    receive_to_file(output_stream, socket_fd);

    fclose(output_stream);
    k_close(socket_fd);

    return 0;
}