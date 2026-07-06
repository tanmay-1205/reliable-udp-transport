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
    char *input_file;
} sender_config;

static void validate_usage(int argc, char *argv[]) {
    if (argc != 6) {
        printf("Usage: %s <src_ip> <src_port> <dest_ip> <dest_port> <file>\n", argv[0]);
        exit(1);
    }
}

static void attach_shared_state(void) {
    key_t shared_memory_key = ftok(".", 'H');
    shmid = shmget(shared_memory_key, N * sizeof(sockinfo), IPC_CREAT | 0666);
    printf("SHMID : %d\n", shmid);

    if (shmid >= 0) {
        SM = (sockinfo*) shmat(shmid, NULL, 0);
    } else {
        perror("shmget");
        exit(1);
    }
}

static sender_config parse_sender_config(char *argv[]) {
    sender_config config;
    config.source_ip = strdup(argv[1]);
    config.source_port = atoi(argv[2]);
    config.destination_ip = strdup(argv[3]);
    config.destination_port = atoi(argv[4]);
    config.input_file = strdup(argv[5]);
    return config;
}

static void print_sender_config(const sender_config *config) {
    printf("Source IP: %s, Source Port: %d\n", config->source_ip, config->source_port);
    printf("Destination IP: %s, Destination Port: %d\n", config->destination_ip, config->destination_port);
    printf("File to send: %s\n", config->input_file);
}

static void fill_address(struct sockaddr_in *address, const char *ip, int port) {
    memset(address, 0, sizeof(*address));
    address->sin_family = AF_INET;
    address->sin_port = htons(port);
    address->sin_addr.s_addr = inet_addr(ip);
}

static int create_bound_sender_socket(const struct sockaddr_in *source_addr, const struct sockaddr_in *destination_addr) {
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

static FILE *open_input_file(const char *file_path) {
    FILE *input_stream = fopen(file_path, "rb");
    if (!input_stream) {
        perror("fopen");
        exit(1);
    }
    return input_stream;
}

static void send_buffer_with_retry(int socket_fd, char *payload, size_t payload_size, const struct sockaddr_in *destination_addr) {
    while (1) {
        int send_result = k_sendto(socket_fd, payload, payload_size, 0, (struct sockaddr *)destination_addr, sizeof(*destination_addr));
        int socket_error = errno;
        if (send_result >= 0) {
            return;
        }
        if (socket_error != ENOSPACE && socket_error != ENOTBOUND && socket_error != EINVAL) {
            perror("k_sendto");
            exit(1);
        }
        sleep(1);
    }
}

static void stream_file_contents(FILE *input_stream, int socket_fd, const struct sockaddr_in *destination_addr) {
    char payload[MSG_SIZE + 1];
    bool finished = false;

    sleep(2); // wait for receiver to be ready
    while (1) {
        payload[0] = '\0';
        size_t bytes_read = fread(payload, 1, MSG_SIZE, input_stream);
        payload[bytes_read] = '\0';

        if (bytes_read == 0) {
            finished = true;
            printf("user1: End of file reached.\n");
            strcpy(payload, eof_marker);
            bytes_read = 1;
        }

        send_buffer_with_retry(socket_fd, payload, bytes_read, destination_addr);
        printf("Sent %zu bytes\n", bytes_read);
        sleep(1); // simulate processing time

        if (finished) {
            printf("user1: EOF marker sent.\n");
            break;
        }
    }
}

int main(int argc, char *argv[]) {
    validate_usage(argc, argv);
    attach_shared_state();

    sender_config config = parse_sender_config(argv);
    print_sender_config(&config);

    struct sockaddr_in source_addr;
    struct sockaddr_in destination_addr;
    fill_address(&source_addr, config.source_ip, config.source_port);
    fill_address(&destination_addr, config.destination_ip, config.destination_port);

    int socket_fd = create_bound_sender_socket(&source_addr, &destination_addr);
    FILE *input_stream = open_input_file(config.input_file);
    stream_file_contents(input_stream, socket_fd, &destination_addr);

    printf("File sent successfully\n");
    fclose(input_stream);

    sleep(100); // this will prevent threadS to ignore this sockfd
    k_close(socket_fd);

    return 0;
}