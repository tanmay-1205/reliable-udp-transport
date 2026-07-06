/*
Mini Project 1 Submission
Group Details:
Member 1 Name: Tanmay Amritkar
Member 1 Roll number: 23CS30066
Member 2 Name: Aditya Prakash
Member 2 Roll number: 23CS10088
*/

#include "ksocket.h"
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/select.h>
#include <time.h>

extern int semid, shmid;
extern sockinfo *SM;
static pid_t garbage_collector_pid = -1;
static bool is_garbage_collector_process = false;

typedef enum {
    RECEIVER_STATE_PREPARE_SELECT = 0,
    RECEIVER_STATE_WAIT_FOR_ACTIVITY,
    RECEIVER_STATE_HANDLE_TIMEOUT,
    RECEIVER_STATE_PROCESS_READY_SOCKETS
} receiver_state;

typedef enum {
    SENDER_STATE_SLEEP = 0,
    SENDER_STATE_SCAN_SOCKETS
} sender_state;

typedef struct {
    char message_type[MSG_TYPE];
    uint8_t sequence_number;
    uint8_t advertised_window;
} ktp_header;

typedef struct {
    char type[MSG_TYPE + 1];
    uint8_t sequence_number;
    uint8_t advertised_window;
    char payload[MSG_SIZE + 1];
} parsed_packet;

typedef struct {
    fd_set ready_set;
    struct timeval wait_timeout;
    int max_fd;
    int activity_count;
} receiver_cycle;

static void build_packet(char *packet_bytes, const char *message_type, uint8_t sequence_number, uint8_t advertised_window, const char *payload) {
    ktp_header header = {{0}, sequence_number, advertised_window};
    memcpy(header.message_type, message_type, MSG_TYPE);
    memcpy(packet_bytes, header.message_type, MSG_TYPE);
    memcpy(packet_bytes + MSG_TYPE, &header.sequence_number, sizeof(uint8_t));
    memcpy(packet_bytes + MSG_TYPE + sizeof(uint8_t), &header.advertised_window, sizeof(uint8_t));
    if (strcmp(message_type, "ACK")) {
        memcpy(packet_bytes + KTP_HEADER_SIZE, payload, MSG_SIZE);
    }
}

static void parse_packet(const char *packet_bytes, parsed_packet *decoded_packet) {
    ktp_header header = {{0}, 0, 0};
    memcpy(header.message_type, packet_bytes, MSG_TYPE);
    memcpy(&header.sequence_number, packet_bytes + MSG_TYPE, sizeof(uint8_t));
    memcpy(&header.advertised_window, packet_bytes + MSG_TYPE + sizeof(uint8_t), sizeof(uint8_t));
    memcpy(decoded_packet->type, header.message_type, MSG_TYPE);
    decoded_packet->type[MSG_TYPE] = '\0';
    decoded_packet->sequence_number = header.sequence_number;
    decoded_packet->advertised_window = header.advertised_window;
    if (strcmp(decoded_packet->type, "ACK")) {
        memcpy(decoded_packet->payload, packet_bytes + KTP_HEADER_SIZE, MSG_SIZE);
        decoded_packet->payload[MSG_SIZE] = '\0';
    }
}

static int window_count(window *queue_window) {
    return (queue_window->tail_index - queue_window->head_index + BUF_SIZE) % BUF_SIZE;
}

static uint8_t next_seq(int seq) {
    if (seq == (uint8_t)(-1)) {
        return 1;
    }
    return (uint8_t)(seq + 1);
}

static void send_ack(int socket_index, uint8_t acknowledged_sequence) {
    char packet_bytes[KTP_HEADER_SIZE];
    build_packet(packet_bytes, "ACK\0", acknowledged_sequence, SM[socket_index].recv_window.available_slots, NULL);
    sendto(SM[socket_index].udp_fd, packet_bytes, KTP_HEADER_SIZE, 0,
           (struct sockaddr *)&SM[socket_index].peer_addr, sizeof(SM[socket_index].peer_addr));
}

static void retransmit_packet(int socket_index, int buffer_index) {
    char packet_bytes[KTP_HEADER_SIZE + MSG_SIZE];
    uint8_t sequence_number = SM[socket_index].send_window.sequence_by_slot[buffer_index];
    build_packet(packet_bytes, "DATA", sequence_number, SM[socket_index].recv_window.available_slots,
                 SM[socket_index].buffers.outbound[buffer_index]);
    sendto(SM[socket_index].udp_fd, packet_bytes, sizeof(packet_bytes), 0,
           (struct sockaddr *)&SM[socket_index].peer_addr, sizeof(SM[socket_index].peer_addr));
    SM[socket_index].send_window.sent_at[buffer_index] = time(NULL);
}

static void send_new_packet(int socket_index, int buffer_index) {
    char packet_bytes[KTP_HEADER_SIZE + MSG_SIZE];
    SM[socket_index].send_window.last_transmitted = next_seq(SM[socket_index].send_window.last_transmitted);
    uint8_t sequence_number = SM[socket_index].send_window.last_transmitted;
    SM[socket_index].send_window.sequence_by_slot[buffer_index] = sequence_number;
    build_packet(packet_bytes, "DATA", sequence_number, SM[socket_index].recv_window.available_slots,
                 SM[socket_index].buffers.outbound[buffer_index]);
    sendto(SM[socket_index].udp_fd, packet_bytes, sizeof(packet_bytes), 0,
           (struct sockaddr *)&SM[socket_index].peer_addr, sizeof(SM[socket_index].peer_addr));
    SM[socket_index].send_window.sent_at[buffer_index] = time(NULL);
}

static void slide_sender_window(int socket_index, uint8_t ack_sequence) {
    window *send_window = &SM[socket_index].send_window;
    while (send_window->head_index != send_window->tail_index &&
           send_window->sequence_by_slot[send_window->head_index] != next_seq(ack_sequence) &&
           send_window->sequence_by_slot[send_window->head_index] != 0) {
        int slot_index = send_window->head_index;
        send_window->sequence_by_slot[slot_index] = 0;
        send_window->sent_at[slot_index] = -1;
        memset(SM[socket_index].buffers.outbound[slot_index], 0, MSG_SIZE);
        send_window->head_index = (send_window->head_index + 1) % BUF_SIZE;
    }
    send_window->last_acknowledged = ack_sequence;
}

static bool ensure_udp_socket_ready(int socket_index) {
    if (SM[socket_index].udp_fd != -1) {
        return true;
    }

    SM[socket_index].udp_fd = socket(AF_INET, SOCK_DGRAM, 0);
    printf("Created UDP socket fd %d for k_sockfd %d\n", SM[socket_index].udp_fd, socket_index);
    if (SM[socket_index].udp_fd < 0) {
        perror("socket");
        return false;
    }

    if (bind(SM[socket_index].udp_fd, (struct sockaddr *)&SM[socket_index].local_addr, sizeof(SM[socket_index].local_addr)) < 0) {
        perror("bind");
        close(SM[socket_index].udp_fd);
        SM[socket_index].udp_fd = -1;
        return false;
    }

    printf("Bound UDP socket fd %d for k_sockfd %d to Source IP : %s, PORT : %d\n",
           SM[socket_index].udp_fd, socket_index,
           inet_ntoa(SM[socket_index].local_addr.sin_addr), ntohs(SM[socket_index].local_addr.sin_port));
    return true;
}

static void prepare_receiver_cycle(receiver_cycle *cycle) {
    FD_ZERO(&cycle->ready_set);
    cycle->max_fd = -1;

    for (int socket_index = 0; socket_index < N; socket_index++) {
        Wait(semid, socket_index);
        if (!SM[socket_index].is_free && SM[socket_index].is_bound) {
            if (!ensure_udp_socket_ready(socket_index)) {
                Signal(semid, socket_index);
                continue;
            }
            FD_SET(SM[socket_index].udp_fd, &cycle->ready_set);
            if (SM[socket_index].udp_fd > cycle->max_fd) {
                cycle->max_fd = SM[socket_index].udp_fd;
            }
        }
        Signal(semid, socket_index);
    }

    cycle->wait_timeout.tv_sec = 1;
    cycle->wait_timeout.tv_usec = 0;
}

static int wait_for_receiver_activity(receiver_cycle *cycle) {
    cycle->activity_count = select(cycle->max_fd + 1, &cycle->ready_set, NULL, NULL, &cycle->wait_timeout);
    return cycle->activity_count;
}

static void handle_timeout_duplicate_acks(void) {
    for (int socket_index = 0; socket_index < N; socket_index++) {
        Wait(semid, socket_index);
        time_t now = time(NULL);
        if (!SM[socket_index].is_free &&
            SM[socket_index].is_bound &&
            SM[socket_index].pending_duplicate_ack_count &&
            SM[socket_index].recv_window.available_slots > 0 &&
            SM[socket_index].last_ack_sent_at != -1 &&
            difftime(now, SM[socket_index].last_ack_sent_at) >= SM[socket_index].pending_duplicate_ack_count * T) {
            char packet_bytes[KTP_HEADER_SIZE];
            build_packet(packet_bytes, "ACK\0", SM[socket_index].last_ack_sent,
                         SM[socket_index].recv_window.available_slots, NULL);
            sendto(SM[socket_index].udp_fd, packet_bytes, KTP_HEADER_SIZE, 0,
                   (struct sockaddr *)&SM[socket_index].peer_addr, sizeof(SM[socket_index].peer_addr));
            SM[socket_index].last_ack_sent_at = time(NULL);
            SM[socket_index].pending_duplicate_ack_count++;
        }
        Signal(semid, socket_index);
    }
}

static bool packet_from_expected_peer(int socket_index, const struct sockaddr_in *source_addr) {
    return source_addr->sin_addr.s_addr == SM[socket_index].peer_addr.sin_addr.s_addr &&
           source_addr->sin_port == SM[socket_index].peer_addr.sin_port;
}

static void handle_ack_packet(int socket_index, const parsed_packet *decoded_packet) {
    SM[socket_index].send_window.available_slots = decoded_packet->advertised_window;
    printf("ACK received for seq %d on k_socket %d, sender window size updated to %d, last acknowledged seq = %d\n",
           decoded_packet->sequence_number, socket_index, decoded_packet->advertised_window,
           SM[socket_index].send_window.last_acknowledged);
    if ((uint8_t)(decoded_packet->sequence_number - SM[socket_index].send_window.last_acknowledged) < WINDOW_SIZE) {
        int previous_start = SM[socket_index].send_window.head_index;
        slide_sender_window(socket_index, decoded_packet->sequence_number);
        int updated_start = SM[socket_index].send_window.head_index;
        printf("Slided swnd for k_sockfd : %d from start = %d to start = %d\n",
               socket_index, previous_start, updated_start);
    }
}

static bool receiver_already_buffered_sequence(const window *recv_window, uint8_t sequence_number) {
    for (int scan_index = recv_window->head_index; scan_index != recv_window->tail_index; scan_index = (scan_index + 1) % BUF_SIZE) {
        if (recv_window->sequence_by_slot[scan_index] == sequence_number) {
            return true;
        }
    }
    return false;
}

static bool data_packet_outside_window(int socket_index, uint8_t sequence_number, uint8_t expected_sequence, window *recv_window) {
    uint8_t sequence_offset = (uint8_t)(sequence_number - expected_sequence);
    if (sequence_offset >= recv_window->available_slots - 1) {
        printf("Packet with seq %d outside receiver window, expected %d\n", sequence_number, expected_sequence);
        if ((uint8_t)(sequence_number - SM[socket_index].last_ack_sent) < WINDOW_SIZE) {
            printf("Packet with seq %d is a new packet outside receiver window, sending ACK for last acknowledged seq %d\n",
                   sequence_number, SM[socket_index].last_ack_sent);
            char packet_bytes[KTP_HEADER_SIZE];
            build_packet(packet_bytes, "ACK\0", SM[socket_index].last_ack_sent,
                         SM[socket_index].recv_window.available_slots, NULL);
            sendto(SM[socket_index].udp_fd, packet_bytes, KTP_HEADER_SIZE, 0,
                   (struct sockaddr *)&SM[socket_index].peer_addr, sizeof(SM[socket_index].peer_addr));
            SM[socket_index].last_ack_sent_at = time(NULL);
        }
        return true;
    }
    return false;
}

static void store_data_packet(int socket_index, const parsed_packet *decoded_packet, uint8_t expected_sequence) {
    window *recv_window = &SM[socket_index].recv_window;
    if (receiver_already_buffered_sequence(recv_window, decoded_packet->sequence_number)) {
        return;
    }

    if (data_packet_outside_window(socket_index, decoded_packet->sequence_number, expected_sequence, recv_window)) {
        return;
    }

    int buffer_index = (recv_window->tail_index + (uint8_t)(decoded_packet->sequence_number - expected_sequence)) % BUF_SIZE;
    strcpy(SM[socket_index].buffers.inbound[buffer_index], decoded_packet->payload);
    recv_window->sequence_by_slot[buffer_index] = decoded_packet->sequence_number;
    recv_window->available_slots--;
    if (recv_window->available_slots == 0) {
        SM[socket_index].pending_duplicate_ack_count = true;
    }
    printf("Stored packet with seq %d at recv buffer index %d for k_socket %d\n",
           decoded_packet->sequence_number, buffer_index, socket_index);

    if (decoded_packet->sequence_number == expected_sequence) {
        while (recv_window->sequence_by_slot[recv_window->tail_index] != 0) {
            int contiguous_index = recv_window->tail_index;
            SM[socket_index].last_ack_sent = recv_window->sequence_by_slot[contiguous_index];
            printf("Sliding receiver window, ACKing seq %d for k_socket %d\n", SM[socket_index].last_ack_sent, socket_index);
            recv_window->sequence_by_slot[contiguous_index] = 0;
            recv_window->tail_index = (recv_window->tail_index + 1) % BUF_SIZE;
        }

        send_ack(socket_index, SM[socket_index].last_ack_sent);
        SM[socket_index].last_ack_sent_at = time(NULL);
        printf("Sent ACK for seq %d for k_socket %d\n", SM[socket_index].last_ack_sent, socket_index);
    }
}

static void handle_data_packet(int socket_index, const parsed_packet *decoded_packet) {
    window *recv_window = &SM[socket_index].recv_window;
    if (recv_window->available_slots == 0) {
        SM[socket_index].pending_duplicate_ack_count = 1;
        return;
    }

    SM[socket_index].pending_duplicate_ack_count = 0;
    uint8_t expected_sequence = next_seq(SM[socket_index].last_ack_sent);
    store_data_packet(socket_index, decoded_packet, expected_sequence);
}

static void process_ready_socket(int socket_index, const fd_set *ready_set) {
    if (SM[socket_index].is_free || !SM[socket_index].is_bound || !FD_ISSET(SM[socket_index].udp_fd, ready_set)) {
        return;
    }

    char packet_bytes[KTP_HEADER_SIZE + MSG_SIZE];
    struct sockaddr_in source_addr;
    socklen_t address_length = sizeof(source_addr);
    int received_length = recvfrom(SM[socket_index].udp_fd, packet_bytes, sizeof(packet_bytes), 0,
                                   (struct sockaddr *)&source_addr, &address_length);
    if (received_length < 0) {
        perror("recvfrom");
        return;
    }

    parsed_packet decoded_packet = {{0}, 0, 0, {0}};
    parse_packet(packet_bytes, &decoded_packet);

    printf("Packet received on k_socket %d: type = %s, seq = %d, rwnd = %d, msg = \n%s\n",
           socket_index, decoded_packet.type, decoded_packet.sequence_number,
           decoded_packet.advertised_window, decoded_packet.payload);

    if (dropMessage(P)) {
        printf("Packet dropped: type = %s, seq = %d, rwnd = %d\n",
               decoded_packet.type, decoded_packet.sequence_number, decoded_packet.advertised_window);
        return;
    }

    if (!packet_from_expected_peer(socket_index, &source_addr)) {
        return;
    }

    if (strcmp(decoded_packet.type, "ACK") == 0) {
        handle_ack_packet(socket_index, &decoded_packet);
    } else if (strcmp(decoded_packet.type, "DATA") == 0) {
        handle_data_packet(socket_index, &decoded_packet);
    }
}

void *threadR() {
    receiver_state current_state = RECEIVER_STATE_PREPARE_SELECT;
    receiver_cycle cycle = {{{0}}, {0, 0}, -1, 0};
    printf("Receiver thread started\n");

    while (1) {
        switch (current_state) {
            case RECEIVER_STATE_PREPARE_SELECT:
                printf("Receiver thread awake, checking for incoming packets\n");
                prepare_receiver_cycle(&cycle);
                current_state = RECEIVER_STATE_WAIT_FOR_ACTIVITY;
                break;

            case RECEIVER_STATE_WAIT_FOR_ACTIVITY:
                if (wait_for_receiver_activity(&cycle) < 0) {
                    perror("select");
                    current_state = RECEIVER_STATE_PREPARE_SELECT;
                    break;
                }
                current_state = (cycle.activity_count == 0)
                    ? RECEIVER_STATE_HANDLE_TIMEOUT
                    : RECEIVER_STATE_PROCESS_READY_SOCKETS;
                break;

            case RECEIVER_STATE_HANDLE_TIMEOUT:
                handle_timeout_duplicate_acks();
                current_state = RECEIVER_STATE_PREPARE_SELECT;
                break;

            case RECEIVER_STATE_PROCESS_READY_SOCKETS:
                for (int socket_index = 0; socket_index < N; socket_index++) {
                    Wait(semid, socket_index);
                    process_ready_socket(socket_index, &cycle.ready_set);
                    Signal(semid, socket_index);
                }
                current_state = RECEIVER_STATE_PREPARE_SELECT;
                break;
        }
    }
}

static bool sender_window_has_timeout(const window *send_window) {
    time_t now = time(NULL);
    for (int slot_index = send_window->head_index; slot_index != send_window->tail_index; slot_index = (slot_index + 1) % BUF_SIZE) {
        if (send_window->sequence_by_slot[slot_index] != 0 &&
            send_window->sent_at[slot_index] != -1 &&
            difftime(now, send_window->sent_at[slot_index]) >= T) {
            return true;
        }
    }
    return false;
}

static void retransmit_timed_out_packets(int socket_index) {
    window *send_window = &SM[socket_index].send_window;
    if (!sender_window_has_timeout(send_window)) {
        return;
    }

    for (int slot_index = send_window->head_index; slot_index != send_window->tail_index; slot_index = (slot_index + 1) % BUF_SIZE) {
        if (send_window->sequence_by_slot[slot_index] == 0 || send_window->sent_at[slot_index] == -1) {
            break;
        }
        printf("Timeout for packet with seq %d in buffer index %d for k_socket %d, retransmitting\n",
               send_window->sequence_by_slot[slot_index], slot_index, socket_index);
        retransmit_packet(socket_index, slot_index);
    }
}

static void transmit_unsent_packets(int socket_index) {
    window *send_window = &SM[socket_index].send_window;
    for (int slot_index = send_window->head_index;
         slot_index != send_window->tail_index && send_window->available_slots > 0;
         slot_index = (slot_index + 1) % BUF_SIZE) {
        if (SM[socket_index].buffers.outbound[slot_index][0] == '\0') {
            printf("No new packet to send for k_socket %d\n", socket_index);
            break;
        }
        if (send_window->sent_at[slot_index] != -1) {
            printf("Packet with seq %d in buffer index %d for k_socket %d already sent, skipping\n",
                   send_window->sequence_by_slot[slot_index], slot_index, socket_index);
            continue;
        }
        send_new_packet(socket_index, slot_index);
        send_window->available_slots--;
        printf("Sent new packet with seq %d from buffer index %d for k_socket %d, msg : \n%s\n",
               send_window->last_transmitted, slot_index, socket_index, SM[socket_index].buffers.outbound[slot_index]);
    }
}

static void handle_sender_socket(int socket_index) {
    if (SM[socket_index].is_free || !SM[socket_index].is_bound) {
        return;
    }

    retransmit_timed_out_packets(socket_index);
    transmit_unsent_packets(socket_index);
}

void *threadS() {
    sender_state current_state = SENDER_STATE_SLEEP;
    printf("Sender thread started\n");

    while (1) {
        switch (current_state) {
            case SENDER_STATE_SLEEP:
                sleep(T / 2);
                printf("Sender thread awake, checking for timeouts and new packets to send\n");
                current_state = SENDER_STATE_SCAN_SOCKETS;
                break;

            case SENDER_STATE_SCAN_SOCKETS:
                for (int socket_index = 0; socket_index < N; socket_index++) {
                    Wait(semid, socket_index);
                    handle_sender_socket(socket_index);
                    Signal(semid, socket_index);
                }
                current_state = SENDER_STATE_SLEEP;
                break;
        }
    }
}

static void run_garbage_collector_loop(void) {
    printf("Garbage collector process started\n");
    while (1) {
        sleep(T);
        for (int socket_index = 0; socket_index < N; socket_index++) {
            Wait(semid, socket_index);
            if (!SM[socket_index].is_free) {
                int owner_pid = SM[socket_index].owner_pid;
                if (kill(owner_pid, 0) == -1 && errno == ESRCH) {
                    Signal(semid, socket_index);
                    k_close(socket_index);
                    printf("Garbage collector closed socket %d\n", socket_index);
                    continue;
                }
            }
            Signal(semid, socket_index);
        }
    }
}

void cleanup(int signo) {
    if (is_garbage_collector_process) {
        if (signo == SIGSEGV) {
            printf("Program terminated due to segmentation fault\n");
        } else if (signo == SIGINT) {
            printf("Program terminated (Ctrl+C)\n");
        }
        exit(signo == -1 ? 1 : 0);
    }

    if (garbage_collector_pid > 0) {
        kill(garbage_collector_pid, SIGTERM);
        waitpid(garbage_collector_pid, NULL, 0);
    }

    if (shmid != -1) {
        if (shmctl(shmid, IPC_RMID, NULL) == -1) {
            perror("shmctl");
        } else {
            printf("Shared memory %d removed\n", shmid);
        }
    }

    if (semid != -1) {
        if (semctl(semid, 0, IPC_RMID) == -1) {
            perror("semctl");
        } else {
            printf("Semaphore set %d removed\n", semid);
        }
    }

    if (signo == SIGSEGV) {
        printf("Program terminated due to segmentation fault\n");
    } else if (signo == SIGINT) {
        printf("Program terminated (Ctrl+C)\n");
    }

    if (signo != -1) {
        exit(0);
    }
    exit(1);
}

static void initialize_shared_memory(void) {
    key_t shared_memory_key = ftok(".", 'H');
    shmid = shmget(shared_memory_key, N * sizeof(sockinfo), IPC_CREAT | 0666);
    if (shmid >= 0) {
        SM = (sockinfo *)shmat(shmid, NULL, 0);
    } else {
        perror("shmget");
        cleanup(-1);
    }

    for (int socket_index = 0; socket_index < N; socket_index++) {
        SM[socket_index].is_free = true;
        SM[socket_index].udp_fd = -1;
        SM[socket_index].owner_pid = -1;
    }
    printf("Shared memory created with id %d\n", shmid);
}

static void initialize_semaphore_set(void) {
    key_t semaphore_key = ftok(".", 'E');
    semid = semget(semaphore_key, N, IPC_CREAT | 0666);
    if (semid < 0) {
        perror("semget");
        cleanup(-1);
    }
    for (int socket_index = 0; socket_index < N; socket_index++) {
        semctl(semid, socket_index, SETVAL, 1);
    }
    printf("Semaphore set created with id %d\n", semid);
}

static void spawn_garbage_collector_process(void) {
    garbage_collector_pid = fork();
    if (garbage_collector_pid < 0) {
        perror("fork");
        cleanup(-1);
    }
    if (garbage_collector_pid == 0) {
        is_garbage_collector_process = true;
        signal(SIGINT, cleanup);
        signal(SIGSEGV, cleanup);
        run_garbage_collector_loop();
        exit(0);
    }
}

int main() {
    initialize_shared_memory();
    initialize_semaphore_set();

    signal(SIGINT, cleanup);
    signal(SIGSEGV, cleanup);
    spawn_garbage_collector_process();

    pthread_t receiver_thread;
    pthread_t sender_thread;
    pthread_create(&receiver_thread, NULL, threadR, NULL);
    pthread_create(&sender_thread, NULL, threadS, NULL);

    pthread_exit(NULL);
    return 0;
}