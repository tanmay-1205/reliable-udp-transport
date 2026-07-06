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
#include <time.h>

int semid, shmid;
sockinfo *SM;

static bool is_valid_socket_signature(int domain, int type, int protocol) {
    return domain == AF_INET && type == SOCK_KTP && protocol == 0;
}

static bool shared_memory_ready(void) {
    return SM != NULL;
}

static bool send_window_is_full(const window *queue_window) {
    return (queue_window->tail_index + 1) % BUF_SIZE == queue_window->head_index;
}

static bool recv_window_is_empty(const window *queue_window) {
    return queue_window->available_slots == WINDOW_SIZE - 1 || queue_window->head_index == queue_window->tail_index;
}

static void clear_socket_buffers(sockinfo *entry) {
    memset(entry->buffers.outbound, 0, sizeof(entry->buffers.outbound));
    memset(entry->buffers.inbound, 0, sizeof(entry->buffers.inbound));
}

static void initialize_socket_entry(sockinfo *entry) {
    entry->is_free = false;
    entry->is_bound = false;
    entry->udp_fd = -1;
    entry->pending_duplicate_ack_count = 0;
    entry->last_ack_sent = 0;
    entry->last_ack_sent_at = -1;
    entry->owner_pid = getpid();
    memset(&entry->local_addr, 0, sizeof(entry->local_addr));
    memset(&entry->peer_addr, 0, sizeof(entry->peer_addr));
    entry->send_window = init_window();
    entry->recv_window = init_window();
    clear_socket_buffers(entry);
}

static bool destination_matches_binding(const sockinfo *entry, const struct sockaddr_in *peer_addr) {
    return entry->is_bound &&
        peer_addr->sin_port == entry->peer_addr.sin_port &&
        peer_addr->sin_addr.s_addr == entry->peer_addr.sin_addr.s_addr;
}

static void queue_outbound_payload(sockinfo *entry, const void *payload, size_t payload_len, int *buffer_index) {
    int slot_index = entry->send_window.tail_index;
    memcpy(entry->buffers.outbound[slot_index], payload, payload_len);
    entry->buffers.outbound[slot_index][payload_len] = '\0';
    entry->send_window.tail_index = (entry->send_window.tail_index + 1) % BUF_SIZE;
    *buffer_index = slot_index;
}

static ssize_t dequeue_inbound_payload(sockinfo *entry, void *payload) {
    int slot_index = entry->recv_window.head_index;
    strcpy((char *)payload, entry->buffers.inbound[slot_index]);
    memset(entry->buffers.inbound[slot_index], 0, MSG_SIZE);
    printf("k_recvfrom: Received message for k_socket %d from buffer index %d, msg : \n%s\n",
           (int)(entry - SM), slot_index, (char *)payload);
    entry->recv_window.head_index = (entry->recv_window.head_index + 1) % BUF_SIZE;
    entry->recv_window.available_slots++;
    return (ssize_t)strlen((char *)payload);
}

static void reset_socket_entry(sockinfo *entry) {
    if (entry->udp_fd >= 0) {
        close(entry->udp_fd);
    }

    entry->is_free = true;
    entry->is_bound = false;
    entry->owner_pid = -1;
    entry->udp_fd = -1;
    entry->pending_duplicate_ack_count = false;
    entry->last_ack_sent = 0;
    entry->last_ack_sent_at = -1;

    memset(&entry->local_addr, 0, sizeof(entry->local_addr));
    memset(&entry->peer_addr, 0, sizeof(entry->peer_addr));
    clear_socket_buffers(entry);

    entry->send_window = init_window();
    entry->recv_window = init_window();
    entry->recv_window.available_slots = BUF_SIZE;
}

int k_socket(int domain, int type, int protocol) {
    if (!is_valid_socket_signature(domain, type, protocol)) {
        return -1;
    }

    printf("k_socket called with domain = %d, type = %d, protocol = %d\n", domain, type, protocol);

    if (!shared_memory_ready()) {
        printf("Shared memory is not created\n");
        return -1;
    }

    for (int slot_index = 0; slot_index < N; slot_index++) {
        printf("k_socket: Checking socket index %d, isfree = ", slot_index);
        fflush(stdout);
        printf("%d\n", SM[slot_index].is_free);
        fflush(stdout);

        Wait(semid, slot_index);
        if (SM[slot_index].is_free) {
            initialize_socket_entry(&SM[slot_index]);
            printf("Socket created with k_sockfd : %d\n", slot_index);
            Signal(semid, slot_index);
            return slot_index;
        }
        Signal(semid, slot_index);
    }

    errno = ENOSPACE;
    return -1;
}

int k_bind(int sockfd, struct sockaddr *src, struct sockaddr *dest) {
    Wait(semid, sockfd);
    if (sockfd < 0 || sockfd >= N || SM[sockfd].is_free) {
        Signal(semid, sockfd);
        return -1;
    }

    SM[sockfd].is_bound = true;
    SM[sockfd].peer_addr = *((struct sockaddr_in *)dest);
    SM[sockfd].local_addr = *((struct sockaddr_in *)src);
    printf("Binding k_sockfd %d to Dest IP : %s, PORT : %d\n",
           sockfd, inet_ntoa(SM[sockfd].peer_addr.sin_addr), ntohs(SM[sockfd].peer_addr.sin_port));
    Signal(semid, sockfd);
    return 0;
}

ssize_t k_sendto(int sockfd, const void *buf, size_t len, int flags, const struct sockaddr *dest_addr, socklen_t addrlen) {
    (void)flags;
    (void)addrlen;

    if (sockfd < 0 || sockfd >= N) {
        errno = EBADF;
        return -1;
    }

    Wait(semid, sockfd);
    if (SM[sockfd].is_free) {
        Signal(semid, sockfd);
        return -1;
    }

    const struct sockaddr_in *peer_addr = (const struct sockaddr_in *)dest_addr;
    if (!destination_matches_binding(&SM[sockfd], peer_addr)) {
        printf("k_sendto: Socket %d not bound to the specified destination\n", sockfd);
        errno = ENOTBOUND;
        Signal(semid, sockfd);
        return -1;
    }

    if (send_window_is_full(&SM[sockfd].send_window)) {
        printf("k_sendto: Socket %d sender window full, cannot send new packet\n", sockfd);
        errno = ENOSPACE;
        Signal(semid, sockfd);
        return -1;
    }

    int buffer_index = -1;
    queue_outbound_payload(&SM[sockfd], buf, len, &buffer_index);
    printf("k_sendto : Buffered message for k_socket %d at buffer index %d, msg : \n%s\n",
           sockfd, buffer_index, SM[sockfd].buffers.outbound[buffer_index]);
    Signal(semid, sockfd);
    return len;
}

ssize_t k_recvfrom(int sockfd, void *buf, size_t len, int flags, struct sockaddr *src_addr, socklen_t *addrlen) {
    (void)len;
    (void)flags;
    (void)src_addr;
    (void)addrlen;

    Wait(semid, sockfd);
    if (sockfd < 0 || sockfd >= N || SM[sockfd].is_free) {
        Signal(semid, sockfd);
        return -1;
    }

    if (recv_window_is_empty(&SM[sockfd].recv_window)) {
        printf("k_recvfrom: Socket %d receiver window empty, no message to receive\n", sockfd);
        errno = ENOMESSAGE;
        Signal(semid, sockfd);
        return -1;
    }

    ssize_t payload_size = dequeue_inbound_payload(&SM[sockfd], buf);
    Signal(semid, sockfd);
    return payload_size;
}

int k_close(int fd) {
    if (fd < 0 || fd >= N) {
        return -1;
    }

    Wait(semid, fd);
    if (SM[fd].is_free) {
        Signal(semid, fd);
        return -1;
    }

    reset_socket_entry(&SM[fd]);
    Signal(semid, fd);
    return 0;
}

int dropMessage(float p) {
    srand(time(NULL));
    return ((float)rand() / RAND_MAX) < p;
}

window init_window() {
    window queue_window;
    queue_window.head_index = 0;
    queue_window.tail_index = 0;
    queue_window.available_slots = WINDOW_SIZE - 1;
    queue_window.last_acknowledged = 0;
    queue_window.last_transmitted = 0;

    for (int slot_index = 0; slot_index < BUF_SIZE; slot_index++) {
        queue_window.sequence_by_slot[slot_index] = 0;
        queue_window.sent_at[slot_index] = -1;
    }

    return queue_window;
}