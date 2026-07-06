/*
Mini Project 1 Submission
Group Details:
Member 1 Name: Tanmay Amritkar
Member 1 Roll number: 23CS30066
Member 2 Name: Aditya Prakash
Member 2 Roll number: 23CS10092
*/

#pragma once

#include <arpa/inet.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>
#include <sys/wait.h>
#include <sys/sem.h>
#include <sys/ipc.h>
#include <sys/shm.h>
#include <errno.h>
#include <stdbool.h>
#include <stdint.h>

#define SOCK_KTP 101
#define BUF_SIZE 11
#define WINDOW_SIZE BUF_SIZE
#define MSG_SIZE 512
#define MSG_TYPE 4
#define SEQ_NUM_MOD 256
#define KTP_HEADER_SIZE (MSG_TYPE + 2*sizeof(uint8_t))
#define N 10
#define T 5
#define P 0.05

#define ENOSPACE ENOSPC
#define ENOTBOUND ENOTCONN
#define ENOMESSAGE ENOMSG

typedef struct {
    int head_index;
    int tail_index;
    int available_slots;
    uint8_t sequence_by_slot[BUF_SIZE];
    uint8_t last_acknowledged;
    uint8_t last_transmitted;
    time_t sent_at[BUF_SIZE];
} window;

typedef struct {
    char outbound[BUF_SIZE][MSG_SIZE + 1];
    char inbound[BUF_SIZE][MSG_SIZE + 1];
} socket_buffers;

typedef struct {
    int udp_fd;
    int owner_pid;
    struct sockaddr_in local_addr;
    struct sockaddr_in peer_addr;
    socket_buffers buffers;
    window send_window;
    window recv_window;
    int pending_duplicate_ack_count;
    uint8_t last_ack_sent;
    bool is_free;
    bool is_bound;
    time_t last_ack_sent_at;
} sockinfo;

int k_socket(int domain, int type, int protocol);

int k_bind(int sockfd, struct sockaddr* src, struct sockaddr* dest);

ssize_t k_sendto(int sockfd, const void* buf, size_t len, int flags, const struct sockaddr* dest_addr, socklen_t addrlen);

ssize_t k_recvfrom(int sockfd, void* buf, size_t len, int flags, struct sockaddr* src_addr, socklen_t *addrlen);

int k_close(int fd);

int dropMessage(float p);

window init_window();

static inline void _sem_op(int semid, int idx, int op) {
    struct sembuf sb = {(unsigned short)idx, (short)op, 0};
    semop(semid, &sb, 1);
}

#define Wait(semid, idx) _sem_op((semid), (idx), -1)
#define Signal(semid, idx) _sem_op((semid), (idx), +1)