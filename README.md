# Reliable UDP Transport

Computer Networks Lab : Mini Project 1

Tanmay Amritkar - 23CS30066 \
Aditya Prakash - 23CS10088

A user-space reliable transport layer built on top of UDP. The `ksocket` library adds sequencing, acknowledgements, sliding-window flow control, and retransmission so applications can send messages reliably between processes.

## Features

- **KTP sockets** — socket-like API (`k_socket`, `k_bind`, `k_sendto`, `k_recvfrom`, `k_close`) over UDP
- **Sliding window** — sender/receiver windows with cumulative ACKs and timeout-based retransmission
- **Shared memory IPC** — `initksocket` daemon manages sockets across user processes via shared memory and semaphores
- **Simulated loss** — `dropMessage(p)` randomly drops packets to test reliability under unreliable channels

## Results

A text file (`input.txt`, 241 messages) was transferred between sender and receiver processes while varying the packet-drop probability `p`. All messages were delivered correctly in every run; retransmissions increased as loss rose.

| p | Total transmissions | Messages | Avg transmissions / message |
|--:|--------------------:|---------:|----------------------------:|
| 0.05 | 249 | 241 | 1.03 |
| 0.10 | 265 | 241 | 1.10 |
| 0.15 | 280 | 241 | 1.16 |
| 0.20 | 295 | 241 | 1.22 |
| 0.25 | 365 | 241 | 1.51 |
| 0.30 | 388 | 241 | 1.61 |
| 0.35 | 357 | 241 | 1.48 |
| 0.40 | 437 | 241 | 1.81 |
| 0.45 | 537 | 241 | 2.23 |
| 0.50 | 637 | 241 | 2.64 |

At low loss (p ≤ 0.20), overhead stays near 1 transmission per message. At higher loss, retransmissions grow roughly linearly, showing the protocol recovers reliably without data loss.

## Setup and Running

## Run locally

1. `make runinit` to start initksocket
2. `make runuser` to start 2 user processes (1 sender-receiver pair) \
    `make runuser MULTIPLE=1` to start 4 user processes (2 sender-receiver pairs)


## Cleanup

1. `make clean` retains the library created and the input file
2. `make deepclean` 
