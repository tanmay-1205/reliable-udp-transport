# Reliable UDP Transport

Computer Networks Lab : Mini Project 1

Tanmay Amritkar - 23CS30066 \
Aditya Prakash - 23CS10088

A user-space reliable transport layer built on top of UDP. The `ksocket` library adds sequencing, acknowledgements, sliding-window flow control, and retransmission so applications can send messages reliably between processes.

## Setup and Running

## Run locally

1. `make runinit` to start initksocket
2. `make runuser` to start 2 user processes (1 sender-receiver pair) \
    `make runuser MULTIPLE=1` to start 4 user processes (2 sender-receiver pairs)


## Cleanup

1. `make clean` retains the library created and the input file
2. `make deepclean` 
