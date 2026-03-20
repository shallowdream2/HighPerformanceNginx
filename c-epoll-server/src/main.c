/*
 * main.c – High-performance echo server using epoll ET mode + thread pool.
 *
 * Architecture:
 *   Main thread:  epoll_wait loop (single Reactor)
 *                 ├─ Accept new connections → set non-blocking, register EPOLLIN|EPOLLET
 *                 └─ On EPOLLIN → submit read/echo task to thread pool
 *
 *   Thread pool:  Worker threads handle the actual read/write.
 *                 ET mode requires draining all data in one go (loop until EAGAIN).
 *
 * Key interview points about this implementation:
 *   1. ET (Edge-Triggered) vs LT (Level-Triggered):
 *      - ET only notifies once per state change → MUST read until EAGAIN.
 *      - If you don't drain the buffer, you lose events (classic ET pitfall).
 *      - LT re-notifies as long as data is available → simpler but more syscalls.
 *
 *   2. Non-blocking I/O is MANDATORY with ET mode.
 *      - Without it, read() blocks on the last partial read, stalling the thread.
 *
 *   3. EAGAIN handling:
 *      - When read() returns -1 with errno==EAGAIN, the buffer is fully drained.
 *      - This is NOT an error; it's the expected "done reading" signal in ET mode.
 *
 *   4. Thread safety:
 *      - Each fd is only processed by one thread at a time (via EPOLLONESHOT or
 *        careful design). Here we re-arm after the task completes.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/epoll.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <pthread.h>
#include "../include/server.h"

static volatile int g_running = 1;
static int g_epoll_fd = -1;

/* ── Signal handler for graceful shutdown ─────────────────────────── */
static void signal_handler(int sig) {
    (void)sig;
    g_running = 0;
}

/* ── Set a file descriptor to non-blocking mode ──────────────────── */
int set_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags == -1) {
        perror("fcntl F_GETFL");
        return -1;
    }
    if (fcntl(fd, F_SETFL, flags | O_NONBLOCK) == -1) {
        perror("fcntl F_SETFL");
        return -1;
    }
    return 0;
}

/* ── Client data context for the thread pool task ────────────────── */
typedef struct {
    int fd;
} client_ctx_t;

/*
 * handle_client_data – Called by a worker thread to echo data.
 *
 * ET mode contract: we MUST read in a loop until EAGAIN.
 * If we stop early, the kernel won't re-notify us for remaining data.
 */
void handle_client_data(void *arg) {
    client_ctx_t *ctx = (client_ctx_t *)arg;
    int fd = ctx->fd;
    free(ctx);

    char buf[BUFFER_SIZE];
    ssize_t total_read = 0;

    for (;;) {
        ssize_t n = read(fd, buf, sizeof(buf));

        if (n > 0) {
            total_read += n;
            /*
             * Echo back: write all data we just read.
             * In production, you'd also loop write() to handle partial writes.
             */
            ssize_t written = 0;
            while (written < n) {
                ssize_t w = write(fd, buf + written, n - written);
                if (w < 0) {
                    if (errno == EAGAIN || errno == EWOULDBLOCK) {
                        /* Output buffer full – in a real server, you'd register
                         * EPOLLOUT and resume later. For echo, we spin briefly. */
                        usleep(100);
                        continue;
                    }
                    perror("write");
                    close(fd);
                    return;
                }
                written += w;
            }
        } else if (n == 0) {
            /* Client closed the connection. */
            close(fd);
            return;
        } else {
            /* n < 0 */
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                /*
                 * ★ KEY ET MODE BEHAVIOR ★
                 * EAGAIN means we've drained all available data.
                 * This is the normal exit path, NOT an error.
                 */
                break;
            }
            /* Real error. */
            perror("read");
            close(fd);
            return;
        }
    }

    /*
     * Re-arm this fd in epoll with EPOLLONESHOT so the next event
     * dispatches to exactly one worker thread.
     */
    struct epoll_event ev;
    ev.events = EPOLLIN | EPOLLET | EPOLLONESHOT;
    ev.data.fd = fd;
    if (epoll_ctl(g_epoll_fd, EPOLL_CTL_MOD, fd, &ev) == -1) {
        perror("epoll_ctl MOD");
        close(fd);
    }
}

/* ── Create and bind the listening socket ────────────────────────── */
static int create_listen_socket(int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        perror("socket");
        return -1;
    }

    /* SO_REUSEADDR avoids "address already in use" on restart. */
    int opt = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt));

    /* Disable Nagle's algorithm for lower latency. */
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &opt, sizeof(opt));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(port);

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind");
        close(fd);
        return -1;
    }

    if (listen(fd, LISTEN_BACKLOG) < 0) {
        perror("listen");
        close(fd);
        return -1;
    }

    set_nonblocking(fd);
    return fd;
}

int main(int argc, char *argv[]) {
    int port = DEFAULT_PORT;
    int num_threads = THREAD_POOL_SIZE;

    /* Simple argument parsing. */
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "-p") == 0 && i + 1 < argc) {
            port = atoi(argv[++i]);
        } else if (strcmp(argv[i], "-t") == 0 && i + 1 < argc) {
            num_threads = atoi(argv[++i]);
        }
    }

    /* Install signal handlers. */
    signal(SIGINT, signal_handler);
    signal(SIGTERM, signal_handler);
    signal(SIGPIPE, SIG_IGN);  /* Ignore broken pipe. */

    /* Create listening socket. */
    int listen_fd = create_listen_socket(port);
    if (listen_fd < 0) {
        return EXIT_FAILURE;
    }
    printf("[main] echo server listening on port %d\n", port);

    /* Create epoll instance. */
    g_epoll_fd = epoll_create1(0);
    if (g_epoll_fd < 0) {
        perror("epoll_create1");
        return EXIT_FAILURE;
    }

    /* Register the listening socket with epoll (LT mode for accept). */
    struct epoll_event ev;
    ev.events = EPOLLIN;  /* LT for listen fd is fine – simpler accept loop. */
    ev.data.fd = listen_fd;
    if (epoll_ctl(g_epoll_fd, EPOLL_CTL_ADD, listen_fd, &ev) == -1) {
        perror("epoll_ctl ADD listen");
        return EXIT_FAILURE;
    }

    /* Create thread pool. */
    thread_pool_t *pool = thread_pool_create(num_threads);
    if (!pool) {
        return EXIT_FAILURE;
    }
    printf("[main] thread pool: %d workers\n", num_threads);

    /* ── Main event loop (Reactor) ───────────────────────────────── */
    struct epoll_event events[MAX_EVENTS];

    while (g_running) {
        int nfds = epoll_wait(g_epoll_fd, events, MAX_EVENTS, 1000 /* 1s timeout */);
        if (nfds < 0) {
            if (errno == EINTR) continue;  /* Interrupted by signal. */
            perror("epoll_wait");
            break;
        }

        for (int i = 0; i < nfds; i++) {
            if (events[i].data.fd == listen_fd) {
                /* ── Accept new connections ─────────────────────── */
                for (;;) {
                    struct sockaddr_in client_addr;
                    socklen_t len = sizeof(client_addr);
                    int client_fd = accept(listen_fd,
                                           (struct sockaddr *)&client_addr, &len);
                    if (client_fd < 0) {
                        if (errno == EAGAIN || errno == EWOULDBLOCK) {
                            break;  /* All pending connections accepted. */
                        }
                        perror("accept");
                        break;
                    }

                    set_nonblocking(client_fd);

                    /* Register client fd with ET mode + ONESHOT. */
                    struct epoll_event client_ev;
                    client_ev.events = EPOLLIN | EPOLLET | EPOLLONESHOT;
                    client_ev.data.fd = client_fd;
                    if (epoll_ctl(g_epoll_fd, EPOLL_CTL_ADD, client_fd,
                                  &client_ev) == -1) {
                        perror("epoll_ctl ADD client");
                        close(client_fd);
                    }
                }
            } else {
                /* ── Data ready on a client fd ─────────────────── */
                if (events[i].events & (EPOLLERR | EPOLLHUP)) {
                    close(events[i].data.fd);
                    continue;
                }

                client_ctx_t *ctx = malloc(sizeof(client_ctx_t));
                if (!ctx) {
                    close(events[i].data.fd);
                    continue;
                }
                ctx->fd = events[i].data.fd;
                thread_pool_submit(pool, handle_client_data, ctx);
            }
        }
    }

    /* ── Cleanup ─────────────────────────────────────────────────── */
    printf("\n[main] shutting down...\n");
    thread_pool_destroy(pool);
    close(listen_fd);
    close(g_epoll_fd);
    printf("[main] done.\n");
    return EXIT_SUCCESS;
}
