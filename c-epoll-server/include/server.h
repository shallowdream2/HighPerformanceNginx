#ifndef EPOLL_SERVER_H
#define EPOLL_SERVER_H

#include <stdint.h>

/* ── Configuration ────────────────────────────────────────────────── */
#define MAX_EVENTS      1024
#define BUFFER_SIZE     4096
#define THREAD_POOL_SIZE 4
#define LISTEN_BACKLOG  1024
#define DEFAULT_PORT    9090

/* ── Thread pool ──────────────────────────────────────────────────── */
typedef struct task {
    void (*function)(void *arg);
    void *arg;
    struct task *next;
} task_t;

typedef struct {
    task_t *head;
    task_t *tail;
    pthread_mutex_t lock;
    pthread_cond_t  notify;
    pthread_t      *threads;
    int             thread_count;
    int             task_count;
    int             shutdown;
} thread_pool_t;

thread_pool_t *thread_pool_create(int thread_count);
int            thread_pool_submit(thread_pool_t *pool, void (*function)(void *), void *arg);
void           thread_pool_destroy(thread_pool_t *pool);

/* ── Utility ─────────────────────────────────────────────────────── */
int  set_nonblocking(int fd);
void handle_client_data(void *arg);

#endif /* EPOLL_SERVER_H */
