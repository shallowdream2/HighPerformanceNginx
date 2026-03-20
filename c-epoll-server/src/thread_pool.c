/*
 * thread_pool.c – Fixed-size thread pool implementation.
 *
 * Design notes:
 *   - A mutex + condition variable protects the task queue.
 *   - Workers sleep on the condition variable when idle (no busy-wait).
 *   - Graceful shutdown: set shutdown flag, broadcast, then join all threads.
 */
#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include "../include/server.h"

static void *worker_thread(void *arg) {
    thread_pool_t *pool = (thread_pool_t *)arg;

    for (;;) {
        pthread_mutex_lock(&pool->lock);

        /* Wait for a task or shutdown signal. */
        while (pool->task_count == 0 && !pool->shutdown) {
            pthread_cond_wait(&pool->notify, &pool->lock);
        }

        if (pool->shutdown) {
            pthread_mutex_unlock(&pool->lock);
            pthread_exit(NULL);
        }

        /* Dequeue a task. */
        task_t *task = pool->head;
        pool->head = task->next;
        if (pool->head == NULL) {
            pool->tail = NULL;
        }
        pool->task_count--;

        pthread_mutex_unlock(&pool->lock);

        /* Execute the task outside the lock. */
        task->function(task->arg);
        free(task);
    }
    return NULL;
}

thread_pool_t *thread_pool_create(int thread_count) {
    thread_pool_t *pool = calloc(1, sizeof(thread_pool_t));
    if (!pool) {
        perror("calloc pool");
        return NULL;
    }

    pool->thread_count = thread_count;
    pool->threads = calloc(thread_count, sizeof(pthread_t));
    if (!pool->threads) {
        perror("calloc threads");
        free(pool);
        return NULL;
    }

    pthread_mutex_init(&pool->lock, NULL);
    pthread_cond_init(&pool->notify, NULL);

    for (int i = 0; i < thread_count; i++) {
        if (pthread_create(&pool->threads[i], NULL, worker_thread, pool) != 0) {
            perror("pthread_create");
            thread_pool_destroy(pool);
            return NULL;
        }
    }

    printf("[thread_pool] created pool with %d threads\n", thread_count);
    return pool;
}

int thread_pool_submit(thread_pool_t *pool, void (*function)(void *), void *arg) {
    task_t *task = malloc(sizeof(task_t));
    if (!task) {
        perror("malloc task");
        return -1;
    }
    task->function = function;
    task->arg = arg;
    task->next = NULL;

    pthread_mutex_lock(&pool->lock);

    if (pool->tail) {
        pool->tail->next = task;
    } else {
        pool->head = task;
    }
    pool->tail = task;
    pool->task_count++;

    pthread_cond_signal(&pool->notify);
    pthread_mutex_unlock(&pool->lock);
    return 0;
}

void thread_pool_destroy(thread_pool_t *pool) {
    if (!pool) return;

    pthread_mutex_lock(&pool->lock);
    pool->shutdown = 1;
    pthread_cond_broadcast(&pool->notify);
    pthread_mutex_unlock(&pool->lock);

    for (int i = 0; i < pool->thread_count; i++) {
        pthread_join(pool->threads[i], NULL);
    }

    /* Drain remaining tasks. */
    task_t *task = pool->head;
    while (task) {
        task_t *next = task->next;
        free(task);
        task = next;
    }

    pthread_mutex_destroy(&pool->lock);
    pthread_cond_destroy(&pool->notify);
    free(pool->threads);
    free(pool);
    printf("[thread_pool] destroyed\n");
}
