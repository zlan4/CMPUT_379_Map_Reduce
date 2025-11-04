#include "threadpool.h"
#include <stdlib.h>
#include <stdio.h>
#include <unistd.h>
#include <sys/stat.h>

ThreadPool_t* ThreadPool_create(unsigned int num) {
    // Allocate memory for the thread pool
    ThreadPool_t* tp = (ThreadPool_t*)malloc(sizeof(ThreadPool_t));
    if (!tp) {
        return NULL;
    }
    // Initialize job queue to empty state
    tp->jobs.head = NULL;
    tp->jobs.size = 0;
    tp->active_threads = 0;
    // Initialize synchronization primitives
    pthread_mutex_init(&tp->jobs.mutex, NULL); // Mutex for protecting shared data
    pthread_cond_init(&tp->jobs.cond, NULL); // Signal when job available
    pthread_cond_init(&tp->jobs.empty_cond, NULL); // Signal when queue is empty
    pthread_cond_init(&tp->jobs.idle_cond, NULL); // Signal when all threads are idle
    // Allocate array to store thread information
    tp->threads = (pthread_t*)malloc(sizeof(pthread_t) * num);
    tp->num_threads = num;
    tp->shutdown = false; // Pool is active
    // Create the number of worker threads required
    for (unsigned int i = 0; i < num; i++) {
        pthread_create(&tp->threads[i], NULL, (void*(*)(void*))Thread_run, tp);
    }
    return tp;
}

void ThreadPool_destroy(ThreadPool_t* tp) {
    if (!tp) {
        return;
    }
    // Signal all threads to shutdown
    pthread_mutex_lock(&tp->jobs.mutex);
    tp->shutdown = true; // Set shutdown flag
    pthread_cond_broadcast(&tp->jobs.cond); // Wake all waiting threads
    pthread_mutex_unlock(&tp->jobs.mutex);
    // Wait for all threads to finish execution and terminate
    for (unsigned int i = 0; i < tp->num_threads; i++) {
        pthread_join(tp->threads[i], NULL);
    }
    // Free jobs
    ThreadPool_job_t* job = tp->jobs.head;
    while (job) {
        ThreadPool_job_t* next = job->next;
        free(job);
        job = next;
    }
    // Destroy synchronization primitives
    pthread_mutex_destroy(&tp->jobs.mutex);
    pthread_cond_destroy(&tp->jobs.cond);
    pthread_cond_destroy(&tp->jobs.empty_cond);
    pthread_cond_destroy(&tp->jobs.idle_cond);
    free(tp->threads);
    free(tp);
}

bool ThreadPool_add_job(ThreadPool_t* tp, thread_func_t func, void* arg, unsigned long job_size) {
    if (!tp || !func) {
        return false;
    }
    // Allocate memory for job
    ThreadPool_job_t* new_job = (ThreadPool_job_t*)malloc(sizeof(ThreadPool_job_t));
    if (!new_job) {
        return false;
    }
    // Initialize new job
    new_job->func = func; // Function for thread to run
    new_job->arg = arg; // Arguments for function
    new_job->job_size = job_size; // Job size (needed for SJF scheduling)
    new_job->next = NULL;
    // Insert job in sorted order by job_size from smallest to biggest
    pthread_mutex_lock(&tp->jobs.mutex); // Lock
    ThreadPool_job_t** current = &tp->jobs.head;
    while (*current != NULL && (*current)->job_size <= new_job->job_size) {
        current = &(*current)->next;
    }
    new_job->next = *current;
    *current = new_job;
    tp->jobs.size++;
    // Signal a waiting thread in the pool that a job is ready
    pthread_cond_signal(&tp->jobs.cond);
    pthread_mutex_unlock(&tp->jobs.mutex); // Unlock
    return true;
}

ThreadPool_job_t* ThreadPool_get_job(ThreadPool_t* tp) {
    if (!tp) {
        return NULL;
    }
    pthread_mutex_lock(&tp->jobs.mutex); // Lock
    // Wait while there are no jobs and the thread pool isn't being shut down
    // The mutex lock is released while waiting and reacquired after the thread wakes up
    while (tp->jobs.size == 0 && !tp->shutdown) {
        pthread_cond_wait(&tp->jobs.cond, &tp->jobs.mutex);
    }
    // If shutdown flag is set, signal thread to exit
    if (tp->shutdown) {
        pthread_mutex_unlock(&tp->jobs.mutex);
        return NULL;
    }
    // Get the first job in the queue
    ThreadPool_job_t* job = tp->jobs.head;
    if (job) {
        tp->jobs.head = job->next;
        tp->jobs.size--;
        tp->active_threads++;
        // If the job queue is now empty, the empty condition is signaled
        if (tp->jobs.size == 0) {
            pthread_cond_signal(&tp->jobs.empty_cond);
        }
    }
    pthread_mutex_unlock(&tp->jobs.mutex); // Unlock
    return job;
}

void* Thread_run(ThreadPool_t* tp) {
    if (!tp) {
        return NULL;
    }
    // Continuously process jobs until shutdown
    while (true) {
        ThreadPool_job_t* job = ThreadPool_get_job(tp);
        if (!job) {
            break;
        }
        // Execute function
        job->func(job->arg);
        free(job);
        pthread_mutex_lock(&tp->jobs.mutex); // Lock
        tp->active_threads--;
        // If no threads are active and the job queue is empty, the idle condition is signaled
        if (tp->active_threads == 0 && tp->jobs.size == 0) {
            pthread_cond_signal(&tp->jobs.idle_cond);
        }
        pthread_mutex_unlock(&tp->jobs.mutex); // Unlock
    }
    return NULL;
}

void ThreadPool_check(ThreadPool_t* tp) {
    if (!tp) {
        return;
    }
    // Wait if there are threads in the pool or there are still active threads
    pthread_mutex_lock(&tp->jobs.mutex); // Lock
    while (tp->jobs.size > 0 || tp->active_threads > 0) {
        if (tp->jobs.size > 0) {
            // Wait until the job queue is empty
            pthread_cond_wait(&tp->jobs.empty_cond, &tp->jobs.mutex);
        } else {
            // Wait until there are no more active threads
            pthread_cond_wait(&tp->jobs.idle_cond, &tp->jobs.mutex);
        }
    }
    pthread_mutex_unlock(&tp->jobs.mutex); // Unlock
}