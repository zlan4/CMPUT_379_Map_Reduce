#include "mapreduce.h"
#include "threadpool.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <pthread.h>
#include <sys/stat.h>

// Thread-local storage key for accessing MapReduce context from any thread
static pthread_key_t context_key;

// Key-value pair structure for storing intermediate map outputs, organized as a linked list
typedef struct KeyValue {
    char* key;
    char* value;
    struct KeyValue* next;
} KeyValue;

// Partition structure for organizing intermediate data by hash value, implemented as a linked list
typedef struct Partition {
    KeyValue* head;
    pthread_mutex_t mutex; // Mutext lock for the partition
    int size; // Number of key-value pairs in the partition
} Partition;

// Main MapReduce context structure holding all runtime state and passed via thread-local storage to MR_Emit and MR_GetNext
typedef struct MR_Context {
    ThreadPool_t* thread_pool; // Thread pool
    Partition* partitions; // Array of partitions
    int num_partitions; // Number of partitions
    Mapper user_mapper; // Mapper
    Reducer user_reducer; // Reducer
} MR_Context;

// djb2 hash function
unsigned int MR_Partitioner(char* key, unsigned int num_partitions) {
    unsigned long hash = 5381;
    int c;
    while ((c = *key++)) {
            hash = ((hash << 5) + hash) + c;
    }
    return hash % num_partitions;
}

void MR_Emit(char* key, char* value) {
    // Get context from thread-local storage
    MR_Context* context = pthread_getspecific(context_key);
    if (!context) return;
    // Determine the partition that should store this key-value pair
    unsigned int part = MR_Partitioner(key, context->num_partitions);
    // Allocate space for key-value pair
    KeyValue* kv = malloc(sizeof(KeyValue));
    kv->key = strdup(key);
    kv->value = strdup(value);
    pthread_mutex_lock(&context->partitions[part].mutex); // Lock
    KeyValue** curr = &context->partitions[part].head;
    // Insert key-value pair and maintain sorted order (alphabetical)
    while (*curr && strcmp((*curr)->key, key) < 0) {
        curr = &(*curr)->next;
    }
    kv->next = *curr;
    *curr = kv;
    context->partitions[part].size++;
    pthread_mutex_unlock(&context->partitions[part].mutex); // Unlock
}
 
char* MR_GetNext(char* key, unsigned int partition_idx) {
    // Get context from thread-local storage
    MR_Context* context = pthread_getspecific(context_key);
    if (!context) return NULL;
    // Thread-local static variables to maintain iteration state
    static __thread KeyValue* current = NULL; // Current position in iteration
    static __thread char* current_key = NULL; // Current key being iterated
    static __thread unsigned int current_partition = 0; // Current partition being iterated
    pthread_mutex_lock(&context->partitions[partition_idx].mutex); // Lock
    // Reset if new key or partition
    if (!current_key || strcmp(current_key, key) != 0 || current_partition != partition_idx) {
        current = context->partitions[partition_idx].head;
        current_key = key;
        current_partition = partition_idx;
        // Find first occurrence of the key in the partition
        while (current && strcmp(current->key, key) != 0) {
            current = current->next;
        }
    }
    // Get value if a matching key-value pair was found
    char* value = NULL;
    if (current && strcmp(current->key, key) == 0) {
        value = strdup(current->value);
        current = current->next;
    }
    pthread_mutex_unlock(&context->partitions[partition_idx].mutex); // Unlock
    return value;
}

// Map arguments
typedef struct {
    char* file_name;
    MR_Context* context;
} MapArgs;

// Reduce arguments  
typedef struct {
    int partition_idx;
    MR_Context* context;
} ReduceArgs;

// Pass data to map functions
void map_wrapper(void* arg) {
    MapArgs* args = (MapArgs*)arg;
    pthread_setspecific(context_key, args->context);
    args->context->user_mapper(args->file_name);
    free(args);
}

// Pass data to reduce functions
void reduce_wrapper(void* arg) {
    ReduceArgs* args = (ReduceArgs*)arg;
    pthread_setspecific(context_key, args->context);
    MR_Reduce(args);
    free(args);
}

// MR_Reduce - process one partition
void MR_Reduce(void* threadarg) {
    ReduceArgs* args = (ReduceArgs*)threadarg;
    MR_Context* context = args->context;
    int part = args->partition_idx;
    pthread_mutex_lock(&context->partitions[part].mutex); // Lock
    KeyValue* curr = context->partitions[part].head;
     // Iterate through key-value pairs in the partition
    while (curr) {
        char* key = curr->key;
        pthread_mutex_unlock(&context->partitions[part].mutex); // Unlock during reducer execution to allow parallelism
        context->user_reducer(key, part);
        pthread_mutex_lock(&context->partitions[part].mutex); // Lock
        // Skip all entries with the same key as they were processed by the reducer
        while (curr && strcmp(curr->key, key) == 0) {
            curr = curr->next;
        }
    }
    pthread_mutex_unlock(&context->partitions[part].mutex); // Unlock
}

// Get file size for SJF
long get_file_size(char* filename) {
    struct stat st;
    if (stat(filename, &st) == 0) {
        return st.st_size;
    }
    else {
        return 0;
    }
}

// MR_Run - main function
void MR_Run(unsigned int file_count, char* file_names[],
            Mapper mapper, Reducer reducer,
            unsigned int num_workers, unsigned int num_parts) {
    // Create thread-local storage key
    pthread_key_create(&context_key, NULL);
    // Create context
    MR_Context* context = malloc(sizeof(MR_Context));
    context->user_mapper = mapper;
    context->user_reducer = reducer;
    context->num_partitions = num_parts;
    // Create thread pool
    context->thread_pool = ThreadPool_create(num_workers);
    // Initialize partitions
    context->partitions = malloc(sizeof(Partition) * num_parts);
    for (int i = 0; i < num_parts; i++) {
        context->partitions[i].head = NULL;
        context->partitions[i].size = 0;
        pthread_mutex_init(&context->partitions[i].mutex, NULL);
    }
    // Sort jobs by file size (smallest to biggest)
    for (int i = 0; i < file_count; i++) {
        for (int j = i + 1; j < file_count; j++) {
            if (get_file_size(file_names[i]) > get_file_size(file_names[j])) {
                char* temp = file_names[i];
                file_names[i] = file_names[j];
                file_names[j] = temp;
            }
        }
    }
    // Add map jobs to queue 
    for (int i = 0; i < file_count; i++) {
        MapArgs* args = malloc(sizeof(MapArgs));
        args->file_name = file_names[i];
        args->context = context;
        ThreadPool_add_job(context->thread_pool, map_wrapper, args, get_file_size(file_names[i]));
    }
    // Wait for all map jobs to complete before moving on to the reduce phase
    ThreadPool_check(context->thread_pool);
    // Array of partition indices for scheduling
    int* part_indices = malloc(sizeof(int) * num_parts);
    for (int i = 0; i < num_parts; i++) {
        part_indices[i] = i;
    }
    // Sort indices based on partition sizes (smallest to biggest)
    for (int i = 0; i < num_parts - 1; i++) {
        for (int j = 0; j < num_parts - i - 1; j++) {
            if (context->partitions[part_indices[j]].size > context->partitions[part_indices[j + 1]].size) {
                int temp = part_indices[j];
                part_indices[j] = part_indices[j + 1];
                part_indices[j + 1] = temp;
            }
        }
    }
    // Add reduce jobs to queue
    for (int i = 0; i < num_parts; i++) {
        ReduceArgs* args = malloc(sizeof(ReduceArgs));
        args->partition_idx = part_indices[i];
        args->context = context;
        ThreadPool_add_job(context->thread_pool, reduce_wrapper, args, context->partitions[part_indices[i]].size);
    }
    free(part_indices);
    // Wait for reduce jobs to complete
    ThreadPool_check(context->thread_pool);
    // Cleanup
    for (int i = 0; i < num_parts; i++) {
        KeyValue* curr = context->partitions[i].head;
        while (curr) {
            KeyValue* next = curr->next;
            free(curr->key);
            free(curr->value);
            free(curr);
            curr = next;
        }
        pthread_mutex_destroy(&context->partitions[i].mutex);
    }
    free(context->partitions);
    ThreadPool_destroy(context->thread_pool);
    pthread_key_delete(context_key);
    free(context);
}