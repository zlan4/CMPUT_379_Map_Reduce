[![Review Assignment Due Date](https://classroom.github.com/assets/deadline-readme-button-22041afd0340ce965d47ae6ef1cefeee28c7c493a6346c4f15d667ab976d596c.svg)](https://classroom.github.com/a/Mcz8uPUP)
- - - - - - - - - - - - - - - - - - - - - - - - - - - - -
Name : Emily Lan
SID : 1757014
CCID : zlan4
- - - - - - - - - - - - - - - - - - - - - - - - - - - - -

Synchronization Primitives
- - - - - - - - - - - - - - - - - - - - - - - - - - - - -

The synchronozation primitives used in this assignment are mutext locks and condition variables. Mutex locks were implemented in various functions in mapreduce.c using a partial-level locking strategy to maximize parallelism while preventing race conditions. Utilizing per-partition locking instead of global locking reduces the total amount of time needed to finish jobs. For example, in MR_Emit, many mappers can emit to different partitions simultaneously. In MR_GetNext, multiple reducers can read from different partitions at the same time, increasing efficiency. In threadpool.c, mutex locks were used throughout to protect shared data in the threadpool. For example, whenver a shared variable needs to be updated, a mutext lock would be required before carrying out the action to ensure that multiple threads aren't trying to update shared data at once, which can lead to important information being overwritten. Condition variables were also used in threadpool.c for threads to wait until a specific condition became true, assisting with coordination in this multithreaded program. For example, a job availability condition variable would notify waiting threads whenever a job becomes available in the queue. The queue empty condition variable can signal when the job queue becomes empty, which is done in ThreadPool_get_job when the last job is removed. ThreadPool_check waits on this condition and is used in mapreduce.c before cleaning up the process, signaling the end of the program. Finally, an all idle threads condition variable is signalled when every thread is no longer active, helping to detect when all work has been completed. 

Data Structures
- - - - - - - - - - - - - - - - - - - - - - - - - - - - -

mapreduce.c data structures:

1. KeyValue: a linked list that stores key-value pairs emitted by mappers (intermediate data)
2. Partition: a linked list that holds a subset of intermediate data based on partitions
3. MR_Context: contains runtime state for a MapReduce job
4. MapArgs and ReduceArg: data for threadpool job execution

threadpool.c data structures:

1. ThreadPool_job_t: a linked list representing a single job in the threadpool
2. ThreadPool_job_queue_t: manages the job queue
3. ThreadPool_t: main container for worker threads and threadpool state

Testing
- - - - - - - - - - - - - - - - - - - - - - - - - - - - -

I first tested my code using the 20 sample files given and the distwc.c program. I made sure that 21 words were distributed across the result files using this command: cat result-*.txt | cut -d: -f1 | sort | uniq | wc -l. I checked that the count of each word was 5000 with the command: cat result-*.txt | awk -F': ' '{print $2}' | sort | uniq. To test my code more comprehensively, I tested the program with 40, 60, and 80 text files to ensure that my scripts did not take too long to finish running even with a large amount of files. I created these files with a Python script that randomly chooses words from a predefined list (which I got from a random word generator online) to write to a specified number of files, with each file containing around the same amount of words. While testing my code with a differing amount of files, I kept the number of threads and partitions constant and recorded the running time. I repeated the same experiment for the number of threads and the number of partitions. To determine the running time, this command was used: time ./wordcount testcase/*. Below are tables containing the resulting running time in seconds for each experiment. I noticed that using Valgrind slowed down the running time significantly, so the values recorded in the tables were results of running the code without Valgrind.

Changing the number of partitions
| Thread count | Partitions | Files | Time elapsed |
| ------------ | ---------- | ----- | ------------ |
| `8`          | `5`        | `20`  | `5.553`      |
| `8`          | `10`       | `20`  | `2.957`      |
| `8`          | `15`       | `20`  | `2.481`      |
| `8`          | `20`       | `20`  | `1.799`      |

The results suggest that a large number of partitions lead to faster running time. A possible reason for this is because the degree of parallelism is increased and load balancing is improved across worker threads. 

Changing the number of files
| Thread count | Partitions | Files | Time elapsed |
| ------------ | ---------- | ----- | ------------ |
| `8`          | `10`       | `20`  | `2.504`      |
| `8`          | `10`       | `40`  | `3.660`      |
| `8`          | `10`       | `60`  | `5.996`      |
| `8`          | `10`       | `80`  | `10.073`     |

Obviously, as the number of files increase, the running time also increases because there is more processing to do. The results show that the program is quite effective, as it didn't take an incredibly long time to process 80 files. 

Changing th thread count
| Thread count | Partitions | Files | Time elapsed |
| ------------ | ---------- | ----- | ------------ |
| `8`          | `10`       | `20`  | `2.481`      |
| `16`         | `10`       | `20`  | `2.369`      |
| `24`         | `10`       | `20`  | `2.363`      |
| `32`         | `10`       | `20`  | `2.359`      |
| `40`         | `10`       | `20`  | `2.359`      |
| `48`         | `10`       | `20`  | `2.359`      |

The results show that increasing the number of threads reduces the running time, but only up to a certain point. The running time didn't improve after increasing the number of worker threads from 32 to 40 and to 48. The reason for this is because of hardware limitation. If the number of threads used is greater than the number of CPU cores, then threads are no longer working in parallel. Furthermore, with more threads, there will be more lock contention. So, lots of threads will spend time waiting for locks instead of working. That's why the reduction of running time becomes limited beyond a certain number of threads. 