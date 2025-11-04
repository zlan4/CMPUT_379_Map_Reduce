CC = gcc
CFLAGS = -Wall -pthread

TARGET = wordcount

SRCS = distwc.c mapreduce.c threadpool.c
OBJS = distwc.o mapreduce.o threadpool.o
HEADERS = mapreduce.h threadpool.h

$(TARGET): $(OBJS)
	$(CC) $(CFLAGS) -o $(TARGET) $(OBJS)

%.o: %.c $(HEADERS)
	$(CC) -c $(CFLAGS) $< -o $@

compile: $(OBJS)

clean:
	rm -f $(OBJS) $(TARGET)
	@echo Cleaned