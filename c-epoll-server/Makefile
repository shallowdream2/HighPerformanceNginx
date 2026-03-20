CC      = gcc
CFLAGS  = -Wall -Wextra -O2 -pthread -I./include
LDFLAGS = -pthread

SRC     = src/main.c src/thread_pool.c
OBJ     = $(SRC:.c=.o)
TARGET  = echo_server

.PHONY: all clean

all: $(TARGET)

$(TARGET): $(OBJ)
	$(CC) $(LDFLAGS) -o $@ $^

%.o: %.c
	$(CC) $(CFLAGS) -c -o $@ $<

clean:
	rm -f $(OBJ) $(TARGET)
