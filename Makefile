CC = gcc
CFLAGS = -Wall -Wextra -pthread -g
LDFLAGS = -pthread

# Object files
COMMON_OBJ = common.o
NM_OBJ = name_server.o nm_handlers.o
SS_OBJ = storage_server.o
CLIENT_OBJ = client.o

# Executables
TARGETS = name_server storage_server client

all: $(TARGETS)

name_server: $(NM_OBJ) $(COMMON_OBJ)
	$(CC) $(LDFLAGS) -o $@ $^

storage_server: $(SS_OBJ) $(COMMON_OBJ)
	$(CC) $(LDFLAGS) -o $@ $^

client: $(CLIENT_OBJ) $(COMMON_OBJ)
	$(CC) $(LDFLAGS) -o $@ $^

%.o: %.c common.h
	$(CC) $(CFLAGS) -c $<

clean:
	rm -f $(TARGETS) *.o system.log
	rm -rf ss_storage

.PHONY: all clean
