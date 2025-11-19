#ifndef COMMON_H
#define COMMON_H

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <time.h>
#include <errno.h>
#include <sys/stat.h>
#include <dirent.h>
#include <fcntl.h>

// Configuration constants
#define MAX_BUFFER_SIZE 8192
#define MAX_PATH_LENGTH 512
#define MAX_FILENAME_LENGTH 256
#define MAX_USERNAME_LENGTH 64
#define MAX_CLIENTS 100
#define MAX_STORAGE_SERVERS 50
#define MAX_FILES_PER_SS 1000
#define MAX_SENTENCE_LENGTH 2048
#define MAX_WORD_LENGTH 256
#define MAX_USERS 100
#define STREAM_DELAY_MS 100

// Logging levels
#define LOG_INFO 0
#define LOG_REQUEST 1
#define LOG_RESPONSE 2
#define LOG_ACK 3
#define LOG_ERROR 4
#define LOG_WARNING 5
#define LOG_SUCCESS 6
#define LOG_DEBUG 7

// Error codes
#define ERR_SUCCESS 0
#define ERR_FILE_NOT_FOUND 1
#define ERR_PERMISSION_DENIED 2
#define ERR_FILE_EXISTS 3
#define ERR_INVALID_OPERATION 4
#define ERR_SENTENCE_LOCKED 5
#define ERR_INDEX_OUT_OF_RANGE 6
#define ERR_SS_UNAVAILABLE 7
#define ERR_INVALID_COMMAND 8
#define ERR_CONNECTION_FAILED 9
#define ERR_INTERNAL_ERROR 10
#define ERR_TIMEOUT 11
#define ERR_BUFFER_OVERFLOW 12
#define ERR_INVALID_INPUT 13
#define ERR_RESOURCE_EXHAUSTED 14
#define ERR_NETWORK_ERROR 15

// Operation types
#define OP_VIEW 1
#define OP_READ 2
#define OP_CREATE 3
#define OP_WRITE 4
#define OP_DELETE 5
#define OP_INFO 6
#define OP_STREAM 7
#define OP_LIST_USERS 8
#define OP_ADD_ACCESS 9
#define OP_REM_ACCESS 10
#define OP_EXEC 11
#define OP_UNDO 12
#define OP_UPDATE_METADATA 13
#define OP_CREATEFOLDER 14
#define OP_MOVE 15
#define OP_VIEWFOLDER 16
#define OP_CHECKPOINT 17
#define OP_VIEWCHECKPOINT 18
#define OP_REVERT 19
#define OP_LISTCHECKPOINTS 22
#define OP_REQUEST_ACCESS 23
#define OP_LIST_REQUESTS 24
#define OP_APPROVE_ACCESS 25
#define OP_DENY_ACCESS 26
#define OP_REPLICATE 27
#define OP_HEARTBEAT 28
#define OP_RENAME 33
#define OP_RENAMEFOLDER 34
#define OP_SS_REGISTER 40
#define OP_CLIENT_REGISTER 41
#define OP_ACK 50
#define OP_STOP 51

// Access permissions
#define ACCESS_NONE 0
#define ACCESS_READ 1
#define ACCESS_WRITE 2

// Message flags
#define FLAG_INTERNAL_OP 0x01  // Internal operation (e.g., recovery sync)

// Message structure for communication
typedef struct {
    int operation;
    int error_code;
    char username[MAX_USERNAME_LENGTH];
    char filename[MAX_FILENAME_LENGTH];
    char data[MAX_BUFFER_SIZE];
    int sentence_num;
    int word_index;
    int flags;
    char ip[INET_ADDRSTRLEN];
    int port;
    int client_port;
    int word_count;
    int char_count;
    int sentence_count;
} Message;

// File metadata structure
typedef struct {
    char filename[MAX_FILENAME_LENGTH];
    char owner[MAX_USERNAME_LENGTH];
    char folder_path[MAX_PATH_LENGTH];  // Path to the folder containing this file
    time_t created;
    time_t last_modified;
    time_t last_accessed;
    char last_accessed_by[MAX_USERNAME_LENGTH];
    size_t size;
    int word_count;
    int char_count;
    int sentence_count;
    int ss_index;  // Index of storage server holding this file
    int backup_ss_index;  // Index of backup storage server (-1 if no backup)
} FileMetadata;

// User access structure
typedef struct {
    char username[MAX_USERNAME_LENGTH];
    int access_level;  // ACCESS_READ or ACCESS_WRITE
} UserAccess;

// Storage server info
typedef struct {
    char ip[INET_ADDRSTRLEN];
    int nm_port;
    int client_port;
    int is_active;
    time_t last_heartbeat;
    int num_files;
    char files[MAX_FILES_PER_SS][MAX_FILENAME_LENGTH];
} StorageServerInfo;

// Client info
typedef struct {
    char username[MAX_USERNAME_LENGTH];
    char ip[INET_ADDRSTRLEN];
    int port;
    int is_active;
} ClientInfo;

// Utility functions
void init_logging(const char* component);
void log_message(const char* component, const char* format, ...);
void log_request(const char* component, const char* ip, int port, const char* username, const char* operation);
void log_response(const char* component, const char* ip, int port, int error_code, const char* message);
void log_operation(int level, const char* component, const char* ip, int port, const char* username, 
                   const char* operation, const char* details);
void log_acknowledgment(const char* component, const char* from_ip, int from_port, const char* operation, const char* status);
const char* get_error_message(int error_code);
const char* get_operation_name(int operation);
void get_timestamp(char* buffer, size_t size);
int send_message(int sockfd, Message* msg);
int receive_message(int sockfd, Message* msg);
int create_socket();
int bind_socket(int sockfd, int port);
int connect_to_server(const char* ip, int port);

#endif // COMMON_H
