#include "common.h"
#include <stdarg.h>

// Global log file pointer
static FILE* global_log_file = NULL;
static pthread_mutex_t log_mutex = PTHREAD_MUTEX_INITIALIZER;

// Initialize logging system
void init_logging(const char* component) {
    pthread_mutex_lock(&log_mutex);
    if (global_log_file == NULL) {
        char log_filename[128];
        snprintf(log_filename, sizeof(log_filename), "%s.log", 
                 strcmp(component, "NM") == 0 ? "nm" : 
                 strcmp(component, "SS") == 0 ? "ss" : "client");
        global_log_file = fopen(log_filename, "a");
        if (global_log_file) {
            setvbuf(global_log_file, NULL, _IOLBF, 0); // Line buffered
        }
    }
    pthread_mutex_unlock(&log_mutex);
}

// Get current timestamp as string
void get_timestamp(char* buffer, size_t size) {
    time_t now = time(NULL);
    struct tm* tm_info = localtime(&now);
    strftime(buffer, size, "%Y-%m-%d %H:%M:%S", tm_info);
}

// Get log level name with color
const char* get_log_level_name(int level) {
    switch (level) {
        case LOG_INFO: return "INFO";
        case LOG_REQUEST: return "REQUEST";
        case LOG_RESPONSE: return "RESPONSE";
        case LOG_ACK: return "ACK";
        case LOG_ERROR: return "ERROR";
        case LOG_WARNING: return "WARNING";
        case LOG_SUCCESS: return "SUCCESS";
        case LOG_DEBUG: return "DEBUG";
        default: return "UNKNOWN";
    }
}

// Log message with timestamp
void log_message(const char* component, const char* format, ...) {
    char timestamp[64];
    get_timestamp(timestamp, sizeof(timestamp));
    
    pthread_mutex_lock(&log_mutex);
    
    // Console output
    printf("[%s] [%s] ", timestamp, component);
    
    va_list args;
    va_start(args, format);
    vprintf(format, args);
    va_end(args);
    
    printf("\n");
    fflush(stdout);
    
    // File output
    if (global_log_file) {
        fprintf(global_log_file, "[%s] [%s] ", timestamp, component);
        va_list args2;
        va_start(args2, format);
        vfprintf(global_log_file, format, args2);
        va_end(args2);
        fprintf(global_log_file, "\n");
        fflush(global_log_file);
    }
    
    pthread_mutex_unlock(&log_mutex);
}

// Enhanced logging with operation details
void log_operation(int level, const char* component, const char* ip, int port, const char* username, 
                   const char* operation, const char* details) {
    char timestamp[64];
    get_timestamp(timestamp, sizeof(timestamp));
    const char* level_name = get_log_level_name(level);
    
    pthread_mutex_lock(&log_mutex);
    
    // Console output with formatting
    printf("┌─────────────────────────────────────────────────────────────────\n");
    printf("│ [%s] [%s] %s\n", timestamp, component, level_name);
    printf("├─────────────────────────────────────────────────────────────────\n");
    if (ip && port > 0) {
        printf("│ Client: %s:%d", ip, port);
        if (username && strlen(username) > 0) {
            printf(" (User: %s)", username);
        }
        printf("\n");
    }
    if (operation && strlen(operation) > 0) {
        printf("│ Operation: %s\n", operation);
    }
    if (details && strlen(details) > 0) {
        printf("│ Details: %s\n", details);
    }
    printf("└─────────────────────────────────────────────────────────────────\n");
    fflush(stdout);
    
    // File output (compact format)
    if (global_log_file) {
        fprintf(global_log_file, "[%s] [%s] %s | ", timestamp, component, level_name);
        if (ip && port > 0) {
            fprintf(global_log_file, "Client=%s:%d ", ip, port);
        }
        if (username && strlen(username) > 0) {
            fprintf(global_log_file, "User=%s ", username);
        }
        if (operation && strlen(operation) > 0) {
            fprintf(global_log_file, "Op=%s ", operation);
        }
        if (details && strlen(details) > 0) {
            fprintf(global_log_file, "| %s", details);
        }
        fprintf(global_log_file, "\n");
        fflush(global_log_file);
    }
    
    pthread_mutex_unlock(&log_mutex);
}

// Log request details
void log_request(const char* component, const char* ip, int port, const char* username, const char* operation) {
    char details[512];
    snprintf(details, sizeof(details), "Received %s request", operation);
    log_operation(LOG_REQUEST, component, ip, port, username, operation, details);
}

// Log acknowledgment
void log_acknowledgment(const char* component, const char* from_ip, int from_port, const char* operation, const char* status) {
    char details[512];
    snprintf(details, sizeof(details), "ACK sent for %s - Status: %s", operation, status);
    log_operation(LOG_ACK, component, from_ip, from_port, NULL, operation, details);
}

// Log response details
void log_response(const char* component, const char* ip, int port, int error_code, const char* message) {
    char details[512];
    const char* error_msg = get_error_message(error_code);
    snprintf(details, sizeof(details), "Code=%d (%s) | %s", error_code, error_msg, message);
    
    int level = (error_code == ERR_SUCCESS) ? LOG_SUCCESS : LOG_ERROR;
    log_operation(level, component, ip, port, NULL, "RESPONSE", details);
}

// Get operation name from operation code
const char* get_operation_name(int operation) {
    switch (operation) {
        case OP_VIEW: return "VIEW";
        case OP_READ: return "READ";
        case OP_WRITE: return "WRITE";
        case OP_CREATE: return "CREATE";
        case OP_DELETE: return "DELETE";
        case OP_INFO: return "INFO";
        case OP_LIST_USERS: return "LIST_USERS";
        case OP_ADD_ACCESS: return "ADDACCESS";
        case OP_REM_ACCESS: return "REMACCESS";
        case OP_STREAM: return "STREAM";
        case OP_EXEC: return "EXEC";
        case OP_UNDO: return "UNDO";
        case OP_SS_REGISTER: return "SS_REGISTER";
        case OP_CREATEFOLDER: return "CREATEFOLDER";
        case OP_MOVE: return "MOVE";
        case OP_VIEWFOLDER: return "VIEWFOLDER";
        case OP_RENAME: return "RENAME";
        case OP_RENAMEFOLDER: return "RENAMEFOLDER";
        case OP_CHECKPOINT: return "CHECKPOINT";
        case OP_VIEWCHECKPOINT: return "VIEWCHECKPOINT";
        case OP_REVERT: return "REVERT";
        case OP_LISTCHECKPOINTS: return "LISTCHECKPOINTS";
        case OP_REQUEST_ACCESS: return "REQUESTACCESS";
        case OP_LIST_REQUESTS: return "LISTREQUESTS";
        case OP_APPROVE_ACCESS: return "APPROVE";
        case OP_DENY_ACCESS: return "DENY";
        case OP_REPLICATE: return "REPLICATE";
        case OP_STOP: return "STOP";
        default: return "UNKNOWN";
    }
}

// Get error message from error code
const char* get_error_message(int error_code) {
    switch (error_code) {
        case ERR_SUCCESS: return "Success";
        case ERR_FILE_NOT_FOUND: return "File not found";
        case ERR_PERMISSION_DENIED: return "Permission denied";
        case ERR_FILE_EXISTS: return "File already exists";
        case ERR_INVALID_OPERATION: return "Invalid operation";
        case ERR_SENTENCE_LOCKED: return "Sentence is locked by another user";
        case ERR_INDEX_OUT_OF_RANGE: return "Index out of range";
        case ERR_SS_UNAVAILABLE: return "Storage server unavailable";
        case ERR_INVALID_COMMAND: return "Invalid command";
        case ERR_CONNECTION_FAILED: return "Connection failed";
        case ERR_INTERNAL_ERROR: return "Internal error";
        case ERR_TIMEOUT: return "Operation timed out";
        case ERR_BUFFER_OVERFLOW: return "Buffer overflow";
        case ERR_INVALID_INPUT: return "Invalid input";
        case ERR_RESOURCE_EXHAUSTED: return "Resource exhausted";
        case ERR_NETWORK_ERROR: return "Network error";
        default: return "Unknown error";
    }
}

// Send message through socket
int send_message(int sockfd, Message* msg) {
    if (sockfd < 0 || !msg) {
        return -1;
    }
    
    int total_sent = 0;
    int bytes_to_send = sizeof(Message);
    char* ptr = (char*)msg;
    
    while (total_sent < bytes_to_send) {
        int sent = send(sockfd, ptr + total_sent, bytes_to_send - total_sent, 0);
        if (sent <= 0) {
            return -1;
        }
        total_sent += sent;
    }
    
    return total_sent;
}

// Receive message from socket
int receive_message(int sockfd, Message* msg) {
    if (sockfd < 0 || !msg) {
        return -1;
    }
    
    int total_received = 0;
    int bytes_to_receive = sizeof(Message);
    char* ptr = (char*)msg;
    
    while (total_received < bytes_to_receive) {
        int received = recv(sockfd, ptr + total_received, bytes_to_receive - total_received, 0);
        if (received <= 0) {
            return -1;
        }
        total_received += received;
    }
    
    return total_received;
}

// Create a socket
int create_socket() {
    int sockfd = socket(AF_INET, SOCK_STREAM, 0);
    if (sockfd < 0) {
        perror("Socket creation failed");
        return -1;
    }
    
    // Set socket options to reuse address and port
    int opt = 1;
    if (setsockopt(sockfd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        perror("Setsockopt SO_REUSEADDR failed");
        close(sockfd);
        return -1;
    }
    
    // Enable SO_REUSEPORT for better load distribution
    if (setsockopt(sockfd, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt)) < 0) {
        // SO_REUSEPORT might not be available on all systems, so don't fail
        // perror("Setsockopt SO_REUSEPORT failed");
    }
    
    // Set TCP_NODELAY to disable Nagle's algorithm for lower latency
    if (setsockopt(sockfd, IPPROTO_TCP, TCP_NODELAY, &opt, sizeof(opt)) < 0) {
        // Non-critical, continue anyway
    }
    
    // Set socket to non-blocking mode for better concurrency
    // int flags = fcntl(sockfd, F_GETFL, 0);
    // fcntl(sockfd, F_SETFL, flags | O_NONBLOCK);
    
    return sockfd;
}

// Bind socket to port
int bind_socket(int sockfd, int port) {
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(port);
    
    if (bind(sockfd, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        perror("Bind failed");
        return -1;
    }
    
    return 0;
}

// Connect to server
int connect_to_server(const char* ip, int port) {
    int sockfd = create_socket();
    if (sockfd < 0) {
        return -1;
    }
    
    struct sockaddr_in server_addr;
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(port);
    
    if (inet_pton(AF_INET, ip, &server_addr.sin_addr) <= 0) {
        perror("Invalid address");
        close(sockfd);
        return -1;
    }
    
    if (connect(sockfd, (struct sockaddr*)&server_addr, sizeof(server_addr)) < 0) {
        perror("Connection failed");
        close(sockfd);
        return -1;
    }
    
    return sockfd;
}
