#include "common.h"
#include <ctype.h>
#include <limits.h>

// External declarations from name_server.c
extern StorageServerInfo storage_servers[];
extern int num_storage_servers;
extern pthread_mutex_t ss_mutex;

extern ClientInfo clients[];
extern int num_clients;
extern pthread_mutex_t client_mutex;

extern FileMetadata files[];
extern int num_files;
extern pthread_mutex_t file_mutex;

extern UserAccess file_access[][MAX_USERS];
extern int access_counts[];

extern char registered_users[][MAX_USERNAME_LENGTH];
extern int num_registered_users;
extern pthread_mutex_t user_mutex;

// Hierarchical folder system
typedef struct FolderNode {
    char name[MAX_FILENAME_LENGTH];
    char full_path[MAX_PATH_LENGTH];
    char owner[MAX_USERNAME_LENGTH];
    time_t created;
    struct FolderNode* parent;
    struct FolderNode* children[100];
    int num_children;
} FolderNode;

extern FolderNode* root_folder;
extern FolderNode all_folders[];
extern int num_folders;
extern pthread_mutex_t folder_mutex;

typedef struct {
    char username[MAX_USERNAME_LENGTH];
    FolderNode* user_root;
} UserRootEntry;

extern UserRootEntry user_roots[];
extern int num_user_roots;

// Persistence functions
extern void save_metadata_to_disk();

// Checkpoint system
typedef struct {
    char filename[MAX_FILENAME_LENGTH];
    char tag[MAX_FILENAME_LENGTH];
    char owner[MAX_USERNAME_LENGTH];
    time_t created;
    char content[MAX_BUFFER_SIZE];
} Checkpoint;

extern Checkpoint checkpoints[];
extern int num_checkpoints;
extern pthread_mutex_t checkpoint_mutex;

// Access request system
typedef struct {
    int request_id;
    char filename[MAX_FILENAME_LENGTH];
    char requester[MAX_USERNAME_LENGTH];
    char file_owner[MAX_USERNAME_LENGTH];
    int access_type;  // ACCESS_READ or ACCESS_WRITE
    time_t created;
    int status;  // 0=pending, 1=approved, 2=denied
} AccessRequest;

extern AccessRequest access_requests[];
extern int num_access_requests;
extern int next_request_id;
extern pthread_mutex_t access_request_mutex;

// Load balancing
extern int next_ss_index;

extern int find_file(const char* filename);
extern int check_access(int file_index, const char* username, int required_access);
extern int check_access_unlocked(int file_index, const char* username, int required_access);
extern void register_user(const char* username);
extern void insert_into_trie(const char* filename, int file_index);
extern void build_owner_index();
extern int search_by_owner(const char* owner, int* results, int max_results);
extern int search_by_prefix(const char* prefix, int* results, int max_results);
extern int search_by_metadata(const char* owner, size_t min_size, size_t max_size, 
                              time_t after_date, time_t before_date, 
                              int* results, int max_results);

// Load balancing function - must be called with ss_mutex held
int select_storage_server_for_create() {
    if (num_storage_servers == 0) {
        return -1;
    }
    
    // Count files per storage server and find least loaded active server
    int file_counts[MAX_STORAGE_SERVERS] = {0};
    
    pthread_mutex_lock(&file_mutex);
    for (int i = 0; i < num_files; i++) {
        int ss_idx = files[i].ss_index;
        if (ss_idx >= 0 && ss_idx < num_storage_servers) {
            file_counts[ss_idx]++;
        }
    }
    pthread_mutex_unlock(&file_mutex);
    
    // Find active server with least files, using round-robin as tiebreaker
    int best_ss = -1;
    int min_files = INT_MAX;
    int attempts = 0;
    
    // Try starting from next_ss_index for round-robin behavior
    for (int i = 0; i < num_storage_servers && attempts < num_storage_servers; i++) {
        int idx = (next_ss_index + i) % num_storage_servers;
        
        // Check if server is active
        if (storage_servers[idx].is_active) {
            if (file_counts[idx] < min_files) {
                min_files = file_counts[idx];
                best_ss = idx;
            }
        }
        attempts++;
    }
    
    // Update round-robin counter
    if (best_ss >= 0) {
        next_ss_index = (best_ss + 1) % num_storage_servers;
    }
    
    return best_ss;
}

void handle_ss_registration(int client_sock, Message* msg) {
    pthread_mutex_lock(&ss_mutex);
    
    // Check if storage server is reconnecting
    int existing_ss = -1;
    for (int i = 0; i < num_storage_servers; i++) {
        if (strcmp(storage_servers[i].ip, msg->ip) == 0 && 
            storage_servers[i].client_port == msg->client_port) {
            existing_ss = i;
            break;
        }
    }
    
    if (existing_ss >= 0) {
        // Storage server reconnecting - update status
        storage_servers[existing_ss].nm_port = msg->port;
        storage_servers[existing_ss].client_port = msg->client_port;
        int was_inactive = !storage_servers[existing_ss].is_active;
        storage_servers[existing_ss].is_active = 1;
        storage_servers[existing_ss].last_heartbeat = time(NULL);
        
        // ALWAYS run recovery to ensure SS has latest data
        // (SS might have been killed/restarted without NM knowing)
        log_message("NM", "Storage Server registering: %s:%d - Running recovery sync", 
                   msg->ip, msg->port);
        
        // Trigger recovery: sync files from backup SS to recovered SS
        pthread_mutex_lock(&file_mutex);
        int files_to_sync = 0;
        // Check files where this SS is PRIMARY (will sync FROM backup TO this)
        for (int i = 0; i < num_files; i++) {
            if (files[i].ss_index == existing_ss && files[i].backup_ss_index >= 0) {
                files_to_sync++;
            }
        }
        
        if (files_to_sync > 0) {
            log_message("NM", "Recovery: %d files need sync from backup to SS%d", 
                       files_to_sync, existing_ss);
            
            // Sync each file WHERE this SS is PRIMARY: get latest from backup
            for (int i = 0; i < num_files; i++) {
                if (files[i].ss_index == existing_ss && files[i].backup_ss_index >= 0) {
                    int backup_idx = files[i].backup_ss_index;
                    
                    // Read file content from BACKUP SS (which was serving while primary was down)
                    int backup_sock = connect_to_server(storage_servers[backup_idx].ip, 
                                                        storage_servers[backup_idx].client_port);
                    if (backup_sock >= 0) {
                        Message read_msg = {0};
                        read_msg.operation = OP_READ;
                        read_msg.flags = FLAG_INTERNAL_OP;  // Mark as internal
                        strcpy(read_msg.filename, files[i].filename);
                        
                        send_message(backup_sock, &read_msg);
                        receive_message(backup_sock, &read_msg);
                        
                        if (read_msg.error_code == ERR_SUCCESS) {
                            close(backup_sock);
                            
                            // Write to recovered PRIMARY SS
                            int primary_sock = connect_to_server(storage_servers[existing_ss].ip,
                                                                 storage_servers[existing_ss].client_port);
                            if (primary_sock >= 0) {
                                Message sync_msg = {0};
                                sync_msg.operation = OP_REPLICATE;
                                strcpy(sync_msg.filename, files[i].filename);
                                strncpy(sync_msg.data, read_msg.data, sizeof(sync_msg.data) - 1);
                                
                                send_message(primary_sock, &sync_msg);
                                close(primary_sock);
                                
                                log_message("NM", "Recovery: Synced %s from backup SS%d to recovered primary SS%d", 
                                           files[i].filename, backup_idx, existing_ss);
                            } else {
                                log_message("NM", "Recovery: Failed to connect to recovered SS%d for %s", 
                                           existing_ss, files[i].filename);
                            }
                        } else {
                            close(backup_sock);
                            log_message("NM", "Recovery: Failed to read %s from backup SS%d", 
                                       files[i].filename, backup_idx);
                        }
                    } else {
                        log_message("NM", "Recovery: Failed to connect to backup SS%d for %s", 
                                   backup_idx, files[i].filename);
                    }
                }
            }
            log_message("NM", "Recovery complete for SS%d", existing_ss);
        } else {
            log_message("NM", "Recovery: No files to sync for SS%d", existing_ss);
        }
        pthread_mutex_unlock(&file_mutex);
        
        msg->operation = OP_ACK;
        msg->error_code = ERR_SUCCESS;
        sprintf(msg->data, "SS%d", existing_ss);
    } else if (num_storage_servers < MAX_STORAGE_SERVERS) {
        // New storage server registration
        int ss_index = num_storage_servers;
        strncpy(storage_servers[ss_index].ip, msg->ip, INET_ADDRSTRLEN - 1);
        storage_servers[ss_index].nm_port = msg->port;
        storage_servers[ss_index].client_port = msg->client_port;
        storage_servers[ss_index].is_active = 1;
        storage_servers[ss_index].last_heartbeat = time(NULL);
        storage_servers[ss_index].num_files = 0;
        num_storage_servers++;
        log_message("NM", "Storage Server registered: %s:%d (client port: %d)", 
                   msg->ip, msg->port, msg->client_port);
        msg->operation = OP_ACK;
        msg->error_code = ERR_SUCCESS;
        sprintf(msg->data, "SS%d", ss_index);
    } else {
        msg->error_code = ERR_INTERNAL_ERROR;
        strcpy(msg->data, "ERROR: Maximum storage servers reached");
    }
    
    send_message(client_sock, msg);
    pthread_mutex_unlock(&ss_mutex);
}

void handle_client_registration(int client_sock, Message* msg) {
    pthread_mutex_lock(&client_mutex);
    
    log_operation(LOG_REQUEST, "NM", msg->ip, msg->port, msg->username, "REGISTER", 
                  "Client registration request");
    
    // Check if client is already registered (reconnection case)
    int existing_client = -1;
    for (int i = 0; i < num_clients; i++) {
        if (strcmp(clients[i].username, msg->username) == 0) {
            existing_client = i;
            break;
        }
    }
    
    if (existing_client >= 0) {
        // Client reconnecting - update info
        strncpy(clients[existing_client].ip, msg->ip, INET_ADDRSTRLEN - 1);
        clients[existing_client].port = msg->port;
        clients[existing_client].is_active = 1;
        log_operation(LOG_INFO, "NM", msg->ip, msg->port, msg->username, "REGISTER", 
                      "Client reconnected");
    } else if (num_clients < MAX_CLIENTS) {
        // New client registration
        strncpy(clients[num_clients].username, msg->username, MAX_USERNAME_LENGTH - 1);
        strncpy(clients[num_clients].ip, msg->ip, INET_ADDRSTRLEN - 1);
        clients[num_clients].port = msg->port;
        clients[num_clients].is_active = 1;
        num_clients++;
        register_user(msg->username);
        log_operation(LOG_SUCCESS, "NM", msg->ip, msg->port, msg->username, "REGISTER", 
                      "Client registered successfully");
    } else {
        msg->error_code = ERR_INTERNAL_ERROR;
        strcpy(msg->data, "ERROR: Maximum clients reached");
        log_operation(LOG_ERROR, "NM", msg->ip, msg->port, msg->username, "REGISTER", 
                      "Maximum clients reached");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&client_mutex);
        return;
    }
    
    msg->operation = OP_ACK;
    msg->error_code = ERR_SUCCESS;
    strcpy(msg->data, "Registration successful");
    log_acknowledgment("NM", msg->ip, msg->port, msg->username, "REGISTER");
    send_message(client_sock, msg);
    pthread_mutex_unlock(&client_mutex);
}

void handle_view(int client_sock, Message* msg) {
    log_message("NM", "VIEW request from %s", msg->username);
    pthread_mutex_lock(&file_mutex);
    char response[MAX_BUFFER_SIZE] = "";
    int show_all = (msg->flags & 1);
    int show_details = (msg->flags & 2);
    
    if (show_details) {
        strcat(response, "---------------------------------------------------------\n");
        strcat(response, "| Filename | Words | Chars | Last Access Time | Owner |\n");
        strcat(response, "---------------------------------------------------------\n");
    }
    
    for (int i = 0; i < num_files; i++) {
        int has_access = check_access_unlocked(i, msg->username, ACCESS_READ);
        if (show_all || has_access) {
            if (show_details) {
                char line[512], time_str[64];
                struct tm* tm_info = localtime(&files[i].last_accessed);
                strftime(time_str, sizeof(time_str), "%Y-%m-%d %H:%M", tm_info);
                sprintf(line, "| %-8s | %-5d | %-5d | %-16s | %-5s |\n",
                        files[i].filename, files[i].word_count, files[i].char_count, time_str, files[i].owner);
                strcat(response, line);
            } else {
                strcat(response, "--> ");
                strcat(response, files[i].filename);
                strcat(response, "\n");
            }
        }
    }
    
    if (show_details) strcat(response, "---------------------------------------------------------\n");
    if (response[0] == '\0') strcpy(response, "No files available\n");
    
    msg->error_code = ERR_SUCCESS;
    strncpy(msg->data, response, MAX_BUFFER_SIZE - 1);
    log_message("NM", "Sending VIEW response to %s (num_files=%d)", msg->username, num_files);
    int result = send_message(client_sock, msg);
    log_message("NM", "VIEW response sent, result=%d", result);
    pthread_mutex_unlock(&file_mutex);
}

void handle_read(int client_sock, Message* msg) {
    int file_index = find_file(msg->filename);
    if (file_index < 0) {
        msg->error_code = ERR_FILE_NOT_FOUND;
        strcpy(msg->data, "File not found");
        send_message(client_sock, msg);
        return;
    }
    // UNDO requires WRITE permission, others need their respective permissions
    int required_access = (msg->operation == OP_WRITE || msg->operation == OP_UNDO) ? ACCESS_WRITE : ACCESS_READ;
    if (!check_access(file_index, msg->username, required_access)) {
        msg->error_code = ERR_PERMISSION_DENIED;
        if (required_access == ACCESS_WRITE) {
            strcpy(msg->data, "You don't have write permission for this file");
        } else {
            strcpy(msg->data, "You don't have read permission for this file");
        }
        send_message(client_sock, msg);
        return;
    }
    pthread_mutex_lock(&file_mutex);
    int ss_index = files[file_index].ss_index;
    int backup_ss_index = files[file_index].backup_ss_index;
    pthread_mutex_unlock(&file_mutex);
    
    pthread_mutex_lock(&ss_mutex);
    
    // Proactively check if primary SS is reachable before returning its address
    // This provides immediate failover instead of waiting for heartbeat timeout
    if (storage_servers[ss_index].is_active) {
        // Quick connectivity check - try to connect and immediately close
        int test_sock = socket(AF_INET, SOCK_STREAM, 0);
        if (test_sock >= 0) {
            struct timeval timeout;
            timeout.tv_sec = 1;   // 1 second timeout for connection attempt
            timeout.tv_usec = 0;
            setsockopt(test_sock, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
            setsockopt(test_sock, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
            
            struct sockaddr_in addr;
            memset(&addr, 0, sizeof(addr));
            addr.sin_family = AF_INET;
            addr.sin_port = htons(storage_servers[ss_index].client_port);
            inet_pton(AF_INET, storage_servers[ss_index].ip, &addr.sin_addr);
            
            if (connect(test_sock, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
                // Connection failed - mark as inactive
                storage_servers[ss_index].is_active = 0;
                log_message("NM", "FAILURE DETECTED: SS%d is unreachable (immediate check)", ss_index);
            }
            close(test_sock);
        }
    }
    
    // Try primary SS first
    if (!storage_servers[ss_index].is_active) {
        // Primary is down, try backup
        if (backup_ss_index >= 0 && backup_ss_index < num_storage_servers && 
            storage_servers[backup_ss_index].is_active) {
            log_message("NM", "FAILOVER: Using backup SS%d for %s (primary SS%d down)", 
                       backup_ss_index, msg->filename, ss_index);
            ss_index = backup_ss_index;
        } else {
            msg->error_code = ERR_SS_UNAVAILABLE;
            strcpy(msg->data, "Storage server and backup unavailable");
            send_message(client_sock, msg);
            pthread_mutex_unlock(&ss_mutex);
            return;
        }
    }
    msg->error_code = ERR_SUCCESS;
    strncpy(msg->ip, storage_servers[ss_index].ip, INET_ADDRSTRLEN - 1);
    msg->port = storage_servers[ss_index].client_port;
    send_message(client_sock, msg);
    pthread_mutex_unlock(&ss_mutex);
}

void handle_create(int client_sock, Message* msg) {
    log_message("NM", "handle_create called for: %s", msg->filename);
    int file_index = find_file(msg->filename);
    if (file_index >= 0) {
        msg->error_code = ERR_FILE_EXISTS;
        strcpy(msg->data, "File already exists");
        send_message(client_sock, msg);
        return;
    }
    
    log_message("NM", "Acquiring ss_mutex for CREATE");
    pthread_mutex_lock(&ss_mutex);
    log_message("NM", "ss_mutex acquired");
    if (num_storage_servers == 0) {
        msg->error_code = ERR_SS_UNAVAILABLE;
        strcpy(msg->data, "ERROR: No storage servers available");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&ss_mutex);
        return;
    }
    
    // Use load balancing to select best storage server
    int ss_index = select_storage_server_for_create();
    if (ss_index < 0) {
        msg->error_code = ERR_SS_UNAVAILABLE;
        strcpy(msg->data, "ERROR: No active storage servers available");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&ss_mutex);
        return;
    }
    
    int ss_sock = connect_to_server(storage_servers[ss_index].ip, storage_servers[ss_index].client_port);
    if (ss_sock < 0) {
        // Storage server is down, mark as inactive and try to reconnect
        storage_servers[ss_index].is_active = 0;
        msg->error_code = ERR_SS_UNAVAILABLE;
        strcpy(msg->data, "ERROR: Storage server unavailable");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&ss_mutex);
        return;
    }
    // Storage server is responsive, mark as active
    storage_servers[ss_index].is_active = 1;
    
    log_message("NM", "Sending CREATE to SS%d", ss_index);
    send_message(ss_sock, msg);
    log_message("NM", "Waiting for response from SS%d", ss_index);
    Message response;
    receive_message(ss_sock, &response);
    log_message("NM", "Response received from SS%d (error_code=%d)", ss_index, response.error_code);
    close(ss_sock);
    
    // Release ss_mutex early - we no longer need storage_servers array
    pthread_mutex_unlock(&ss_mutex);
    log_message("NM", "ss_mutex released after SS communication");
    
    if (response.error_code == ERR_SUCCESS) {
        // Select backup SS (different from primary)
        int backup_ss_index = -1;
        if (num_storage_servers > 1) {
            pthread_mutex_lock(&ss_mutex);  // Re-acquire briefly for backup lookup
            backup_ss_index = (ss_index + 1) % num_storage_servers;
            // Replicate to backup SS asynchronously (don't wait for response)
            int backup_sock = connect_to_server(storage_servers[backup_ss_index].ip, 
                                                storage_servers[backup_ss_index].client_port);
            pthread_mutex_unlock(&ss_mutex);  // Release immediately after getting backup info
            
            if (backup_sock >= 0) {
                Message replicate_msg = *msg;
                replicate_msg.operation = OP_REPLICATE;  // Use REPLICATE, not CREATE
                send_message(backup_sock, &replicate_msg);
                close(backup_sock);  // Don't wait for response (async)
                log_message("NM", "File %s replicated to backup SS%d", msg->filename, backup_ss_index);
            } else {
                backup_ss_index = -1;  // Backup failed
                log_message("NM", "WARNING: Backup replication failed for %s", msg->filename);
            }
        }
        
        log_message("NM", "Attempting to acquire file_mutex");
        pthread_mutex_lock(&file_mutex);
        log_message("NM", "file_mutex acquired, adding file to metadata");
        strncpy(files[num_files].filename, msg->filename, MAX_FILENAME_LENGTH - 1);
        strncpy(files[num_files].owner, msg->username, MAX_USERNAME_LENGTH - 1);
        strcpy(files[num_files].folder_path, "/");
        files[num_files].created = time(NULL);
        files[num_files].last_modified = time(NULL);
        files[num_files].last_accessed = time(NULL);
        strncpy(files[num_files].last_accessed_by, msg->username, MAX_USERNAME_LENGTH - 1);
        files[num_files].size = 0;
        files[num_files].word_count = 0;
        files[num_files].char_count = 0;
        files[num_files].sentence_count = 0;
        files[num_files].ss_index = ss_index;
        files[num_files].backup_ss_index = backup_ss_index;
        log_message("NM", "Calling insert_into_trie");
        insert_into_trie(msg->filename, num_files);
        log_message("NM", "insert_into_trie completed");
        access_counts[num_files] = 0;
        num_files++;
        log_message("NM", "Calling build_owner_index");
        build_owner_index();  // Rebuild index after adding file
        log_message("NM", "build_owner_index completed");
        pthread_mutex_unlock(&file_mutex);
        log_message("NM", "File created: %s by %s on SS%d (backup: SS%d)", 
                   msg->filename, msg->username, ss_index, backup_ss_index);
    }
    
    // Send response to client FIRST, then save (don't make client wait for disk I/O)
    log_message("NM", "Sending CREATE response to client (error_code=%d)", response.error_code);
    send_message(client_sock, &response);
    log_message("NM", "CREATE response sent successfully");
    
    // Save metadata asynchronously after responding to client
    if (response.error_code == ERR_SUCCESS) {
        save_metadata_to_disk();
    }
}

void handle_delete(int client_sock, Message* msg) {
    int file_index = find_file(msg->filename);
    if (file_index < 0) {
        msg->error_code = ERR_FILE_NOT_FOUND;
        strcpy(msg->data, "ERROR: File not found");
        send_message(client_sock, msg);
        return;
    }
    
    pthread_mutex_lock(&file_mutex);
    if (strcmp(files[file_index].owner, msg->username) != 0) {
        msg->error_code = ERR_PERMISSION_DENIED;
        strcpy(msg->data, "ERROR: Only owner can delete file");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&file_mutex);
        return;
    }
    int ss_index = files[file_index].ss_index;
    pthread_mutex_unlock(&file_mutex);
    
    pthread_mutex_lock(&ss_mutex);
    int ss_sock = connect_to_server(storage_servers[ss_index].ip, storage_servers[ss_index].client_port);
    if (ss_sock < 0) {
        msg->error_code = ERR_CONNECTION_FAILED;
        strcpy(msg->data, "Failed to connect to storage server");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&ss_mutex);
        return;
    }
    send_message(ss_sock, msg);
    Message response;
    receive_message(ss_sock, &response);
    close(ss_sock);
    
    if (response.error_code == ERR_SUCCESS) {
        // Clear entire cache since all file indices will shift
        extern void clear_all_cache();
        extern void rebuild_trie();
        clear_all_cache();
        
        pthread_mutex_lock(&file_mutex);
        for (int i = file_index; i < num_files - 1; i++) {
            files[i] = files[i + 1];
            access_counts[i] = access_counts[i + 1];
            for (int j = 0; j < access_counts[i]; j++) {
                file_access[i][j] = file_access[i + 1][j];
            }
        }
        num_files--;
        build_owner_index();  // Rebuild index after removing file
        rebuild_trie();       // Rebuild trie after removing file
        pthread_mutex_unlock(&file_mutex);
        log_message("NM", "File deleted: %s by %s", msg->filename, msg->username);
    }
    send_message(client_sock, &response);
    pthread_mutex_unlock(&ss_mutex);
}

void handle_info(int client_sock, Message* msg) {
    int file_index = find_file(msg->filename);
    if (file_index < 0) {
        msg->error_code = ERR_FILE_NOT_FOUND;
        strcpy(msg->data, "File not found");
        send_message(client_sock, msg);
        return;
    }
    pthread_mutex_lock(&file_mutex);
    char response[MAX_BUFFER_SIZE], created_str[64], modified_str[64], accessed_str[64];
    struct tm* tm_info = localtime(&files[file_index].created);
    strftime(created_str, sizeof(created_str), "%Y-%m-%d %H:%M", tm_info);
    tm_info = localtime(&files[file_index].last_modified);
    strftime(modified_str, sizeof(modified_str), "%Y-%m-%d %H:%M", tm_info);
    tm_info = localtime(&files[file_index].last_accessed);
    strftime(accessed_str, sizeof(accessed_str), "%Y-%m-%d %H:%M", tm_info);
    
    sprintf(response, "--> File: %s\n--> Owner: %s\n--> Created: %s\n--> Last Modified: %s\n--> Size: %zu bytes\n--> Words: %d\n--> Sentences: %d\n",
            files[file_index].filename, files[file_index].owner, created_str, modified_str, files[file_index].size,
            files[file_index].word_count, files[file_index].sentence_count);
    strcat(response, "--> Access: ");
    char access_str[512];
    sprintf(access_str, "%s (RW)", files[file_index].owner);
    strcat(response, access_str);
    for (int i = 0; i < access_counts[file_index]; i++) {
        sprintf(access_str, ", %s (%s)", file_access[file_index][i].username,
                file_access[file_index][i].access_level == ACCESS_WRITE ? "RW" : "R");
        strcat(response, access_str);
    }
    strcat(response, "\n");
    sprintf(access_str, "--> Last Accessed: %s by %s\n", accessed_str, files[file_index].last_accessed_by);
    strcat(response, access_str);
    
    // For storage servers requesting backup info (for replication), 
    // return backup SS info in ip/port fields
    int backup_idx = files[file_index].backup_ss_index;
    if (backup_idx >= 0 && backup_idx < num_storage_servers && storage_servers[backup_idx].is_active) {
        pthread_mutex_lock(&ss_mutex);
        strcpy(msg->ip, storage_servers[backup_idx].ip);
        msg->port = storage_servers[backup_idx].client_port;
        pthread_mutex_unlock(&ss_mutex);
    } else {
        msg->ip[0] = '\0';
        msg->port = 0;
    }
    
    msg->error_code = ERR_SUCCESS;
    strncpy(msg->data, response, MAX_BUFFER_SIZE - 1);
    send_message(client_sock, msg);
    pthread_mutex_unlock(&file_mutex);
}

void handle_list_users(int client_sock, Message* msg) {
    pthread_mutex_lock(&user_mutex);
    char response[MAX_BUFFER_SIZE] = "";
    for (int i = 0; i < num_registered_users; i++) {
        strcat(response, "--> ");
        strcat(response, registered_users[i]);
        strcat(response, "\n");
    }
    if (num_registered_users == 0) strcpy(response, "No users registered\n");
    msg->error_code = ERR_SUCCESS;
    strncpy(msg->data, response, MAX_BUFFER_SIZE - 1);
    send_message(client_sock, msg);
    pthread_mutex_unlock(&user_mutex);
}

void handle_add_access(int client_sock, Message* msg) {
    int file_index = find_file(msg->filename);
    if (file_index < 0) {
        msg->error_code = ERR_FILE_NOT_FOUND;
        strcpy(msg->data, "ERROR: File not found");
        send_message(client_sock, msg);
        return;
    }
    
    pthread_mutex_lock(&file_mutex);
    if (strcmp(files[file_index].owner, msg->username) != 0) {
        msg->error_code = ERR_PERMISSION_DENIED;
        strcpy(msg->data, "ERROR: Only owner can modify access");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&file_mutex);
        return;
    }
    
    int found = -1;
    for (int i = 0; i < access_counts[file_index]; i++) {
        if (strcmp(file_access[file_index][i].username, msg->data) == 0) {
            found = i;
            break;
        }
    }
    
    int access_level = (msg->flags == 1) ? ACCESS_READ : ACCESS_WRITE;
    if (found >= 0) {
        file_access[file_index][found].access_level = access_level;
    } else if (access_counts[file_index] < MAX_USERS) {
        strncpy(file_access[file_index][access_counts[file_index]].username, msg->data, MAX_USERNAME_LENGTH - 1);
        file_access[file_index][access_counts[file_index]].access_level = access_level;
        access_counts[file_index]++;
    }
    msg->error_code = ERR_SUCCESS;
    strcpy(msg->data, "Access granted successfully!");
    pthread_mutex_unlock(&file_mutex);
    send_message(client_sock, msg);
    save_metadata_to_disk();  // Already after unlock - OK
}

void handle_rem_access(int client_sock, Message* msg) {
    int file_index = find_file(msg->filename);
    if (file_index < 0) {
        msg->error_code = ERR_FILE_NOT_FOUND;
        strcpy(msg->data, "File not found");
        send_message(client_sock, msg);
        return;
    }
    pthread_mutex_lock(&file_mutex);
    if (strcmp(files[file_index].owner, msg->username) != 0) {
        msg->error_code = ERR_PERMISSION_DENIED;
        strcpy(msg->data, "Only owner can modify access");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&file_mutex);
        return;
    }
    int found = -1;
    for (int i = 0; i < access_counts[file_index]; i++) {
        if (strcmp(file_access[file_index][i].username, msg->data) == 0) {
            found = i;
            break;
        }
    }
    if (found >= 0) {
        for (int i = found; i < access_counts[file_index] - 1; i++) {
            file_access[file_index][i] = file_access[file_index][i + 1];
        }
        access_counts[file_index]--;
    }
    msg->error_code = ERR_SUCCESS;
    strcpy(msg->data, "Access removed successfully!");
    send_message(client_sock, msg);
    pthread_mutex_unlock(&file_mutex);
}

void handle_exec(int client_sock, Message* msg) {
    int file_index = find_file(msg->filename);
    if (file_index < 0) {
        msg->error_code = ERR_FILE_NOT_FOUND;
        strcpy(msg->data, "File not found");
        send_message(client_sock, msg);
        return;
    }
    if (!check_access(file_index, msg->username, ACCESS_READ)) {
        msg->error_code = ERR_PERMISSION_DENIED;
        strcpy(msg->data, "Permission denied");
        send_message(client_sock, msg);
        return;
    }
    pthread_mutex_lock(&file_mutex);
    int ss_index = files[file_index].ss_index;
    pthread_mutex_unlock(&file_mutex);
    
    pthread_mutex_lock(&ss_mutex);
    int ss_sock = connect_to_server(storage_servers[ss_index].ip, storage_servers[ss_index].client_port);
    if (ss_sock < 0) {
        msg->error_code = ERR_CONNECTION_FAILED;
        strcpy(msg->data, "Failed to connect to storage server");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&ss_mutex);
        return;
    }
    Message read_msg = *msg;
    read_msg.operation = OP_READ;
    send_message(ss_sock, &read_msg);
    Message content_msg;
    receive_message(ss_sock, &content_msg);
    close(ss_sock);
    pthread_mutex_unlock(&ss_mutex);
    
    if (content_msg.error_code != ERR_SUCCESS) {
        send_message(client_sock, &content_msg);
        return;
    }
    char output[MAX_BUFFER_SIZE] = "";
    
    // Execute the file content as bash script (supports multi-line scripts)
    // Convert sentence delimiters (. followed by space) to newlines for proper bash execution
    // Also handle existing newlines and strip trailing periods before them
    char processed_script[MAX_BUFFER_SIZE];
    int src_idx = 0, dst_idx = 0;
    while (content_msg.data[src_idx] != '\0' && dst_idx < MAX_BUFFER_SIZE - 1) {
        // Check for sentence delimiter pattern: ". " (period followed by space)
        if (content_msg.data[src_idx] == '.' && content_msg.data[src_idx + 1] == ' ') {
            processed_script[dst_idx++] = '\n';  // Replace with newline
            src_idx += 2;  // Skip both . and space
        }
        // Handle period followed by newline - just use newline, skip the period
        else if (content_msg.data[src_idx] == '.' && content_msg.data[src_idx + 1] == '\n') {
            processed_script[dst_idx++] = '\n';  // Use newline, skip period
            src_idx += 2;  // Skip both . and \n
        }
        // Handle standalone newlines - preserve them
        else if (content_msg.data[src_idx] == '\n') {
            processed_script[dst_idx++] = '\n';
            src_idx++;
        }
        // Regular characters
        else {
            processed_script[dst_idx++] = content_msg.data[src_idx++];
        }
    }
    
    // Strip trailing period from the entire script (auto-added by reconstruction)
    while (dst_idx > 0 && processed_script[dst_idx - 1] == '.') {
        dst_idx--;
    }
    
    processed_script[dst_idx] = '\0';
    
    // Create a temporary file with the script content
    char temp_script[] = "/tmp/docs_exec_XXXXXX";
    int fd = mkstemp(temp_script);
    if (fd == -1) {
        strcpy(output, "Failed to create temp script");
    } else {
        // Write the processed script content to temp file
        write(fd, processed_script, strlen(processed_script));
        close(fd);
        
        // Execute the temp script with bash
        char exec_cmd[512];
        snprintf(exec_cmd, sizeof(exec_cmd), "bash %s 2>&1", temp_script);
        FILE* fp = popen(exec_cmd, "r");
        if (fp) {
            char buffer[256];
            while (fgets(buffer, sizeof(buffer), fp) != NULL) {
                if (strlen(output) + strlen(buffer) < MAX_BUFFER_SIZE - 1) {
                    strcat(output, buffer);
                }
            }
            pclose(fp);
        } else {
            strcpy(output, "Failed to execute commands");
        }
        
        // Clean up temp file
        unlink(temp_script);
    }
    msg->error_code = ERR_SUCCESS;
    strncpy(msg->data, output, MAX_BUFFER_SIZE - 1);
    send_message(client_sock, msg);
}

void handle_update_metadata(int client_sock, Message* msg) {
    int file_index = find_file(msg->filename);
    if (file_index < 0) {
        msg->error_code = ERR_FILE_NOT_FOUND;
        strcpy(msg->data, "File not found");
        send_message(client_sock, msg);
        return;
    }
    
    pthread_mutex_lock(&file_mutex);
    files[file_index].word_count = msg->word_count;
    files[file_index].char_count = msg->char_count;
    files[file_index].sentence_count = msg->sentence_count;
    files[file_index].size = msg->char_count;
    files[file_index].last_modified = time(NULL);
    files[file_index].last_accessed = time(NULL);
    strncpy(files[file_index].last_accessed_by, msg->username, MAX_USERNAME_LENGTH - 1);
    
    // Note: Replication happens at the storage server level
    // The primary SS will notify backup SS directly to avoid deadlock
    int backup_ss = files[file_index].backup_ss_index;
    pthread_mutex_unlock(&file_mutex);
    
    // Log metadata update (replication handled by SS layer)
    log_message("NM", "Metadata updated for %s (backup: SS%d)", msg->filename, backup_ss);
    
    msg->error_code = ERR_SUCCESS;
    strcpy(msg->data, "Metadata updated");
    send_message(client_sock, msg);
    log_message("NM", "Metadata updated for %s: %d words, %d chars", msg->filename, msg->word_count, msg->char_count);
}

// Hierarchical folder helper functions
void initialize_root_folder() {
    if (root_folder == NULL) {
        root_folder = &all_folders[0];
        strcpy(root_folder->name, "/");
        strcpy(root_folder->full_path, "/");
        strcpy(root_folder->owner, "system");
        root_folder->created = time(NULL);
        root_folder->parent = NULL;
        root_folder->num_children = 0;
        num_folders = 1;
    }
}

// Get or create user's root folder
FolderNode* get_user_root(const char* username) {
    // Check if user root already exists
    for (int i = 0; i < num_user_roots; i++) {
        if (strcmp(user_roots[i].username, username) == 0) {
            return user_roots[i].user_root;
        }
    }
    
    // Create new user root
    if (num_user_roots >= MAX_USERS) return NULL;
    if (num_folders >= 1000) return NULL;
    
    FolderNode* user_root = &all_folders[num_folders];
    snprintf(user_root->name, MAX_FILENAME_LENGTH, "%s", username);
    snprintf(user_root->full_path, MAX_PATH_LENGTH, "/%s", username);
    strncpy(user_root->owner, username, MAX_USERNAME_LENGTH - 1);
    user_root->created = time(NULL);
    user_root->parent = root_folder;
    user_root->num_children = 0;
    
    // Add to root's children
    if (root_folder && root_folder->num_children < 100) {
        root_folder->children[root_folder->num_children] = user_root;
        root_folder->num_children++;
    }
    
    num_folders++;
    
    // Add to user_roots map
    strncpy(user_roots[num_user_roots].username, username, MAX_USERNAME_LENGTH - 1);
    user_roots[num_user_roots].user_root = user_root;
    num_user_roots++;
    
    return user_root;
}

FolderNode* find_folder_by_path(const char* path, const char* username) {
    if (strcmp(path, "/") == 0) {
        // Return user's root folder, not global root
        return get_user_root(username);
    }
    
    // Construct user-prefixed path
    char user_path[MAX_PATH_LENGTH];
    if (path[0] == '/' && strlen(path) > 1 && strncmp(path + 1, username, strlen(username)) == 0) {
        // Path already has username prefix
        strncpy(user_path, path, MAX_PATH_LENGTH - 1);
    } else if (path[0] == '/') {
        // Add username prefix
        snprintf(user_path, MAX_PATH_LENGTH, "/%s%s", username, path);
    } else {
        // Relative path - make it absolute under user root
        snprintf(user_path, MAX_PATH_LENGTH, "/%s/%s", username, path);
    }
    
    for (int i = 0; i < num_folders; i++) {
        if (strcmp(all_folders[i].full_path, user_path) == 0) {
            // Verify owner matches
            if (strcmp(all_folders[i].owner, username) == 0) {
                return &all_folders[i];
            }
        }
    }
    return NULL;
}

FolderNode* create_folder_node(const char* name, const char* full_path, const char* owner, FolderNode* parent) {
    if (num_folders >= 1000) return NULL;
    
    FolderNode* folder = &all_folders[num_folders];
    strncpy(folder->name, name, MAX_FILENAME_LENGTH - 1);
    strncpy(folder->full_path, full_path, MAX_PATH_LENGTH - 1);
    strncpy(folder->owner, owner, MAX_USERNAME_LENGTH - 1);
    folder->created = time(NULL);
    folder->parent = parent;
    folder->num_children = 0;
    
    if (parent && parent->num_children < 100) {
        parent->children[parent->num_children] = folder;
        parent->num_children++;
    }
    
    num_folders++;
    return folder;
}

int validate_folder_path(const char* path) {
    // Check if path is valid (starts with /, no double slashes, etc.)
    if (path[0] != '/') return 0;
    if (strstr(path, "//") != NULL) return 0;
    if (strlen(path) >= MAX_PATH_LENGTH) return 0;
    return 1;
}

void normalize_path(char* path) {
    // Remove trailing slash if not root
    int len = strlen(path);
    if (len > 1 && path[len-1] == '/') {
        path[len-1] = '\0';
    }
}

// Bonus functionality handlers

void handle_createfolder(int client_sock, Message* msg) {
    pthread_mutex_lock(&folder_mutex);
    
    // Initialize root folder if needed
    initialize_root_folder();
    
    // Get or create user's root folder
    FolderNode* user_root = get_user_root(msg->username);
    if (!user_root) {
        msg->error_code = ERR_INTERNAL_ERROR;
        strcpy(msg->data, "Failed to initialize user folder space");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&folder_mutex);
        return;
    }
    
    // Validate and normalize the folder path
    char folder_path[MAX_PATH_LENGTH];
    strncpy(folder_path, msg->filename, MAX_PATH_LENGTH - 1);
    
    if (!validate_folder_path(folder_path)) {
        msg->error_code = ERR_INVALID_OPERATION;
        strcpy(msg->data, "Invalid folder path. Must start with / and be properly formatted");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&folder_mutex);
        return;
    }
    
    normalize_path(folder_path);
    
    // Build full user-scoped path
    char full_path[MAX_PATH_LENGTH];
    if (strcmp(folder_path, "/") == 0) {
        // User root already exists
        msg->error_code = ERR_FILE_EXISTS;
        strcpy(msg->data, "Folder already exists");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&folder_mutex);
        return;
    } else if (folder_path[0] == '/') {
        snprintf(full_path, MAX_PATH_LENGTH, "/%s%s", msg->username, folder_path);
    } else {
        snprintf(full_path, MAX_PATH_LENGTH, "/%s/%s", msg->username, folder_path);
    }
    
    // Check if folder already exists
    if (find_folder_by_path(folder_path, msg->username) != NULL) {
        msg->error_code = ERR_FILE_EXISTS;
        strcpy(msg->data, "Folder already exists");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&folder_mutex);
        return;
    }
    
    // Parse path to find parent and folder name
    char parent_path[MAX_PATH_LENGTH];
    char folder_name[MAX_FILENAME_LENGTH];
    
    // Extract parent path and folder name from the full user path
    char* last_slash = strrchr(full_path, '/');
    size_t user_prefix_len = strlen(msg->username) + 1;  // "/<username>"
    
    if (last_slash == full_path || (last_slash - full_path) == (int)user_prefix_len) {
        // Creating folder directly under user root
        snprintf(parent_path, MAX_PATH_LENGTH, "/%s", msg->username);
        strcpy(folder_name, last_slash + 1);
    } else {
        // Creating nested folder
        strncpy(parent_path, full_path, last_slash - full_path);
        parent_path[last_slash - full_path] = '\0';
        strcpy(folder_name, last_slash + 1);
    }
    
    // Find parent folder
    FolderNode* parent = NULL;
    if (strcmp(parent_path, "/") == 0 || strcmp(parent_path + 1, msg->username) == 0) {
        parent = user_root;
    } else {
        for (int i = 0; i < num_folders; i++) {
            if (strcmp(all_folders[i].full_path, parent_path) == 0 &&
                strcmp(all_folders[i].owner, msg->username) == 0) {
                parent = &all_folders[i];
                break;
            }
        }
    }
    
    if (parent == NULL) {
        msg->error_code = ERR_FILE_NOT_FOUND;
        strcpy(msg->data, "Parent folder does not exist. Create parent folders first");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&folder_mutex);
        return;
    }
    
    // Create the new folder with full user-scoped path
    FolderNode* new_folder = create_folder_node(folder_name, full_path, msg->username, parent);
    if (new_folder == NULL) {
        msg->error_code = ERR_INTERNAL_ERROR;
        strcpy(msg->data, "Failed to create folder. Maximum limit reached");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&folder_mutex);
        return;
    }
    
    msg->error_code = ERR_SUCCESS;
    snprintf(msg->data, MAX_BUFFER_SIZE, "Folder created: %s", folder_path);
    send_message(client_sock, msg);
    log_message("NM", "User folder created: %s by %s", full_path, msg->username);
    
    pthread_mutex_unlock(&folder_mutex);
    save_metadata_to_disk();  // Persist metadata after unlocking mutex
}

void handle_move(int client_sock, Message* msg) {
    // Find the file to move
    int file_index = find_file(msg->filename);
    if (file_index < 0) {
        msg->error_code = ERR_FILE_NOT_FOUND;
        strcpy(msg->data, "File not found");
        send_message(client_sock, msg);
        return;
    }
    
    // Check if user owns the file
    pthread_mutex_lock(&file_mutex);
    if (strcmp(files[file_index].owner, msg->username) != 0) {
        msg->error_code = ERR_PERMISSION_DENIED;
        strcpy(msg->data, "Only file owner can move files");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&file_mutex);
        return;
    }
    
    // Validate and normalize target folder path
    char target_folder[MAX_PATH_LENGTH];
    strncpy(target_folder, msg->data, MAX_PATH_LENGTH - 1);
    
    if (!validate_folder_path(target_folder)) {
        msg->error_code = ERR_INVALID_OPERATION;
        strcpy(msg->data, "Invalid target folder path. Must start with / and be properly formatted");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&file_mutex);
        return;
    }
    
    normalize_path(target_folder);
    
    // Check if target folder exists
    pthread_mutex_lock(&folder_mutex);
    initialize_root_folder();
    FolderNode* target = find_folder_by_path(target_folder, msg->username);
    pthread_mutex_unlock(&folder_mutex);
    
    if (target == NULL) {
        msg->error_code = ERR_FILE_NOT_FOUND;
        strcpy(msg->data, "Target folder does not exist in your folder space");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&file_mutex);
        return;
    }
    
    // Move the file by updating its folder_path
    strncpy(files[file_index].folder_path, target_folder, MAX_PATH_LENGTH - 1);
    files[file_index].last_modified = time(NULL);
    
    msg->error_code = ERR_SUCCESS;
    strcpy(msg->data, "File moved successfully");
    send_message(client_sock, msg);
    pthread_mutex_unlock(&file_mutex);
    
    log_message("NM", "File moved: %s to folder %s by %s", msg->filename, target_folder, msg->username);
}

void handle_viewfolder(int client_sock, Message* msg) {
    pthread_mutex_lock(&folder_mutex);
    
    // Initialize root folder if needed
    initialize_root_folder();
    
    // Validate and normalize the folder path
    char folder_path[MAX_PATH_LENGTH];
    strncpy(folder_path, msg->filename, MAX_PATH_LENGTH - 1);
    
    if (!validate_folder_path(folder_path)) {
        msg->error_code = ERR_INVALID_OPERATION;
        strcpy(msg->data, "Invalid folder path. Must start with / and be properly formatted");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&folder_mutex);
        return;
    }
    
    normalize_path(folder_path);
    
    // Find the folder (user-specific)
    FolderNode* folder = find_folder_by_path(folder_path, msg->username);
    if (folder == NULL) {
        msg->error_code = ERR_FILE_NOT_FOUND;
        strcpy(msg->data, "Folder does not exist in your folder space");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&folder_mutex);
        return;
    }
    
    char response[MAX_BUFFER_SIZE];
    int response_len = snprintf(response, sizeof(response), 
                               "Contents of folder '%s':\n\nSubfolders:\n", folder_path);
    
    // List subfolders (only show user's own subfolders)
    int subfolders_found = 0;
    for (int i = 0; i < folder->num_children; i++) {
        if (strcmp(folder->children[i]->owner, msg->username) == 0) {
            int remaining = sizeof(response) - response_len;
            if (remaining > 100) {
                response_len += snprintf(response + response_len, remaining,
                                       "  [DIR] %s/ (created: %s", 
                                       folder->children[i]->name,
                                       ctime(&folder->children[i]->created));
                // Remove newline from ctime
                if (response_len > 0 && response[response_len-1] == '\n') {
                    response[response_len-1] = ')';
                    response_len += snprintf(response + response_len, remaining - (response_len - (response_len-1)), "\n");
                }
                subfolders_found++;
            }
        }
    }
    
    if (subfolders_found == 0) {
        response_len += snprintf(response + response_len, sizeof(response) - response_len,
                               "  (No subfolders)\n");
    }
    
    response_len += snprintf(response + response_len, sizeof(response) - response_len, "\nFiles:\n");
    
    pthread_mutex_unlock(&folder_mutex);
    
    // Find all files in this folder
    pthread_mutex_lock(&file_mutex);
    int files_found = 0;
    for (int i = 0; i < num_files; i++) {
        if (strcmp(files[i].folder_path, folder_path) == 0) {
            // Check if user has access to this file
            if (strcmp(files[i].owner, msg->username) == 0 || 
                check_access_unlocked(i, msg->username, ACCESS_READ)) {
                
                int remaining = sizeof(response) - response_len;
                if (remaining > 100) {
                    response_len += snprintf(response + response_len, remaining, 
                                           "  [FILE] %s (owner: %s, size: %zu bytes)\n", 
                                           files[i].filename, files[i].owner, files[i].size);
                    files_found++;
                }
            }
        }
    }
    pthread_mutex_unlock(&file_mutex);
    
    // If no files found, add appropriate message
    if (files_found == 0) {
        int remaining = sizeof(response) - response_len;
        if (remaining > 30) {
            snprintf(response + response_len, remaining, "  (No files in this folder)\n");
        }
    }
    
    msg->error_code = ERR_SUCCESS;
    strcpy(msg->data, response);
    send_message(client_sock, msg);
}

void handle_rename(int client_sock, Message* msg) {
    // Find the file to rename
    int file_index = find_file(msg->filename);
    if (file_index < 0) {
        msg->error_code = ERR_FILE_NOT_FOUND;
        strcpy(msg->data, "File not found");
        send_message(client_sock, msg);
        return;
    }
    
    // Extract new name from msg->data
    char new_name[MAX_FILENAME_LENGTH];
    strncpy(new_name, msg->data, MAX_FILENAME_LENGTH - 1);
    new_name[MAX_FILENAME_LENGTH - 1] = '\0';
    
    // Check if new name already exists
    int existing_index = find_file(new_name);
    if (existing_index >= 0) {
        msg->error_code = ERR_FILE_EXISTS;
        strcpy(msg->data, "A file with the new name already exists");
        send_message(client_sock, msg);
        return;
    }
    
    // Check if user owns the file
    pthread_mutex_lock(&file_mutex);
    if (strcmp(files[file_index].owner, msg->username) != 0) {
        msg->error_code = ERR_PERMISSION_DENIED;
        strcpy(msg->data, "Only file owner can rename files");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&file_mutex);
        return;
    }
    
    // Get storage server info
    int ss_index = files[file_index].ss_index;
    pthread_mutex_unlock(&file_mutex);
    
    // Connect to storage server to rename the physical file
    pthread_mutex_lock(&ss_mutex);
    int ss_sock = connect_to_server(storage_servers[ss_index].ip, storage_servers[ss_index].client_port);
    pthread_mutex_unlock(&ss_mutex);
    
    if (ss_sock < 0) {
        msg->error_code = ERR_CONNECTION_FAILED;
        strcpy(msg->data, "Failed to connect to storage server");
        send_message(client_sock, msg);
        return;
    }
    
    // Send rename request to storage server
    Message rename_msg = *msg;
    rename_msg.operation = OP_RENAME;
    send_message(ss_sock, &rename_msg);
    Message response;
    receive_message(ss_sock, &response);
    close(ss_sock);
    
    if (response.error_code == ERR_SUCCESS) {
        // Update file metadata in name server
        pthread_mutex_lock(&file_mutex);
        
        // Remove old entry from trie (we'll add new one)
        // Note: We don't have a trie removal function, but the old entry won't cause issues
        // as we're updating the file_index mapping
        
        // Update filename in metadata
        strncpy(files[file_index].filename, new_name, MAX_FILENAME_LENGTH - 1);
        files[file_index].last_modified = time(NULL);
        
        // Insert new name into trie
        insert_into_trie(new_name, file_index);
        
        build_owner_index();  // Rebuild index after rename (owner unchanged but good practice)
        pthread_mutex_unlock(&file_mutex);
        
        msg->error_code = ERR_SUCCESS;
        strcpy(msg->data, "File renamed successfully");
        log_message("NM", "File %s renamed to %s by %s", msg->filename, new_name, msg->username);
    } else {
        msg->error_code = response.error_code;
        strcpy(msg->data, "Failed to rename file on storage server");
    }
    
    send_message(client_sock, msg);
    
    // Save metadata after sending response (don't make client wait)
    if (msg->error_code == ERR_SUCCESS) {
        save_metadata_to_disk();
    }
}

void handle_renamefolder(int client_sock, Message* msg) {
    pthread_mutex_lock(&folder_mutex);
    
    // Initialize root folder if needed
    initialize_root_folder();
    
    // Parse paths
    char old_path[MAX_PATH_LENGTH];
    char new_path[MAX_PATH_LENGTH];
    strncpy(old_path, msg->filename, MAX_PATH_LENGTH - 1);
    old_path[MAX_PATH_LENGTH - 1] = '\0';
    strncpy(new_path, msg->data, MAX_PATH_LENGTH - 1);
    new_path[MAX_PATH_LENGTH - 1] = '\0';
    
    // Validate paths
    if (!validate_folder_path(old_path) || !validate_folder_path(new_path)) {
        msg->error_code = ERR_INVALID_OPERATION;
        strcpy(msg->data, "Invalid folder path");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&folder_mutex);
        return;
    }
    
    normalize_path(old_path);
    normalize_path(new_path);
    
    // Cannot rename root folder
    if (strcmp(old_path, "/") == 0) {
        msg->error_code = ERR_INVALID_OPERATION;
        strcpy(msg->data, "Cannot rename root folder");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&folder_mutex);
        return;
    }
    
    // Find the folder to rename (user-specific)
    FolderNode* folder = find_folder_by_path(old_path, msg->username);
    if (folder == NULL) {
        msg->error_code = ERR_FILE_NOT_FOUND;
        strcpy(msg->data, "Folder not found in your folder space");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&folder_mutex);
        return;
    }
    
    // Check if new path already exists
    FolderNode* existing = find_folder_by_path(new_path, msg->username);
    if (existing != NULL) {
        msg->error_code = ERR_FILE_EXISTS;
        strcpy(msg->data, "A folder with the new name already exists");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&folder_mutex);
        return;
    }
    
    // Check if user owns the folder (should always be true with user-specific paths)
    if (strcmp(folder->owner, msg->username) != 0) {
        msg->error_code = ERR_PERMISSION_DENIED;
        strcpy(msg->data, "Only folder owner can rename folders");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&folder_mutex);
        return;
    }
    
    // Extract new folder name from new path
    char* last_slash = strrchr(new_path, '/');
    char new_name[MAX_FILENAME_LENGTH];
    if (last_slash == new_path) {
        // New name is directly under root
        strcpy(new_name, new_path + 1);
    } else {
        strcpy(new_name, last_slash + 1);
    }
    
    // Update folder name and path
    strncpy(folder->name, new_name, MAX_FILENAME_LENGTH - 1);
    strncpy(folder->full_path, new_path, MAX_PATH_LENGTH - 1);
    
    // Update all child folders' paths recursively
    // This is a simplified approach - in production, we'd need a more robust path update
    int old_path_len = strlen(old_path);
    for (int i = 0; i < num_folders; i++) {
        if (strncmp(all_folders[i].full_path, old_path, old_path_len) == 0 &&
            (all_folders[i].full_path[old_path_len] == '/' || all_folders[i].full_path[old_path_len] == '\0')) {
            
            // This is a subfolder - update its path
            if (&all_folders[i] != folder) {  // Don't update the renamed folder itself again
                char temp_path[MAX_PATH_LENGTH];
                snprintf(temp_path, sizeof(temp_path), "%s%s", new_path, 
                        all_folders[i].full_path + old_path_len);
                strncpy(all_folders[i].full_path, temp_path, MAX_PATH_LENGTH - 1);
            }
        }
    }
    
    // Update file paths for files in this folder and subfolders
    pthread_mutex_lock(&file_mutex);
    for (int i = 0; i < num_files; i++) {
        if (strncmp(files[i].folder_path, old_path, old_path_len) == 0 &&
            (files[i].folder_path[old_path_len] == '/' || files[i].folder_path[old_path_len] == '\0')) {
            
            char temp_path[MAX_PATH_LENGTH];
            snprintf(temp_path, sizeof(temp_path), "%s%s", new_path, 
                    files[i].folder_path + old_path_len);
            strncpy(files[i].folder_path, temp_path, MAX_PATH_LENGTH - 1);
        }
    }
    pthread_mutex_unlock(&file_mutex);
    
    msg->error_code = ERR_SUCCESS;
    strcpy(msg->data, "Folder renamed successfully");
    send_message(client_sock, msg);
    log_message("NM", "Folder %s renamed to %s by %s", old_path, new_path, msg->username);
    
    pthread_mutex_unlock(&folder_mutex);
    save_metadata_to_disk();
}

void handle_checkpoint(int client_sock, Message* msg) {
    // Find the file to checkpoint
    int file_index = find_file(msg->filename);
    if (file_index < 0) {
        msg->error_code = ERR_FILE_NOT_FOUND;
        strcpy(msg->data, "File not found");
        send_message(client_sock, msg);
        return;
    }
    
    // Check if user has WRITE permission (creating checkpoint is like writing)
    if (!check_access(file_index, msg->username, ACCESS_WRITE)) {
        msg->error_code = ERR_PERMISSION_DENIED;
        strcpy(msg->data, "Write permission required to create checkpoints");
        send_message(client_sock, msg);
        return;
    }
    
    // Get file owner for storing checkpoint
    pthread_mutex_lock(&file_mutex);
    char file_owner[MAX_USERNAME_LENGTH];
    strncpy(file_owner, files[file_index].owner, MAX_USERNAME_LENGTH - 1);
    pthread_mutex_unlock(&file_mutex);
    
    // Get current file content from storage server
    pthread_mutex_lock(&ss_mutex);
    int ss_index = files[file_index].ss_index;
    int ss_sock = connect_to_server(storage_servers[ss_index].ip, storage_servers[ss_index].client_port);
    pthread_mutex_unlock(&ss_mutex);
    
    if (ss_sock < 0) {
        msg->error_code = ERR_CONNECTION_FAILED;
        strcpy(msg->data, "Failed to connect to storage server");
        send_message(client_sock, msg);
        return;
    }
    
    // Request file content for checkpoint
    Message read_msg = {0};
    read_msg.operation = OP_READ;
    strncpy(read_msg.filename, msg->filename, MAX_FILENAME_LENGTH - 1);
    strncpy(read_msg.username, msg->username, MAX_USERNAME_LENGTH - 1);
    
    send_message(ss_sock, &read_msg);
    Message content_response;
    receive_message(ss_sock, &content_response);
    close(ss_sock);
    
    if (content_response.error_code != ERR_SUCCESS) {
        msg->error_code = content_response.error_code;
        strcpy(msg->data, "Failed to read file content for checkpoint");
        send_message(client_sock, msg);
        return;
    }
    
    // Store the checkpoint
    pthread_mutex_lock(&checkpoint_mutex);
    
    // Save the tag before we overwrite msg->data
    char tag[MAX_FILENAME_LENGTH];
    strncpy(tag, msg->data, MAX_FILENAME_LENGTH - 1);
    tag[MAX_FILENAME_LENGTH - 1] = '\0';
    
    // Check if checkpoint with same filename and tag already exists for this file
    for (int i = 0; i < num_checkpoints; i++) {
        if (strcmp(checkpoints[i].filename, msg->filename) == 0 && 
            strcmp(checkpoints[i].tag, tag) == 0) {
            // Update existing checkpoint
            strncpy(checkpoints[i].content, content_response.data, MAX_BUFFER_SIZE - 1);
            checkpoints[i].created = time(NULL);
            
            msg->error_code = ERR_SUCCESS;
            strcpy(msg->data, "Checkpoint updated successfully");
            send_message(client_sock, msg);
            pthread_mutex_unlock(&checkpoint_mutex);
            log_message("NM", "Checkpoint updated: %s tag %s by %s", msg->filename, tag, msg->username);
            return;
        }
    }
    
    // Create new checkpoint (store with file owner)
    if (num_checkpoints < 1000) {
        strncpy(checkpoints[num_checkpoints].filename, msg->filename, MAX_FILENAME_LENGTH - 1);
        strncpy(checkpoints[num_checkpoints].tag, tag, MAX_FILENAME_LENGTH - 1);
        strncpy(checkpoints[num_checkpoints].owner, file_owner, MAX_USERNAME_LENGTH - 1);
        strncpy(checkpoints[num_checkpoints].content, content_response.data, MAX_BUFFER_SIZE - 1);
        checkpoints[num_checkpoints].created = time(NULL);
        num_checkpoints++;
        
        msg->error_code = ERR_SUCCESS;
        strcpy(msg->data, "Checkpoint created successfully");
        log_message("NM", "Checkpoint created: %s tag %s by %s", msg->filename, tag, msg->username);
    } else {
        msg->error_code = ERR_INTERNAL_ERROR;
        strcpy(msg->data, "Maximum number of checkpoints reached");
    }
    
    send_message(client_sock, msg);
    pthread_mutex_unlock(&checkpoint_mutex);
    save_metadata_to_disk();  // Persist metadata after unlocking mutex
}

void handle_viewcheckpoint(int client_sock, Message* msg) {
    // Find the file
    int file_index = find_file(msg->filename);
    if (file_index < 0) {
        msg->error_code = ERR_FILE_NOT_FOUND;
        strcpy(msg->data, "File not found");
        send_message(client_sock, msg);
        return;
    }
    
    // Check if user has READ access to the file
    if (!check_access(file_index, msg->username, ACCESS_READ)) {
        msg->error_code = ERR_PERMISSION_DENIED;
        strcpy(msg->data, "Read permission required to view checkpoints");
        send_message(client_sock, msg);
        return;
    }
    
    // Save the tag before we overwrite msg->data
    char tag[MAX_FILENAME_LENGTH];
    strncpy(tag, msg->data, MAX_FILENAME_LENGTH - 1);
    tag[MAX_FILENAME_LENGTH - 1] = '\0';
    
    // Find the checkpoint (file-specific, not user-specific)
    pthread_mutex_lock(&checkpoint_mutex);
    int checkpoint_found = 0;
    char response[MAX_BUFFER_SIZE];
    
    for (int i = 0; i < num_checkpoints; i++) {
        if (strcmp(checkpoints[i].filename, msg->filename) == 0 && 
            strcmp(checkpoints[i].tag, tag) == 0) {
            
            // Format timestamp
            char time_str[64];
            struct tm* tm_info = localtime(&checkpoints[i].created);
            strftime(time_str, sizeof(time_str), "%Y-%m-%d %H:%M:%S", tm_info);
            
            snprintf(response, sizeof(response), 
                    "Checkpoint '%s' for file '%s' (created: %s):\n%s\n",
                    tag, msg->filename, time_str, checkpoints[i].content);
            checkpoint_found = 1;
            break;
        }
    }
    pthread_mutex_unlock(&checkpoint_mutex);
    
    if (!checkpoint_found) {
        msg->error_code = ERR_FILE_NOT_FOUND;
        strcpy(msg->data, "Checkpoint not found");
        send_message(client_sock, msg);
        return;
    }
    
    msg->error_code = ERR_SUCCESS;
    strcpy(msg->data, response);
    send_message(client_sock, msg);
}

void handle_revert(int client_sock, Message* msg) {
    // Find the file
    int file_index = find_file(msg->filename);
    if (file_index < 0) {
        msg->error_code = ERR_FILE_NOT_FOUND;
        strcpy(msg->data, "File not found");
        send_message(client_sock, msg);
        return;
    }
    
    // Check if user has WRITE permission (reverting is like writing)
    if (!check_access(file_index, msg->username, ACCESS_WRITE)) {
        msg->error_code = ERR_PERMISSION_DENIED;
        strcpy(msg->data, "Write permission required to revert files");
        send_message(client_sock, msg);
        return;
    }
    
    // Save the tag before we overwrite msg->data
    char tag[MAX_FILENAME_LENGTH];
    strncpy(tag, msg->data, MAX_FILENAME_LENGTH - 1);
    tag[MAX_FILENAME_LENGTH - 1] = '\0';
    
    // Find the checkpoint (file-specific, not user-specific)
    pthread_mutex_lock(&checkpoint_mutex);
    int checkpoint_found = 0;
    int latest_checkpoint_idx = -1;
    time_t latest_time = 0;
    char checkpoint_content[MAX_BUFFER_SIZE];
    
    // If tag is empty, find the latest checkpoint for this file
    if (tag[0] == '\0') {
        for (int i = 0; i < num_checkpoints; i++) {
            if (strcmp(checkpoints[i].filename, msg->filename) == 0) {
                if (latest_checkpoint_idx == -1 || checkpoints[i].created > latest_time) {
                    latest_checkpoint_idx = i;
                    latest_time = checkpoints[i].created;
                }
            }
        }
        if (latest_checkpoint_idx >= 0) {
            strncpy(checkpoint_content, checkpoints[latest_checkpoint_idx].content, MAX_BUFFER_SIZE - 1);
            checkpoint_content[MAX_BUFFER_SIZE - 1] = '\0';
            checkpoint_found = 1;
        }
    } else {
        // Find checkpoint by specific tag
        for (int i = 0; i < num_checkpoints; i++) {
            if (strcmp(checkpoints[i].filename, msg->filename) == 0 && 
                strcmp(checkpoints[i].tag, tag) == 0) {
                
                strncpy(checkpoint_content, checkpoints[i].content, MAX_BUFFER_SIZE - 1);
                checkpoint_content[MAX_BUFFER_SIZE - 1] = '\0';
                checkpoint_found = 1;
                break;
            }
        }
    }
    pthread_mutex_unlock(&checkpoint_mutex);
    
    if (!checkpoint_found) {
        msg->error_code = ERR_FILE_NOT_FOUND;
        strcpy(msg->data, "Checkpoint not found");
        send_message(client_sock, msg);
        return;
    }
    
    // Connect to storage server to revert the file
    pthread_mutex_lock(&ss_mutex);
    int ss_index = files[file_index].ss_index;
    int ss_sock = connect_to_server(storage_servers[ss_index].ip, storage_servers[ss_index].client_port);
    pthread_mutex_unlock(&ss_mutex);
    
    if (ss_sock < 0) {
        msg->error_code = ERR_CONNECTION_FAILED;
        strcpy(msg->data, "Failed to connect to storage server");
        send_message(client_sock, msg);
        return;
    }
    
    // Send revert command to storage server
    Message revert_msg = {0};
    revert_msg.operation = OP_REVERT;
    strncpy(revert_msg.filename, msg->filename, MAX_FILENAME_LENGTH - 1);
    strncpy(revert_msg.username, msg->username, MAX_USERNAME_LENGTH - 1);
    strncpy(revert_msg.data, checkpoint_content, MAX_BUFFER_SIZE - 1);
    
    send_message(ss_sock, &revert_msg);
    Message response;
    receive_message(ss_sock, &response);
    close(ss_sock);
    
    if (response.error_code == ERR_SUCCESS) {
        // Update file metadata
        pthread_mutex_lock(&file_mutex);
        files[file_index].last_modified = time(NULL);
        files[file_index].last_accessed = time(NULL);
        strncpy(files[file_index].last_accessed_by, msg->username, MAX_USERNAME_LENGTH - 1);
        pthread_mutex_unlock(&file_mutex);
        
        msg->error_code = ERR_SUCCESS;
        strcpy(msg->data, "File reverted successfully");
        log_message("NM", "File %s reverted to checkpoint %s by %s", msg->filename, tag, msg->username);
    } else {
        msg->error_code = response.error_code;
        strcpy(msg->data, "Failed to revert file on storage server");
    }
    
    send_message(client_sock, msg);
}

void handle_listcheckpoints(int client_sock, Message* msg) {
    // Find the file
    int file_index = find_file(msg->filename);
    if (file_index < 0) {
        msg->error_code = ERR_FILE_NOT_FOUND;
        strcpy(msg->data, "File not found");
        send_message(client_sock, msg);
        return;
    }
    
    // Check if user has READ access to the file
    if (!check_access(file_index, msg->username, ACCESS_READ)) {
        msg->error_code = ERR_PERMISSION_DENIED;
        strcpy(msg->data, "Read permission required to list checkpoints");
        send_message(client_sock, msg);
        return;
    }
    
    char response[MAX_BUFFER_SIZE];
    int response_len = snprintf(response, sizeof(response), "Checkpoints for %s:\n", msg->filename);
    int checkpoints_found = 0;
    
    // Find all checkpoints for this file (file-specific, not user-specific)
    pthread_mutex_lock(&checkpoint_mutex);
    for (int i = 0; i < num_checkpoints; i++) {
        if (strcmp(checkpoints[i].filename, msg->filename) == 0) {
            
            int remaining = sizeof(response) - response_len;
            if (remaining > 100) {  // Ensure we have space
                char time_str[64];
                struct tm* tm_info = localtime(&checkpoints[i].created);
                strftime(time_str, sizeof(time_str), "%Y-%m-%d %H:%M:%S", tm_info);
                
                response_len += snprintf(response + response_len, remaining,
                                       "  --> %s (created: %s)\n",
                                       checkpoints[i].tag, time_str);
                checkpoints_found++;
            }
        }
    }
    pthread_mutex_unlock(&checkpoint_mutex);
    
    // If no checkpoints found, add appropriate message
    if (checkpoints_found == 0) {
        int remaining = sizeof(response) - response_len;
        if (remaining > 30) {
            snprintf(response + response_len, remaining, "  (No checkpoints found)\n");
        }
    }
    
    msg->error_code = ERR_SUCCESS;
    strcpy(msg->data, response);
    send_message(client_sock, msg);
}

void handle_request_access(int client_sock, Message* msg) {
    // Find the file
    int file_index = find_file(msg->filename);
    if (file_index < 0) {
        msg->error_code = ERR_FILE_NOT_FOUND;
        strcpy(msg->data, "File not found");
        send_message(client_sock, msg);
        return;
    }
    
    // Get file owner
    pthread_mutex_lock(&file_mutex);
    char file_owner[MAX_USERNAME_LENGTH];
    strncpy(file_owner, files[file_index].owner, MAX_USERNAME_LENGTH - 1);
    pthread_mutex_unlock(&file_mutex);
    
    // Check if user is requesting access to their own file
    if (strcmp(file_owner, msg->username) == 0) {
        msg->error_code = ERR_INVALID_OPERATION;
        strcpy(msg->data, "Cannot request access to your own file");
        send_message(client_sock, msg);
        return;
    }
    
    // Determine access type from msg->data ("R" or "W")
    int access_type;
    if (strcmp(msg->data, "R") == 0) {
        access_type = ACCESS_READ;
    } else if (strcmp(msg->data, "W") == 0) {
        access_type = ACCESS_WRITE;
    } else {
        msg->error_code = ERR_INVALID_OPERATION;
        strcpy(msg->data, "Invalid access type. Use 'R' for read or 'W' for write");
        send_message(client_sock, msg);
        return;
    }
    
    // Check if user already has the requested permission
    if (check_access(file_index, msg->username, access_type)) {
        msg->error_code = ERR_INVALID_OPERATION;
        strcpy(msg->data, "Permission already granted - you already have this access level");
        send_message(client_sock, msg);
        return;
    }
    
    // Check if request already exists
    pthread_mutex_lock(&access_request_mutex);
    for (int i = 0; i < num_access_requests; i++) {
        if (strcmp(access_requests[i].filename, msg->filename) == 0 &&
            strcmp(access_requests[i].requester, msg->username) == 0 &&
            access_requests[i].access_type == access_type &&
            access_requests[i].status == 0) {  // pending
            
            msg->error_code = ERR_INVALID_OPERATION;
            strcpy(msg->data, "Access request already pending for this file");
            send_message(client_sock, msg);
            pthread_mutex_unlock(&access_request_mutex);
            return;
        }
    }
    
    // Create new access request
    if (num_access_requests < 500) {
        access_requests[num_access_requests].request_id = next_request_id++;
        strncpy(access_requests[num_access_requests].filename, msg->filename, MAX_FILENAME_LENGTH - 1);
        strncpy(access_requests[num_access_requests].requester, msg->username, MAX_USERNAME_LENGTH - 1);
        strncpy(access_requests[num_access_requests].file_owner, file_owner, MAX_USERNAME_LENGTH - 1);
        access_requests[num_access_requests].access_type = access_type;
        access_requests[num_access_requests].created = time(NULL);
        access_requests[num_access_requests].status = 0;  // pending
        num_access_requests++;
        
        msg->error_code = ERR_SUCCESS;
        snprintf(msg->data, MAX_BUFFER_SIZE, "Access request sent successfully (Request ID: %d)", 
                access_requests[num_access_requests-1].request_id);
        log_message("NM", "Access request #%d: %s access to %s by %s", 
                   access_requests[num_access_requests-1].request_id,
                   (access_type == ACCESS_READ) ? "READ" : "WRITE", 
                   msg->filename, msg->username);
    } else {
        msg->error_code = ERR_INTERNAL_ERROR;
        strcpy(msg->data, "Maximum number of access requests reached");
    }
    
    send_message(client_sock, msg);
    pthread_mutex_unlock(&access_request_mutex);
}

void handle_list_requests(int client_sock, Message* msg) {
    char response[MAX_BUFFER_SIZE];
    int response_len = snprintf(response, sizeof(response), "Access requests for your files:\n");
    int requests_found = 0;
    
    // Find all pending access requests for files owned by this user
    pthread_mutex_lock(&access_request_mutex);
    for (int i = 0; i < num_access_requests; i++) {
        if (strcmp(access_requests[i].file_owner, msg->username) == 0 && 
            access_requests[i].status == 0) {  // pending requests only
            
            int remaining = sizeof(response) - response_len;
            if (remaining > 150) {  // Ensure we have space
                char time_str[64];
                struct tm* tm_info = localtime(&access_requests[i].created);
                strftime(time_str, sizeof(time_str), "%Y-%m-%d %H:%M:%S", tm_info);
                
                response_len += snprintf(response + response_len, remaining,
                                       "  --> Request #%d: %s wants %s access to '%s' (created: %s)\n",
                                       access_requests[i].request_id,
                                       access_requests[i].requester,
                                       (access_requests[i].access_type == ACCESS_READ) ? "READ" : "WRITE",
                                       access_requests[i].filename,
                                       time_str);
                requests_found++;
            }
        }
    }
    pthread_mutex_unlock(&access_request_mutex);
    
    // If no requests found, add appropriate message
    if (requests_found == 0) {
        int remaining = sizeof(response) - response_len;
        if (remaining > 30) {
            snprintf(response + response_len, remaining, "  (No pending requests)\n");
        }
    }
    
    msg->error_code = ERR_SUCCESS;
    strcpy(msg->data, response);
    send_message(client_sock, msg);
}

void handle_approve_access(int client_sock, Message* msg) {
    // Parse request ID from msg->data
    int request_id = atoi(msg->data);
    if (request_id <= 0) {
        msg->error_code = ERR_INVALID_OPERATION;
        strcpy(msg->data, "Invalid request ID");
        send_message(client_sock, msg);
        return;
    }
    
    // Find the access request
    pthread_mutex_lock(&access_request_mutex);
    int request_index = -1;
    for (int i = 0; i < num_access_requests; i++) {
        if (access_requests[i].request_id == request_id) {
            request_index = i;
            break;
        }
    }
    
    if (request_index == -1) {
        msg->error_code = ERR_FILE_NOT_FOUND;
        strcpy(msg->data, "Access request not found");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&access_request_mutex);
        return;
    }
    
    // Check if the user owns the file
    if (strcmp(access_requests[request_index].file_owner, msg->username) != 0) {
        msg->error_code = ERR_PERMISSION_DENIED;
        strcpy(msg->data, "You can only approve requests for your own files");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&access_request_mutex);
        return;
    }
    
    // Check if request is still pending
    if (access_requests[request_index].status != 0) {
        msg->error_code = ERR_INVALID_OPERATION;
        strcpy(msg->data, "Access request already processed");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&access_request_mutex);
        return;
    }
    
    // Approve the request
    access_requests[request_index].status = 1;  // approved
    
    // Find the file and grant access
    int file_index = find_file(access_requests[request_index].filename);
    if (file_index >= 0) {
        pthread_mutex_lock(&file_mutex);
        
        // Check if user already has access
        int found = -1;
        for (int i = 0; i < access_counts[file_index]; i++) {
            if (strcmp(file_access[file_index][i].username, access_requests[request_index].requester) == 0) {
                found = i;
                break;
            }
        }
        
        // Grant or update access
        if (found >= 0) {
            // Update existing access level (upgrade if needed)
            if (access_requests[request_index].access_type > file_access[file_index][found].access_level) {
                file_access[file_index][found].access_level = access_requests[request_index].access_type;
            }
        } else if (access_counts[file_index] < MAX_USERS) {
            // Add new access entry
            strncpy(file_access[file_index][access_counts[file_index]].username, 
                   access_requests[request_index].requester, MAX_USERNAME_LENGTH - 1);
            file_access[file_index][access_counts[file_index]].access_level = access_requests[request_index].access_type;
            access_counts[file_index]++;
        }
        
        pthread_mutex_unlock(&file_mutex);
    }
    
    msg->error_code = ERR_SUCCESS;
    snprintf(msg->data, MAX_BUFFER_SIZE, "Access request #%d approved successfully", request_id);
    send_message(client_sock, msg);
    pthread_mutex_unlock(&access_request_mutex);
    
    log_message("NM", "Access request #%d approved by %s for %s access to %s", 
               request_id, msg->username,
               (access_requests[request_index].access_type == ACCESS_READ) ? "READ" : "WRITE",
               access_requests[request_index].filename);
}

void handle_deny_access(int client_sock, Message* msg) {
    // Parse request ID from msg->data
    int request_id = atoi(msg->data);
    if (request_id <= 0) {
        msg->error_code = ERR_INVALID_OPERATION;
        strcpy(msg->data, "Invalid request ID");
        send_message(client_sock, msg);
        return;
    }
    
    // Find the access request
    pthread_mutex_lock(&access_request_mutex);
    int request_index = -1;
    for (int i = 0; i < num_access_requests; i++) {
        if (access_requests[i].request_id == request_id) {
            request_index = i;
            break;
        }
    }
    
    if (request_index == -1) {
        msg->error_code = ERR_FILE_NOT_FOUND;
        strcpy(msg->data, "Access request not found");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&access_request_mutex);
        return;
    }
    
    // Check if the user owns the file
    if (strcmp(access_requests[request_index].file_owner, msg->username) != 0) {
        msg->error_code = ERR_PERMISSION_DENIED;
        strcpy(msg->data, "You can only deny requests for your own files");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&access_request_mutex);
        return;
    }
    
    // Check if request is still pending
    if (access_requests[request_index].status != 0) {
        msg->error_code = ERR_INVALID_OPERATION;
        strcpy(msg->data, "Access request already processed");
        send_message(client_sock, msg);
        pthread_mutex_unlock(&access_request_mutex);
        return;
    }
    
    // Deny the request
    access_requests[request_index].status = 2;  // denied
    
    msg->error_code = ERR_SUCCESS;
    snprintf(msg->data, MAX_BUFFER_SIZE, "Access request #%d denied successfully", request_id);
    send_message(client_sock, msg);
    pthread_mutex_unlock(&access_request_mutex);
    
    log_message("NM", "Access request #%d denied by %s for %s access to %s", 
               request_id, msg->username,
               (access_requests[request_index].access_type == ACCESS_READ) ? "READ" : "WRITE",
               access_requests[request_index].filename);
}


