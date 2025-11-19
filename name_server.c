#include "common.h"
#include <pthread.h>
#include <signal.h>

// Function declarations
void* monitor_storage_servers(void* arg);

// Name server is always running - no shutdown handling needed

// Trie node for efficient file search
typedef struct TrieNode {
    struct TrieNode* children[256];
    int file_index;
} TrieNode;

#define CACHE_SIZE 100
#define OWNER_HASH_SIZE 256
#define METADATA_CACHE_SIZE 50

typedef struct CacheEntry {
    char filename[MAX_FILENAME_LENGTH];
    int file_index;
    time_t timestamp;
    int access_count;  // For LRU tracking
    struct CacheEntry* hash_next;  // For hash collision chaining
} CacheEntry;

typedef struct {
    CacheEntry* buckets[CACHE_SIZE];  // Hash table buckets
    CacheEntry entries[CACHE_SIZE];   // Actual cache entries
    int next_evict_idx;               // Round-robin eviction index
} CacheHashTable;

// Hash map for owner-based file indexing
typedef struct OwnerIndexNode {
    char owner[MAX_USERNAME_LENGTH];
    int file_indices[MAX_FILES_PER_SS * MAX_STORAGE_SERVERS];
    int count;
} OwnerIndexNode;

// Metadata search cache
typedef struct MetadataSearchCache {
    char search_key[512];  // Combined search criteria
    int result_indices[MAX_FILES_PER_SS * MAX_STORAGE_SERVERS];
    int count;
    time_t timestamp;
} MetadataSearchCache;

// Global data structures
StorageServerInfo storage_servers[MAX_STORAGE_SERVERS];
int num_storage_servers = 0;
pthread_mutex_t ss_mutex = PTHREAD_MUTEX_INITIALIZER;

// Load balancing state
int next_ss_index = 0;  // Round-robin counter

ClientInfo clients[MAX_CLIENTS];
int num_clients = 0;
pthread_mutex_t client_mutex = PTHREAD_MUTEX_INITIALIZER;

FileMetadata files[MAX_FILES_PER_SS * MAX_STORAGE_SERVERS];
int num_files = 0;
pthread_mutex_t file_mutex = PTHREAD_MUTEX_INITIALIZER;

UserAccess file_access[MAX_FILES_PER_SS * MAX_STORAGE_SERVERS][MAX_USERS];
int access_counts[MAX_FILES_PER_SS * MAX_STORAGE_SERVERS];

TrieNode* trie_root = NULL;
CacheHashTable file_cache_table;
pthread_mutex_t cache_mutex = PTHREAD_MUTEX_INITIALIZER;

// Enhanced indexing structures
OwnerIndexNode owner_index[OWNER_HASH_SIZE];
MetadataSearchCache metadata_cache[METADATA_CACHE_SIZE];
int metadata_cache_index = 0;
pthread_mutex_t metadata_cache_mutex = PTHREAD_MUTEX_INITIALIZER;

char registered_users[MAX_USERS][MAX_USERNAME_LENGTH];
int num_registered_users = 0;
pthread_mutex_t user_mutex = PTHREAD_MUTEX_INITIALIZER;

// Persistence functions
void save_metadata_to_disk();
void load_metadata_from_disk();
void save_file_metadata();
void load_file_metadata();
void save_access_control();
void load_access_control();
void save_checkpoints();
void load_checkpoints();
void save_folders();
void load_folders();
unsigned int hash_filename(const char* filename);
unsigned int hash_owner(const char* owner);

// Hierarchical Folder Structure
typedef struct FolderNode {
    char name[MAX_FILENAME_LENGTH];
    char full_path[MAX_PATH_LENGTH];
    char owner[MAX_USERNAME_LENGTH];
    time_t created;
    struct FolderNode* parent;
    struct FolderNode* children[100];  // Max 100 subfolders per folder
    int num_children;
} FolderNode;

FolderNode* root_folder = NULL;  // Global root (parent of all user roots)
FolderNode all_folders[1000];    // Pool of folder nodes
int num_folders = 0;
pthread_mutex_t folder_mutex = PTHREAD_MUTEX_INITIALIZER;

// Hash map for quick user root lookup
typedef struct {
    char username[MAX_USERNAME_LENGTH];
    FolderNode* user_root;
} UserRootEntry;

UserRootEntry user_roots[MAX_USERS];
int num_user_roots = 0;

// Checkpoint tracking
typedef struct {
    char filename[MAX_FILENAME_LENGTH];
    char tag[MAX_FILENAME_LENGTH];
    char owner[MAX_USERNAME_LENGTH];
    time_t created;
    char content[MAX_BUFFER_SIZE];  // Store checkpoint content
} Checkpoint;

Checkpoint checkpoints[1000];  // Store up to 1000 checkpoints
int num_checkpoints = 0;
pthread_mutex_t checkpoint_mutex = PTHREAD_MUTEX_INITIALIZER;

// Access request tracking
typedef struct {
    int request_id;
    char filename[MAX_FILENAME_LENGTH];
    char requester[MAX_USERNAME_LENGTH];
    char file_owner[MAX_USERNAME_LENGTH];
    int access_type;  // ACCESS_READ or ACCESS_WRITE
    time_t created;
    int status;  // 0=pending, 1=approved, 2=denied
} AccessRequest;

AccessRequest access_requests[500];  // Store up to 500 access requests
int num_access_requests = 0;
int next_request_id = 1;
pthread_mutex_t access_request_mutex = PTHREAD_MUTEX_INITIALIZER;

// Trie operations
TrieNode* create_trie_node() {
    TrieNode* node = (TrieNode*)malloc(sizeof(TrieNode));
    for (int i = 0; i < 256; i++) {
        node->children[i] = NULL;
    }
    node->file_index = -1;
    return node;
}

void insert_into_trie(const char* filename, int file_index) {
    if (!trie_root) trie_root = create_trie_node();
    TrieNode* current = trie_root;
    for (int i = 0; filename[i] != '\0'; i++) {
        unsigned char c = (unsigned char)filename[i];
        if (!current->children[c]) current->children[c] = create_trie_node();
        current = current->children[c];
    }
    current->file_index = file_index;
}

int search_in_trie(const char* filename) {
    if (!trie_root) return -1;
    TrieNode* current = trie_root;
    for (int i = 0; filename[i] != '\0'; i++) {
        unsigned char c = (unsigned char)filename[i];
        if (!current->children[c]) return -1;
        current = current->children[c];
    }
    return current->file_index;
}

void invalidate_cache(const char* filename) {
    pthread_mutex_lock(&cache_mutex);
    unsigned int hash = hash_filename(filename);
    CacheEntry** current = &file_cache_table.buckets[hash];
    
    while (*current) {
        if (strcmp((*current)->filename, filename) == 0) {
            // Remove from hash chain
            CacheEntry* to_remove = *current;
            *current = to_remove->hash_next;
            // Clear entry
            to_remove->filename[0] = '\0';
            to_remove->file_index = -1;
            to_remove->access_count = 0;
            to_remove->hash_next = NULL;
            break;
        }
        current = &(*current)->hash_next;
    }
    pthread_mutex_unlock(&cache_mutex);
}

void clear_all_cache() {
    pthread_mutex_lock(&cache_mutex);
    // Clear all buckets
    for (int i = 0; i < CACHE_SIZE; i++) {
        file_cache_table.buckets[i] = NULL;
    }
    // Clear all entries
    for (int i = 0; i < CACHE_SIZE; i++) {
        file_cache_table.entries[i].filename[0] = '\0';
        file_cache_table.entries[i].file_index = -1;
        file_cache_table.entries[i].access_count = 0;
        file_cache_table.entries[i].hash_next = NULL;
    }
    file_cache_table.next_evict_idx = 0;
    pthread_mutex_unlock(&cache_mutex);
}

int search_cache(const char* filename) {
    pthread_mutex_lock(&cache_mutex);
    time_t now = time(NULL);
    unsigned int hash = hash_filename(filename);
    
    // O(1) hash lookup
    CacheEntry* current = file_cache_table.buckets[hash];
    while (current) {
        if (strcmp(current->filename, filename) == 0 &&
            (now - current->timestamp) < 300) {
            current->access_count++;
            int result = current->file_index;
            pthread_mutex_unlock(&cache_mutex);
            return result;
        }
        current = current->hash_next;
    }
    pthread_mutex_unlock(&cache_mutex);
    return -1;
}

void add_to_cache(const char* filename, int file_index) {
    pthread_mutex_lock(&cache_mutex);
    unsigned int hash = hash_filename(filename);
    
    // Check if already in cache - O(1) average
    CacheEntry* current = file_cache_table.buckets[hash];
    while (current) {
        if (strcmp(current->filename, filename) == 0) {
            current->file_index = file_index;
            current->timestamp = time(NULL);
            current->access_count++;
            pthread_mutex_unlock(&cache_mutex);
            return;
        }
        current = current->hash_next;
    }
    
    // Find next slot to evict (round-robin)
    int evict_idx = file_cache_table.next_evict_idx;
    CacheEntry* entry = &file_cache_table.entries[evict_idx];
    file_cache_table.next_evict_idx = (evict_idx + 1) % CACHE_SIZE;
    
    // Remove old entry from hash chain if it exists
    if (entry->filename[0] != '\0') {
        unsigned int old_hash = hash_filename(entry->filename);
        CacheEntry** prev = &file_cache_table.buckets[old_hash];
        while (*prev && *prev != entry) {
            prev = &(*prev)->hash_next;
        }
        if (*prev == entry) {
            *prev = entry->hash_next;
        }
    }
    
    // Add new entry
    strncpy(entry->filename, filename, MAX_FILENAME_LENGTH - 1);
    entry->filename[MAX_FILENAME_LENGTH - 1] = '\0';
    entry->file_index = file_index;
    entry->timestamp = time(NULL);
    entry->access_count = 1;
    
    // Add to hash chain
    entry->hash_next = file_cache_table.buckets[hash];
    file_cache_table.buckets[hash] = entry;
    
    pthread_mutex_unlock(&cache_mutex);
}

// Hash function for cache
unsigned int hash_filename(const char* filename) {
    unsigned int hash = 5381;
    int c;
    while ((c = *filename++)) {
        hash = ((hash << 5) + hash) + c;
    }
    return hash % CACHE_SIZE;
}

// Hash function for owner-based indexing
unsigned int hash_owner(const char* owner) {
    unsigned int hash = 5381;
    int c;
    while ((c = *owner++)) {
        hash = ((hash << 5) + hash) + c;
    }
    return hash % OWNER_HASH_SIZE;
}

// Build owner index for O(1) owner-based searches
void build_owner_index() {
    // Clear existing index
    for (int i = 0; i < OWNER_HASH_SIZE; i++) {
        owner_index[i].count = 0;
        owner_index[i].owner[0] = '\0';
    }
    
    // Build index
    // NOTE: Caller must hold file_mutex
    for (int i = 0; i < num_files; i++) {
        unsigned int hash = hash_owner(files[i].owner);
        
        // Find or create owner entry
        int slot = hash;
        while (owner_index[slot].count > 0 && 
               strcmp(owner_index[slot].owner, files[i].owner) != 0) {
            slot = (slot + 1) % OWNER_HASH_SIZE;
        }
        
        if (owner_index[slot].count == 0) {
            strncpy(owner_index[slot].owner, files[i].owner, MAX_USERNAME_LENGTH - 1);
        }
        
        if (owner_index[slot].count < MAX_FILES_PER_SS * MAX_STORAGE_SERVERS) {
            owner_index[slot].file_indices[owner_index[slot].count++] = i;
        }
    }
    // NOTE: Caller must unlock file_mutex
}

void rebuild_trie() {
    // Clear the trie by reinitializing root
    if (trie_root) {
        // Simple approach: create new root (old one will leak but we're prioritizing correctness)
        trie_root = (TrieNode*)calloc(1, sizeof(TrieNode));
    }
    // Rebuild from current files array
    // NOTE: Caller must hold file_mutex
    for (int i = 0; i < num_files; i++) {
        insert_into_trie(files[i].filename, i);
    }
}

// Search files by owner with O(1) average complexity
int search_by_owner(const char* owner, int* results, int max_results) {
    unsigned int hash = hash_owner(owner);
    int slot = hash;
    int count = 0;
    
    pthread_mutex_lock(&file_mutex);
    
    // Find owner's slot
    while (owner_index[slot].count > 0) {
        if (strcmp(owner_index[slot].owner, owner) == 0) {
            // Found owner's files
            for (int i = 0; i < owner_index[slot].count && count < max_results; i++) {
                results[count++] = owner_index[slot].file_indices[i];
            }
            break;
        }
        slot = (slot + 1) % OWNER_HASH_SIZE;
        if (slot == (int)hash) break; // Wrapped around
    }
    
    pthread_mutex_unlock(&file_mutex);
    return count;
}

// Prefix search in Trie for autocomplete/fuzzy search
void trie_prefix_search(TrieNode* node, char* prefix, int* results, int* count, int max_results) {
    if (!node || *count >= max_results) return;
    
    if (node->file_index >= 0 && node->file_index < num_files) {
        results[(*count)++] = node->file_index;
    }
    
    for (int i = 0; i < 256; i++) {
        if (node->children[i]) {
            trie_prefix_search(node->children[i], prefix, results, count, max_results);
        }
    }
}

int search_by_prefix(const char* prefix, int* results, int max_results) {
    if (!trie_root) return 0;
    
    TrieNode* current = trie_root;
    for (int i = 0; prefix[i] != '\0'; i++) {
        unsigned char c = (unsigned char)prefix[i];
        if (!current->children[c]) return 0;
        current = current->children[c];
    }
    
    int count = 0;
    char temp[MAX_FILENAME_LENGTH];
    strncpy(temp, prefix, MAX_FILENAME_LENGTH - 1);
    trie_prefix_search(current, temp, results, &count, max_results);
    return count;
}

// Metadata search with caching
int search_by_metadata(const char* owner, size_t min_size, size_t max_size, 
                       time_t after_date, time_t before_date, 
                       int* results, int max_results) {
    // Create cache key
    char cache_key[512];
    snprintf(cache_key, sizeof(cache_key), "%s_%zu_%zu_%ld_%ld", 
             owner ? owner : "NULL", min_size, max_size, 
             (long)after_date, (long)before_date);
    
    // Check metadata cache
    pthread_mutex_lock(&metadata_cache_mutex);
    time_t now = time(NULL);
    for (int i = 0; i < METADATA_CACHE_SIZE; i++) {
        if (strcmp(metadata_cache[i].search_key, cache_key) == 0 &&
            (now - metadata_cache[i].timestamp) < 60) {
            // Cache hit
            int count = metadata_cache[i].count < max_results ? 
                       metadata_cache[i].count : max_results;
            for (int j = 0; j < count; j++) {
                results[j] = metadata_cache[i].result_indices[j];
            }
            pthread_mutex_unlock(&metadata_cache_mutex);
            return count;
        }
    }
    pthread_mutex_unlock(&metadata_cache_mutex);
    
    // Cache miss - perform search
    int count = 0;
    pthread_mutex_lock(&file_mutex);
    
    if (owner && owner[0] != '\0') {
        // Use owner index for faster search
        int owner_results[MAX_FILES_PER_SS * MAX_STORAGE_SERVERS];
        int owner_count = search_by_owner(owner, owner_results, 
                                         MAX_FILES_PER_SS * MAX_STORAGE_SERVERS);
        
        for (int i = 0; i < owner_count && count < max_results; i++) {
            int idx = owner_results[i];
            if ((min_size == 0 || files[idx].size >= min_size) &&
                (max_size == 0 || files[idx].size <= max_size) &&
                (after_date == 0 || files[idx].last_modified >= after_date) &&
                (before_date == 0 || files[idx].last_modified <= before_date)) {
                results[count++] = idx;
            }
        }
    } else {
        // Search all files
        for (int i = 0; i < num_files && count < max_results; i++) {
            if ((min_size == 0 || files[i].size >= min_size) &&
                (max_size == 0 || files[i].size <= max_size) &&
                (after_date == 0 || files[i].last_modified >= after_date) &&
                (before_date == 0 || files[i].last_modified <= before_date)) {
                results[count] = i;
                count++;
            }
        }
    }
    
    pthread_mutex_unlock(&file_mutex);
    
    // Store in metadata cache
    pthread_mutex_lock(&metadata_cache_mutex);
    strncpy(metadata_cache[metadata_cache_index].search_key, cache_key, 511);
    metadata_cache[metadata_cache_index].count = count;
    for (int i = 0; i < count && i < MAX_FILES_PER_SS * MAX_STORAGE_SERVERS; i++) {
        metadata_cache[metadata_cache_index].result_indices[i] = results[i];
    }
    metadata_cache[metadata_cache_index].timestamp = now;
    metadata_cache_index = (metadata_cache_index + 1) % METADATA_CACHE_SIZE;
    pthread_mutex_unlock(&metadata_cache_mutex);
    
    return count;
}

int find_file(const char* filename) {
    int cached = search_cache(filename);
    if (cached >= 0 && cached < num_files) return cached;
    int result = search_in_trie(filename);
    if (result >= 0) add_to_cache(filename, result);
    return result;
}

// Internal version without locking (caller must hold file_mutex)
int check_access_unlocked(int file_index, const char* username, int required_access) {
    if (strcmp(files[file_index].owner, username) == 0) {
        return 1;
    }
    for (int i = 0; i < access_counts[file_index]; i++) {
        if (strcmp(file_access[file_index][i].username, username) == 0) {
            return (file_access[file_index][i].access_level >= required_access);
        }
    }
    return 0;
}

// External version with locking
int check_access(int file_index, const char* username, int required_access) {
    pthread_mutex_lock(&file_mutex);
    int result = check_access_unlocked(file_index, username, required_access);
    pthread_mutex_unlock(&file_mutex);
    return result;
}

void register_user(const char* username) {
    pthread_mutex_lock(&user_mutex);
    for (int i = 0; i < num_registered_users; i++) {
        if (strcmp(registered_users[i], username) == 0) {
            pthread_mutex_unlock(&user_mutex);
            return;
        }
    }
    if (num_registered_users < MAX_USERS) {
        strncpy(registered_users[num_registered_users], username, MAX_USERNAME_LENGTH - 1);
        num_registered_users++;
    }
    pthread_mutex_unlock(&user_mutex);
}

void handle_ss_registration(int client_sock, Message* msg);
void handle_client_registration(int client_sock, Message* msg);
void handle_view(int client_sock, Message* msg);
void handle_read(int client_sock, Message* msg);
void handle_create(int client_sock, Message* msg);
void handle_delete(int client_sock, Message* msg);
void handle_info(int client_sock, Message* msg);
void handle_list_users(int client_sock, Message* msg);
void handle_add_access(int client_sock, Message* msg);
void handle_rem_access(int client_sock, Message* msg);
void handle_exec(int client_sock, Message* msg);
void handle_update_metadata(int client_sock, Message* msg);

// Bonus feature handlers
void handle_createfolder(int client_sock, Message* msg);
void handle_move(int client_sock, Message* msg);
void handle_viewfolder(int client_sock, Message* msg);
void handle_rename(int client_sock, Message* msg);
void handle_renamefolder(int client_sock, Message* msg);
void handle_checkpoint(int client_sock, Message* msg);
void handle_viewcheckpoint(int client_sock, Message* msg);
void handle_revert(int client_sock, Message* msg);
void handle_listcheckpoints(int client_sock, Message* msg);
void handle_request_access(int client_sock, Message* msg);
void handle_list_requests(int client_sock, Message* msg);
void handle_approve_access(int client_sock, Message* msg);
void handle_deny_access(int client_sock, Message* msg);
void handle_smartsearch(int client_sock, Message* msg);

void* handle_client(void* arg) {
    int client_sock = *(int*)arg;
    free(arg);
    Message msg;
    
    while (1) {
        if (receive_message(client_sock, &msg) <= 0) break;
        
        switch (msg.operation) {
            case OP_SS_REGISTER: handle_ss_registration(client_sock, &msg); break;
            case OP_CLIENT_REGISTER: handle_client_registration(client_sock, &msg); break;
            case OP_VIEW: handle_view(client_sock, &msg); break;
            case OP_READ:
            case OP_WRITE:
            case OP_STREAM:
            case OP_UNDO:
                handle_read(client_sock, &msg); break;
            case OP_CREATE: handle_create(client_sock, &msg); break;
            case OP_DELETE: handle_delete(client_sock, &msg); break;
            case OP_INFO: handle_info(client_sock, &msg); break;
            case OP_LIST_USERS: handle_list_users(client_sock, &msg); break;
            case OP_ADD_ACCESS: handle_add_access(client_sock, &msg); break;
            case OP_REM_ACCESS: handle_rem_access(client_sock, &msg); break;
            case OP_EXEC: handle_exec(client_sock, &msg); break;
            case OP_UPDATE_METADATA: handle_update_metadata(client_sock, &msg); break;
            case OP_CREATEFOLDER: handle_createfolder(client_sock, &msg); break;
            case OP_MOVE: handle_move(client_sock, &msg); break;
            case OP_VIEWFOLDER: handle_viewfolder(client_sock, &msg); break;
            case OP_RENAME: handle_rename(client_sock, &msg); break;
            case OP_RENAMEFOLDER: handle_renamefolder(client_sock, &msg); break;
            case OP_CHECKPOINT: handle_checkpoint(client_sock, &msg); break;
            case OP_VIEWCHECKPOINT: handle_viewcheckpoint(client_sock, &msg); break;
            case OP_REVERT: handle_revert(client_sock, &msg); break;
            case OP_LISTCHECKPOINTS: handle_listcheckpoints(client_sock, &msg); break;
            case OP_REQUEST_ACCESS: handle_request_access(client_sock, &msg); break;
            case OP_LIST_REQUESTS: handle_list_requests(client_sock, &msg); break;
            case OP_APPROVE_ACCESS: handle_approve_access(client_sock, &msg); break;
            case OP_DENY_ACCESS: handle_deny_access(client_sock, &msg); break;
        }
    }
    close(client_sock);
    return NULL;
}

// Heartbeat monitoring thread for fault tolerance
void* monitor_storage_servers(void* arg) {
    (void)arg;  // Unused
    
    while (1) {
        sleep(10);  // Check every 10 seconds
        
        pthread_mutex_lock(&ss_mutex);
        time_t current_time = time(NULL);
        
        // Heartbeat check (logging disabled to reduce log spam)
        
        for (int i = 0; i < num_storage_servers; i++) {
            time_t age = current_time - storage_servers[i].last_heartbeat;
            if (storage_servers[i].is_active) {
                // Check if heartbeat is stale (no update in last 30 seconds)
                if (age > 30) {
                    storage_servers[i].is_active = 0;
                    log_message("NM", "FAILURE DETECTED: SS%d is DOWN (no heartbeat for %ld seconds)", i, age);
                    
                    // Notify about failover capability
                    pthread_mutex_lock(&file_mutex);
                    for (int j = 0; j < num_files; j++) {
                        if (files[j].ss_index == i && files[j].backup_ss_index >= 0) {
                            log_message("NM", "Failover available: File %s can use backup SS%d", 
                                       files[j].filename, files[j].backup_ss_index);
                        }
                    }
                    pthread_mutex_unlock(&file_mutex);
                }
            }
        }
        pthread_mutex_unlock(&ss_mutex);
    }
    
    return NULL;
}

int main(int argc, char* argv[]) {
    if (argc != 2) {
        printf("Usage: %s <port>\n", argv[0]);
        return 1;
    }
    
    // Initialize logging system
    init_logging("NM");
    
    int port = atoi(argv[1]);
    int server_sock = create_socket();
    if (server_sock < 0 || bind_socket(server_sock, port) < 0) {
        return 1;
    }
    
    // Increase backlog to handle more concurrent connections
    if (listen(server_sock, 1024) < 0) {
        perror("Listen failed");
        return 1;
    }
    
    log_operation(LOG_SUCCESS, "NM", "0.0.0.0", port, "SYSTEM", "STARTUP", 
                  "Name Server started and listening for connections");
    
    // Initialize cache hash table
    memset(&file_cache_table, 0, sizeof(CacheHashTable));
    for (int i = 0; i < CACHE_SIZE; i++) {
        file_cache_table.buckets[i] = NULL;
        file_cache_table.entries[i].filename[0] = '\0';
        file_cache_table.entries[i].file_index = -1;
        file_cache_table.entries[i].hash_next = NULL;
    }
    file_cache_table.next_evict_idx = 0;
    
    // Load metadata from disk on startup
    load_metadata_from_disk();
    
    // Start heartbeat monitoring thread
    pthread_t heartbeat_thread;
    pthread_create(&heartbeat_thread, NULL, monitor_storage_servers, NULL);
    pthread_detach(heartbeat_thread);
    log_message("NM", "Heartbeat monitoring started");
    
    while (1) {
        struct sockaddr_in client_addr;
        socklen_t addr_len = sizeof(client_addr);
        int* client_sock = malloc(sizeof(int));
        *client_sock = accept(server_sock, (struct sockaddr*)&client_addr, &addr_len);
        
        if (*client_sock < 0) {
            free(client_sock);
            continue;
        }
        
        pthread_t thread;
        pthread_create(&thread, NULL, handle_client, client_sock);
        pthread_detach(thread);
    }
    
    return 0;
}

// Persistence Implementation
void save_metadata_to_disk() {
    save_file_metadata();
    save_access_control();
    save_checkpoints();
    save_folders();
    // Auto-save every operation since name server is always running
}

void load_metadata_from_disk() {
    load_file_metadata();
    load_access_control();
    load_checkpoints();
    load_folders();
    log_message("NM", "Metadata loaded from disk");
}

void save_file_metadata() {
    FILE* fp = fopen("nm_files.dat", "wb");
    if (!fp) {
        log_message("NM", "Failed to open nm_files.dat for writing");
        return;
    }
    
    pthread_mutex_lock(&file_mutex);
    log_message("NM", "Saving %d files to disk", num_files);
    size_t written1 = fwrite(&num_files, sizeof(int), 1, fp);
    size_t written2 = fwrite(files, sizeof(FileMetadata), num_files, fp);
    fflush(fp);  // Force write to disk
    pthread_mutex_unlock(&file_mutex);
    
    fclose(fp);
    log_message("NM", "File metadata saved: wrote %zu count, %zu files", written1, written2);
    log_message("NM", "File metadata saved successfully");
}

void load_file_metadata() {
    FILE* fp = fopen("nm_files.dat", "rb");
    if (!fp) {
        log_message("NM", "nm_files.dat not found, starting with empty file list");
        // Initialize owner index (no files, so no need to lock)
        pthread_mutex_lock(&file_mutex);
        build_owner_index();
        pthread_mutex_unlock(&file_mutex);
        return;
    }
    
    pthread_mutex_lock(&file_mutex);
    if (fread(&num_files, sizeof(int), 1, fp) == 1) {
        log_message("NM", "Loading %d files from disk", num_files);
        fread(files, sizeof(FileMetadata), num_files, fp);
        
        // Rebuild trie from loaded files
        for (int i = 0; i < num_files; i++) {
            insert_into_trie(files[i].filename, i);
        }
        log_message("NM", "File metadata loaded successfully");
    } else {
        log_message("NM", "Failed to read file count from nm_files.dat");
    }
    pthread_mutex_unlock(&file_mutex);
    
    fclose(fp);
    
    // Build owner index for efficient metadata searches
    pthread_mutex_lock(&file_mutex);
    build_owner_index();
    pthread_mutex_unlock(&file_mutex);
    log_message("NM", "Owner index built for efficient searches");
}

void save_access_control() {
    FILE* fp = fopen("nm_access.dat", "wb");
    if (!fp) return;
    
    pthread_mutex_lock(&file_mutex);
    fwrite(access_counts, sizeof(int), num_files, fp);
    for (int i = 0; i < num_files; i++) {
        fwrite(file_access[i], sizeof(UserAccess), access_counts[i], fp);
    }
    pthread_mutex_unlock(&file_mutex);
    
    fclose(fp);
}

void load_access_control() {
    FILE* fp = fopen("nm_access.dat", "rb");
    if (!fp) return;
    
    pthread_mutex_lock(&file_mutex);
    if (num_files > 0) {
        fread(access_counts, sizeof(int), num_files, fp);
        for (int i = 0; i < num_files; i++) {
            fread(file_access[i], sizeof(UserAccess), access_counts[i], fp);
        }
    }
    pthread_mutex_unlock(&file_mutex);
    
    fclose(fp);
}

void save_checkpoints() {
    FILE* fp = fopen("nm_checkpoints.dat", "wb");
    if (!fp) return;
    
    pthread_mutex_lock(&checkpoint_mutex);
    fwrite(&num_checkpoints, sizeof(int), 1, fp);
    fwrite(checkpoints, sizeof(Checkpoint), num_checkpoints, fp);
    pthread_mutex_unlock(&checkpoint_mutex);
    
    fclose(fp);
}

void load_checkpoints() {
    FILE* fp = fopen("nm_checkpoints.dat", "rb");
    if (!fp) return;
    
    pthread_mutex_lock(&checkpoint_mutex);
    if (fread(&num_checkpoints, sizeof(int), 1, fp) == 1) {
        fread(checkpoints, sizeof(Checkpoint), num_checkpoints, fp);
    }
    pthread_mutex_unlock(&checkpoint_mutex);
    
    fclose(fp);
}

void save_folders() {
    FILE* fp = fopen("nm_folders.dat", "wb");
    if (!fp) return;
    
    pthread_mutex_lock(&folder_mutex);
    fwrite(&num_folders, sizeof(int), 1, fp);
    fwrite(all_folders, sizeof(FolderNode), num_folders, fp);
    pthread_mutex_unlock(&folder_mutex);
    
    fclose(fp);
}

void load_folders() {
    FILE* fp = fopen("nm_folders.dat", "rb");
    if (!fp) return;
    
    pthread_mutex_lock(&folder_mutex);
    if (fread(&num_folders, sizeof(int), 1, fp) == 1) {
        fread(all_folders, sizeof(FolderNode), num_folders, fp);
        
        // Rebuild folder hierarchy pointers
        if (num_folders > 0) {
            root_folder = &all_folders[0];
            for (int i = 0; i < num_folders; i++) {
                for (int j = 0; j < all_folders[i].num_children; j++) {
                    // Find child by comparing full_path
                    for (int k = 0; k < num_folders; k++) {
                        if (strstr(all_folders[k].full_path, all_folders[i].full_path) == all_folders[k].full_path &&
                            strlen(all_folders[k].full_path) > strlen(all_folders[i].full_path)) {
                            // This could be a child - need more sophisticated matching
                            // For now, we'll rebuild the hierarchy on next folder operation
                        }
                    }
                }
            }
        }
    }
    pthread_mutex_unlock(&folder_mutex);
    
    fclose(fp);
}
