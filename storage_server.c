#include "common.h"
#include <sys/stat.h>
#include <fcntl.h>
#include <errno.h>
#include <stdlib.h>

#define STORAGE_DIR_PREFIX "ss_storage"
#define MAX_SENTENCE_LOCKS 1000

typedef struct {
    char filename[MAX_FILENAME_LENGTH];
    int sentence_num;
    char locked_by[MAX_USERNAME_LENGTH];
    time_t lock_time;
} SentenceLock;

typedef struct {
    char filename[MAX_FILENAME_LENGTH];
    char content[MAX_BUFFER_SIZE];
    time_t timestamp;
} UndoEntry;

// Multi-level undo system - stack of changes per file
#define MAX_UNDO_LEVELS 10  // Maximum undo levels per file
typedef struct {
    char filename[MAX_FILENAME_LENGTH];
    UndoEntry undo_stack[MAX_UNDO_LEVELS];  // Stack of undo entries
    int stack_top;  // Index of top element (-1 if empty)
} FileUndoStack;

SentenceLock sentence_locks[MAX_SENTENCE_LOCKS];
int num_locks = 0;
pthread_mutex_t lock_mutex = PTHREAD_MUTEX_INITIALIZER;

// File-level write locks to make merge+write atomic
typedef struct {
    char filename[MAX_FILENAME_LENGTH];
    pthread_mutex_t mutex;
} FileWriteLock;

FileWriteLock file_write_locks[MAX_FILES_PER_SS];
int num_write_locks = 0;
pthread_mutex_t write_lock_mutex = PTHREAD_MUTEX_INITIALIZER;

// Get or create file write lock
pthread_mutex_t* get_file_write_lock(const char* filename) {
    pthread_mutex_lock(&write_lock_mutex);
    
    // Find existing lock
    for (int i = 0; i < num_write_locks; i++) {
        if (strcmp(file_write_locks[i].filename, filename) == 0) {
            pthread_mutex_unlock(&write_lock_mutex);
            return &file_write_locks[i].mutex;
        }
    }
    
    // Create new lock
    if (num_write_locks < MAX_FILES_PER_SS) {
        strcpy(file_write_locks[num_write_locks].filename, filename);
        pthread_mutex_init(&file_write_locks[num_write_locks].mutex, NULL);
        pthread_mutex_t* lock = &file_write_locks[num_write_locks].mutex;
        num_write_locks++;
        pthread_mutex_unlock(&write_lock_mutex);
        return lock;
    }
    
    pthread_mutex_unlock(&write_lock_mutex);
    return NULL;
}

FileUndoStack file_undo_stacks[MAX_FILES_PER_SS];
int num_undo_stacks = 0;
pthread_mutex_t undo_mutex = PTHREAD_MUTEX_INITIALIZER;

char ss_id[64];
char nm_ip[INET_ADDRSTRLEN];
int nm_port;
int client_port;
char storage_dir[256];

// File operations
void ensure_storage_dir() {
    struct stat st = {0};
    if (stat(storage_dir, &st) == -1) {
        mkdir(storage_dir, 0700);
    }
}

void get_file_path(const char* filename, char* path) {
    snprintf(path, MAX_PATH_LENGTH, "%s/%s", storage_dir, filename);
}

// Create parent directories if they don't exist
void ensure_parent_dir(const char* filepath) {
    char dirpath[MAX_PATH_LENGTH];
    strncpy(dirpath, filepath, MAX_PATH_LENGTH - 1);
    dirpath[MAX_PATH_LENGTH - 1] = '\0';
    
    // Find the last '/' to get the directory part
    char* last_slash = strrchr(dirpath, '/');
    if (last_slash && last_slash != dirpath) {
        *last_slash = '\0';  // Terminate at the last slash to get directory
        
        // Create directory recursively with mkdir -p behavior
        char temp[MAX_PATH_LENGTH];
        char* p = NULL;
        size_t len;
        
        snprintf(temp, sizeof(temp), "%s", dirpath);
        len = strlen(temp);
        if (temp[len - 1] == '/') {
            temp[len - 1] = 0;
        }
        
        for (p = temp + 1; *p; p++) {
            if (*p == '/') {
                *p = 0;
                mkdir(temp, 0755);
                *p = '/';
            }
        }
        mkdir(temp, 0755);
    }
}

int read_file_content(const char* filename, char* buffer, size_t buffer_size) {
    char path[MAX_PATH_LENGTH];
    get_file_path(filename, path);
    
    FILE* fp = fopen(path, "r");
    if (!fp) return -1;
    
    size_t bytes_read = fread(buffer, 1, buffer_size - 1, fp);
    buffer[bytes_read] = '\0';
    fclose(fp);
    return 0;
}

void convert_escape_sequences(const char* input, char* output, size_t output_size) {
    size_t i = 0, j = 0;
    while (input[i] != '\0' && j < output_size - 1) {
        if (input[i] == '\\' && input[i + 1] == 'n') {
            output[j++] = '\n';
            i += 2;
        } else {
            output[j++] = input[i++];
        }
    }
    output[j] = '\0';
}

int write_file_content(const char* filename, const char* content) {
    char path[MAX_PATH_LENGTH];
    get_file_path(filename, path);
    
    FILE* fp = fopen(path, "w");
    if (!fp) return -1;
    
    // Convert \n escape sequences to actual newlines
    char converted_content[MAX_BUFFER_SIZE];
    convert_escape_sequences(content, converted_content, sizeof(converted_content));
    
    fputs(converted_content, fp);
    fclose(fp);
    return 0;
}

void save_undo(const char* filename, const char* content) {
    pthread_mutex_lock(&undo_mutex);
    
    // Find existing undo stack for this file
    FileUndoStack* stack = NULL;
    for (int i = 0; i < num_undo_stacks; i++) {
        if (strcmp(file_undo_stacks[i].filename, filename) == 0) {
            stack = &file_undo_stacks[i];
            break;
        }
    }
    
    // Create new undo stack if not found
    if (stack == NULL && num_undo_stacks < MAX_FILES_PER_SS) {
        stack = &file_undo_stacks[num_undo_stacks];
        strncpy(stack->filename, filename, MAX_FILENAME_LENGTH - 1);
        stack->stack_top = -1;  // Empty stack
        num_undo_stacks++;
    }
    
    if (stack != NULL) {
        // Push new undo entry onto stack
        if (stack->stack_top < MAX_UNDO_LEVELS - 1) {
            stack->stack_top++;
        } else {
            // Stack is full, shift all entries down (remove oldest)
            for (int i = 0; i < MAX_UNDO_LEVELS - 1; i++) {
                stack->undo_stack[i] = stack->undo_stack[i + 1];
            }
        }
        
        // Add new entry at top
        strncpy(stack->undo_stack[stack->stack_top].filename, filename, MAX_FILENAME_LENGTH - 1);
        strncpy(stack->undo_stack[stack->stack_top].content, content, MAX_BUFFER_SIZE - 1);
        stack->undo_stack[stack->stack_top].timestamp = time(NULL);
        
        log_message("SS", "Undo saved for %s (stack depth: %d)", filename, stack->stack_top + 1);
    }
    
    pthread_mutex_unlock(&undo_mutex);
}

int get_undo_content(const char* filename, char* buffer) {
    pthread_mutex_lock(&undo_mutex);
    
    // Find undo stack for this file
    FileUndoStack* stack = NULL;
    for (int i = 0; i < num_undo_stacks; i++) {
        if (strcmp(file_undo_stacks[i].filename, filename) == 0) {
            stack = &file_undo_stacks[i];
            break;
        }
    }
    
    if (stack == NULL || stack->stack_top < 0) {
        pthread_mutex_unlock(&undo_mutex);
        return -1;  // No undo history available
    }
    
    // Get content from top of stack and pop it
    strncpy(buffer, stack->undo_stack[stack->stack_top].content, MAX_BUFFER_SIZE - 1);
    buffer[MAX_BUFFER_SIZE - 1] = '\0';
    
    log_message("SS", "Undo retrieved for %s (remaining stack depth: %d)", filename, stack->stack_top);
    
    // Pop the entry from stack
    stack->stack_top--;
    
    pthread_mutex_unlock(&undo_mutex);
    return 0;
}

// Sentence locking
int lock_sentence(const char* filename, int sentence_num, const char* username) {
    pthread_mutex_lock(&lock_mutex);
    for (int i = 0; i < num_locks; i++) {
        if (strcmp(sentence_locks[i].filename, filename) == 0 && 
            sentence_locks[i].sentence_num == sentence_num) {
            pthread_mutex_unlock(&lock_mutex);
            return -1;
        }
    }
    if (num_locks < MAX_SENTENCE_LOCKS) {
        strncpy(sentence_locks[num_locks].filename, filename, MAX_FILENAME_LENGTH - 1);
        sentence_locks[num_locks].sentence_num = sentence_num;
        strncpy(sentence_locks[num_locks].locked_by, username, MAX_USERNAME_LENGTH - 1);
        sentence_locks[num_locks].lock_time = time(NULL);
        num_locks++;
    }
    pthread_mutex_unlock(&lock_mutex);
    return 0;
}

void unlock_sentence(const char* filename, int sentence_num) {
    pthread_mutex_lock(&lock_mutex);
    for (int i = 0; i < num_locks; i++) {
        if (strcmp(sentence_locks[i].filename, filename) == 0 && 
            sentence_locks[i].sentence_num == sentence_num) {
            for (int j = i; j < num_locks - 1; j++) {
                sentence_locks[j] = sentence_locks[j + 1];
            }
            num_locks--;
            break;
        }
    }
    pthread_mutex_unlock(&lock_mutex);
}

// Check if any sentence in a file is currently locked
int is_file_locked(const char* filename) {
    pthread_mutex_lock(&lock_mutex);
    for (int i = 0; i < num_locks; i++) {
        if (strcmp(sentence_locks[i].filename, filename) == 0) {
            pthread_mutex_unlock(&lock_mutex);
            return 1;  // File has at least one locked sentence
        }
    }
    pthread_mutex_unlock(&lock_mutex);
    return 0;  // No locks on this file
}

// Parse file into sentences
int parse_sentences(const char* content, char sentences[][MAX_SENTENCE_LENGTH], int* num_sentences) {
    *num_sentences = 0;
    int sent_idx = 0, char_idx = 0;
    
    // Skip leading spaces
    int i = 0;
    while (content[i] == ' ' && content[i] != '\0') i++;
    
    for (; content[i] != '\0'; i++) {
        // Newlines are just regular characters, not delimiters - just add them to content
        if (content[i] == '\n') {
            sentences[sent_idx][char_idx++] = '\n';
            continue;
        }
        
        // Add current character
        sentences[sent_idx][char_idx++] = content[i];
        
        // Check if we just added a sentence delimiter (., !, ?)
        if (content[i] == '.' || content[i] == '!' || content[i] == '?') {
            // Complete this sentence (delimiter is part of the sentence)
            sentences[sent_idx][char_idx] = '\0';
            sent_idx++;
            char_idx = 0;
            if (sent_idx >= 1000) break;
            
            // Skip trailing spaces after delimiter
            while (content[i + 1] == ' ') {
                i++;
            }
        }
    }
    
    // If there's content without a delimiter at the end, that's the last sentence
    if (char_idx > 0) {
        sentences[sent_idx][char_idx] = '\0';
        sent_idx++;
    }
    
    *num_sentences = sent_idx;
    return 0;
}

// Update sentence with word insertions
void update_sentence(char* sentence, int word_index, const char* new_content) {
    char words[1000][MAX_WORD_LENGTH];
    int num_words = 0;
    
    // Parse sentence into words
    char temp[MAX_SENTENCE_LENGTH];
    strncpy(temp, sentence, MAX_SENTENCE_LENGTH - 1);
    char* token = strtok(temp, " ");
    while (token != NULL && num_words < 1000) {
        strncpy(words[num_words], token, MAX_WORD_LENGTH - 1);
        num_words++;
        token = strtok(NULL, " ");
    }
    
    // Parse new content into words
    char new_words[100][MAX_WORD_LENGTH];
    int num_new_words = 0;
    char temp_content[MAX_BUFFER_SIZE];
    strncpy(temp_content, new_content, MAX_BUFFER_SIZE - 1);
    token = strtok(temp_content, " ");
    while (token != NULL && num_new_words < 100) {
        strncpy(new_words[num_new_words], token, MAX_WORD_LENGTH - 1);
        num_new_words++;
        token = strtok(NULL, " ");
    }
    
    // Insert words starting at word_index (0-based indexing)
    int insert_pos = word_index;
    char saved_delimiter[2] = "";  // To save trailing delimiter for replacement case
    
    // If word_index is >= 100, it means "replace entire sentence" behavior
    if (insert_pos >= 100) {
        // Save the trailing delimiter if sentence has one (to preserve it)
        if (num_words > 0) {
            int last_idx = num_words - 1;
            if (strlen(words[last_idx]) == 1) {
                char c = words[last_idx][0];
                if (c == '.' || c == '!' || c == '?') {
                    saved_delimiter[0] = c;
                    saved_delimiter[1] = '\0';
                }
            }
        }
        
        // Clear the sentence and start fresh with new words only
        num_words = 0;
        insert_pos = 0;
    } else if (insert_pos >= num_words) {
        // For smaller indices just past the end, insert before trailing standalone delimiters
        insert_pos = num_words;
        
        // Find trailing standalone delimiters
        int trailing_delimiters = 0;
        for (int i = num_words - 1; i >= 0; i--) {
            int word_len = strlen(words[i]);
            if (word_len == 1) {
                char c = words[i][0];
                if (c == '.' || c == '?' || c == '!') {
                    trailing_delimiters++;
                } else {
                    break;
                }
            } else {
                break;
            }
        }
        
        // Insert before trailing standalone delimiters
        if (trailing_delimiters >= 1 && num_words > trailing_delimiters) {
            insert_pos = num_words - trailing_delimiters;
        }
    }
    
    // Shift existing words to make room for new words (if inserting in middle)
    if (insert_pos < num_words) {
        for (int i = num_words - 1; i >= insert_pos; i--) {
            if (i + num_new_words < 1000) {
                strncpy(words[i + num_new_words], words[i], MAX_WORD_LENGTH - 1);
            }
        }
    }
    
    // Insert new words
    for (int i = 0; i < num_new_words && insert_pos + i < 1000; i++) {
        strncpy(words[insert_pos + i], new_words[i], MAX_WORD_LENGTH - 1);
    }
    
    num_words += num_new_words;
    
    // If we saved a delimiter from replacement (word_index >= 100), append it now
    if (saved_delimiter[0] != '\0' && num_words < 1000) {
        strncpy(words[num_words], saved_delimiter, MAX_WORD_LENGTH - 1);
        num_words++;
    }
    
    // Reconstruct sentence
    sentence[0] = '\0';
    for (int i = 0; i < num_words; i++) {
        if (i > 0) strcat(sentence, " ");
        strcat(sentence, words[i]);
    }
}

void handle_create(int client_sock, Message* msg) {
    char path[MAX_PATH_LENGTH];
    get_file_path(msg->filename, path);
    
    log_operation(LOG_REQUEST, "SS", msg->ip, msg->port, "SYSTEM", "CREATE", 
                  msg->filename);
    
    // Ensure parent directory exists (for folder support)
    ensure_parent_dir(path);
    
    // Use O_CREAT | O_EXCL for atomic exclusive creation
    int fd = open(path, O_CREAT | O_EXCL | O_WRONLY, 0644);
    if (fd < 0) {
        if (errno == EEXIST) {
            msg->error_code = ERR_FILE_EXISTS;
            strcpy(msg->data, "File already exists");
            log_operation(LOG_ERROR, "SS", msg->ip, msg->port, "SYSTEM", "CREATE", 
                          "File already exists");
        } else {
            msg->error_code = ERR_INTERNAL_ERROR;
            strcpy(msg->data, "Failed to create file");
            log_operation(LOG_ERROR, "SS", msg->ip, msg->port, "SYSTEM", "CREATE", 
                          "Failed to create file");
        }
    } else {
        close(fd);
        msg->error_code = ERR_SUCCESS;
        strcpy(msg->data, "File created successfully!");
        log_operation(LOG_SUCCESS, "SS", msg->ip, msg->port, "SYSTEM", "CREATE", 
                      msg->filename);
    }
    send_message(client_sock, msg);
}

void handle_delete(int client_sock, Message* msg) {
    char path[MAX_PATH_LENGTH];
    get_file_path(msg->filename, path);
    
    log_operation(LOG_REQUEST, "SS", msg->ip, msg->port, "SYSTEM", "DELETE", 
                  msg->filename);
    
    // Check if anyone is currently writing to this file
    if (is_file_locked(msg->filename)) {
        msg->error_code = ERR_INVALID_OPERATION;
        strcpy(msg->data, "ERROR: Cannot delete file - another user is currently writing to it");
        log_operation(LOG_WARNING, "SS", msg->ip, msg->port, "SYSTEM", "DELETE", 
                      "File is locked by active write operation");
        send_message(client_sock, msg);
        return;
    }
    
    if (unlink(path) == 0) {
        msg->error_code = ERR_SUCCESS;
        strcpy(msg->data, "File deleted successfully!");
        log_operation(LOG_SUCCESS, "SS", msg->ip, msg->port, "SYSTEM", "DELETE", 
                      msg->filename);
    } else {
        msg->error_code = ERR_FILE_NOT_FOUND;
        strcpy(msg->data, "File not found");
        log_operation(LOG_ERROR, "SS", msg->ip, msg->port, "SYSTEM", "DELETE", 
                      "File not found");
    }
    send_message(client_sock, msg);
}

void handle_read(int client_sock, Message* msg) {
    char content[MAX_BUFFER_SIZE];
    
    // Only log non-internal operations
    if (!(msg->flags & FLAG_INTERNAL_OP)) {
        log_operation(LOG_REQUEST, "SS", msg->ip, msg->port, msg->username, "READ", 
                      msg->filename);
    }
    
    if (read_file_content(msg->filename, content, sizeof(content)) < 0) {
        msg->error_code = ERR_FILE_NOT_FOUND;
        strcpy(msg->data, "File not found");
        log_operation(LOG_ERROR, "SS", msg->ip, msg->port, msg->username, "READ", 
                      "File not found");
    } else {
        msg->error_code = ERR_SUCCESS;
        strncpy(msg->data, content, MAX_BUFFER_SIZE - 1);
        if (!(msg->flags & FLAG_INTERNAL_OP)) {
            log_operation(LOG_SUCCESS, "SS", msg->ip, msg->port, msg->username, "READ", 
                          msg->filename);
        }
    }
    send_message(client_sock, msg);
}

void handle_write(int client_sock, Message* msg) {
    log_operation(LOG_REQUEST, "SS", msg->ip, msg->port, msg->username, "WRITE", 
                  msg->filename);
    
    // Lock sentence
    if (lock_sentence(msg->filename, msg->sentence_num, msg->username) < 0) {
        msg->error_code = ERR_SENTENCE_LOCKED;
        strcpy(msg->data, "Sentence is locked by another user");
        log_operation(LOG_WARNING, "SS", msg->ip, msg->port, msg->username, "WRITE", 
                      "Sentence locked by another user");
        send_message(client_sock, msg);
        return;
    }
    
    // Read current content for validation
    char content[MAX_BUFFER_SIZE];
    if (read_file_content(msg->filename, content, sizeof(content)) < 0) {
        unlock_sentence(msg->filename, msg->sentence_num);
        msg->error_code = ERR_FILE_NOT_FOUND;
        strcpy(msg->data, "File not found");
        send_message(client_sock, msg);
        return;
    }
    
    // Parse into sentences for validation
    char sentences[1000][MAX_SENTENCE_LENGTH];
    int num_sentences;
    parse_sentences(content, sentences, &num_sentences);
    
    // Validate sentence index
    if (num_sentences == 0) {
        // Empty file - can only write to sentence 0
        if (msg->sentence_num != 0) {
            unlock_sentence(msg->filename, msg->sentence_num);
            msg->error_code = ERR_INDEX_OUT_OF_RANGE;
            sprintf(msg->data, "Sentence index out of range. File is empty, can only write to sentence 0");
            send_message(client_sock, msg);
            return;
        }
    } else if (msg->sentence_num > num_sentences) {
        // Out of range
        unlock_sentence(msg->filename, msg->sentence_num);
        msg->error_code = ERR_INDEX_OUT_OF_RANGE;
        sprintf(msg->data, "Sentence index out of range. File has %d sentence%s (indices 0-%d)", 
                num_sentences, num_sentences == 1 ? "" : "s", num_sentences - 1);
        send_message(client_sock, msg);
        return;
    } else if (msg->sentence_num == num_sentences) {
        // Appending new sentence - previous must end with delimiter
        if (num_sentences > 0) {
            int prev_len = strlen(sentences[num_sentences - 1]);
            if (prev_len > 0) {
                char last_char = sentences[num_sentences - 1][prev_len - 1];
                if (last_char != '.' && last_char != '!' && last_char != '?') {
                    unlock_sentence(msg->filename, msg->sentence_num);
                    msg->error_code = ERR_INDEX_OUT_OF_RANGE;
                    sprintf(msg->data, "Cannot append sentence %d. Previous sentence must end with delimiter (., !, or ?)", 
                            msg->sentence_num);
                    send_message(client_sock, msg);
                    return;
                }
            }
        }
    }
    
    // Save for undo
    save_undo(msg->filename, content);
    
    // Send ACK to start receiving updates
    msg->error_code = ERR_SUCCESS;
    strcpy(msg->data, "Ready for updates");
    send_message(client_sock, msg);
    
    // Collect all word updates in memory (use heap to avoid stack overflow)
    typedef struct {
        int word_index;
        char content[512];  // Reasonable size for word content
    } WordUpdate;
    
    WordUpdate* updates = malloc(sizeof(WordUpdate) * 100);  // Max 100 updates per WRITE
    if (!updates) {
        unlock_sentence(msg->filename, msg->sentence_num);
        msg->error_code = ERR_INTERNAL_ERROR;
        strcpy(msg->data, "Memory allocation failed");
        send_message(client_sock, msg);
        return;
    }
    int num_updates = 0;
    
    // Receive word updates until ETIRW
    while (1) {
        Message update;
        if (receive_message(client_sock, &update) <= 0) break;
        
        if (update.operation == OP_STOP) break;
        
        // Store update
        if (num_updates < 100) {
            updates[num_updates].word_index = update.word_index;
            strncpy(updates[num_updates].content, update.data, sizeof(updates[num_updates].content) - 1);
            updates[num_updates].content[sizeof(updates[num_updates].content) - 1] = '\0';
            num_updates++;
        }
    }
    
    // Get file-level write lock for atomicity of final write
    // This is acquired AFTER collecting updates to allow concurrent edits to different sentences
    pthread_mutex_t* file_lock = get_file_write_lock(msg->filename);
    if (file_lock) pthread_mutex_lock(file_lock);
    
    // Re-read file to get latest content (while holding file lock)
    if (read_file_content(msg->filename, content, sizeof(content)) < 0) {
        content[0] = '\0';  // Empty file
    }
    
    // Parse latest content
    parse_sentences(content, sentences, &num_sentences);
    
    // If file is empty and writing to sentence 0, initialize
    if (num_sentences == 0 && msg->sentence_num == 0) {
        sentences[0][0] = '\0';
        num_sentences = 1;
    }
    // If appending new sentence
    else if (msg->sentence_num == num_sentences) {
        sentences[msg->sentence_num][0] = '\0';
        num_sentences++;
    }
    
    // Apply all updates IN ORDER to the target sentence
    for (int u = 0; u < num_updates; u++) {
        update_sentence(sentences[msg->sentence_num], updates[u].word_index, updates[u].content);
    }
    
    // After ALL updates applied, check if sentence now contains delimiters and split if needed
    char temp_sentences[1000][MAX_SENTENCE_LENGTH];
    int temp_count = 0;
    parse_sentences(sentences[msg->sentence_num], temp_sentences, &temp_count);
    
    if (temp_count > 1) {
        // Sentence was split - need to reorganize
        int sentences_to_insert = temp_count - 1;
        
        // Shift subsequent sentences to make room
        for (int i = num_sentences - 1; i > msg->sentence_num; i--) {
            if (i + sentences_to_insert < 1000) {
                strcpy(sentences[i + sentences_to_insert], sentences[i]);
            }
        }
        
        // Insert split sentences
        for (int i = 0; i < temp_count && msg->sentence_num + i < 1000; i++) {
            strcpy(sentences[msg->sentence_num + i], temp_sentences[i]);
        }
        
        num_sentences += sentences_to_insert;
        if (num_sentences > 1000) num_sentences = 1000;
    } else if (temp_count == 1) {
        // No split, just update the sentence
        strcpy(sentences[msg->sentence_num], temp_sentences[0]);
    }
    
    // Reconstruct file content from the merged sentences
    content[0] = '\0';
    int first_sentence = 1;
    for (int i = 0; i < num_sentences; i++) {
        int sent_len = strlen(sentences[i]);
        
        // Strip trailing spaces from this sentence before processing
        while (sent_len > 0 && sentences[i][sent_len - 1] == ' ') {
            sentences[i][sent_len - 1] = '\0';
            sent_len--;
        }
        
        // Add space between sentences (but not after newlines)
        if (!first_sentence) {
            int len = strlen(content);
            if (len > 0 && content[len - 1] != ' ' && content[len - 1] != '\n') {
                strcat(content, " ");
            }
        }
        first_sentence = 0;
        
        strcat(content, sentences[i]);
        
        // Don't auto-add punctuation - preserve user's exact content
    }
    
    // Calculate metadata before writing
    int word_count = 0;
    int sentence_count = 0;
    int char_count = strlen(content);
    char temp_content[MAX_BUFFER_SIZE];
    strncpy(temp_content, content, MAX_BUFFER_SIZE - 1);
    
    // Count words
    char* token = strtok(temp_content, " \t\n");
    while (token != NULL) {
        word_count++;
        token = strtok(NULL, " \t\n");
    }
    
    // Count sentences using proper sentence parsing (handles consecutive delimiters correctly)
    char parsed_sentences[1000][MAX_SENTENCE_LENGTH];
    int num_parsed_sentences = 0;
    parse_sentences(content, parsed_sentences, &num_parsed_sentences);
    sentence_count = num_parsed_sentences;
    
    // Write back (still holding file lock)
    write_file_content(msg->filename, content);
    
    // Release file lock BEFORE unlocking sentence
    if (file_lock) pthread_mutex_unlock(file_lock);
    
    // Free updates array
    free(updates);
    
    // Now unlock the sentence
    unlock_sentence(msg->filename, msg->sentence_num);
    
    // Replicate to backup - ask NM for backup SS info
    int nm_sock = connect_to_server(nm_ip, nm_port);
    if (nm_sock >= 0) {
        Message backup_req = {0};
        backup_req.operation = OP_INFO;
        strcpy(backup_req.filename, msg->filename);
        strcpy(backup_req.username, msg->username);
        
        send_message(nm_sock, &backup_req);
        receive_message(nm_sock, &backup_req);
        close(nm_sock);
        
        // backup info is in backup_req.ip and backup_req.port (reused fields)
        if (backup_req.error_code == ERR_SUCCESS && backup_req.port > 0) {
            int backup_sock = connect_to_server(backup_req.ip, backup_req.port);
            if (backup_sock >= 0) {
                Message rep_msg = {0};
                rep_msg.operation = OP_REPLICATE;
                strcpy(rep_msg.filename, msg->filename);
                strncpy(rep_msg.data, content, sizeof(rep_msg.data) - 1);
                
                send_message(backup_sock, &rep_msg);
                close(backup_sock);
                log_operation(LOG_INFO, "SS", backup_req.ip, backup_req.port, 
                              msg->username, "REPLICATE", msg->filename);
            }
        }
    }
    
    msg->error_code = ERR_SUCCESS;
    msg->word_count = word_count;
    msg->char_count = char_count;
    msg->sentence_count = sentence_count;
    strcpy(msg->data, "Write successful!");
    log_operation(LOG_SUCCESS, "SS", msg->ip, msg->port, msg->username, "WRITE", 
                  "Write completed successfully");
    send_message(client_sock, msg);
}

void handle_stream(int client_sock, Message* msg) {
    char content[MAX_BUFFER_SIZE];
    
    log_operation(LOG_REQUEST, "SS", msg->ip, msg->port, msg->username, "STREAM", 
                  msg->filename);
    
    if (read_file_content(msg->filename, content, sizeof(content)) < 0) {
        msg->error_code = ERR_FILE_NOT_FOUND;
        strcpy(msg->data, "File not found");
        log_operation(LOG_ERROR, "SS", msg->ip, msg->port, msg->username, "STREAM", 
                      "File not found");
        send_message(client_sock, msg);
        return;
    }
    
    msg->error_code = ERR_SUCCESS;
    send_message(client_sock, msg);
    
    // Send content word by word, preserving newlines
    int i = 0;
    char word_buffer[MAX_BUFFER_SIZE];
    int word_idx = 0;
    
    while (content[i] != '\0') {
        if (content[i] == ' ' || content[i] == '\t' || content[i] == '\n') {
            // Send current word if any
            if (word_idx > 0) {
                word_buffer[word_idx] = '\0';
                Message word_msg = *msg;
                strncpy(word_msg.data, word_buffer, MAX_BUFFER_SIZE - 1);
                send_message(client_sock, &word_msg);
                usleep(STREAM_DELAY_MS * 1000);
                word_idx = 0;
            }
            // Send newline as separate token
            if (content[i] == '\n') {
                Message newline_msg = *msg;
                strcpy(newline_msg.data, "\n");
                send_message(client_sock, &newline_msg);
                usleep(STREAM_DELAY_MS * 1000);
            }
            i++;
        } else {
            word_buffer[word_idx++] = content[i++];
        }
    }
    // Send last word if any
    if (word_idx > 0) {
        word_buffer[word_idx] = '\0';
        Message word_msg = *msg;
        strncpy(word_msg.data, word_buffer, MAX_BUFFER_SIZE - 1);
        send_message(client_sock, &word_msg);
        usleep(STREAM_DELAY_MS * 1000);
    }
    
    msg->operation = OP_STOP;
    send_message(client_sock, msg);
    log_operation(LOG_SUCCESS, "SS", msg->ip, msg->port, msg->username, "STREAM", 
                  "Streaming completed");
}

void handle_undo(int client_sock, Message* msg) {
    // Check if anyone is currently writing to this file
    if (is_file_locked(msg->filename)) {
        msg->error_code = ERR_INVALID_OPERATION;
        strcpy(msg->data, "ERROR: Cannot undo - another user is currently writing to this file");
        send_message(client_sock, msg);
        return;
    }
    
    char content[MAX_BUFFER_SIZE];
    if (get_undo_content(msg->filename, content) < 0) {
        msg->error_code = ERR_INVALID_OPERATION;
        strcpy(msg->data, "No undo history available");
    } else {
        write_file_content(msg->filename, content);
        msg->error_code = ERR_SUCCESS;
        strcpy(msg->data, "Undo successful!");
    }
    send_message(client_sock, msg);
}

void handle_revert(int client_sock, Message* msg) {
    // Use the proper write_file_content function to revert the file
    if (write_file_content(msg->filename, msg->data) < 0) {
        msg->error_code = ERR_INTERNAL_ERROR;
        strcpy(msg->data, "Failed to revert file content");
        send_message(client_sock, msg);
        return;
    }
    
    msg->error_code = ERR_SUCCESS;
    strcpy(msg->data, "File reverted successfully");
    send_message(client_sock, msg);
    
    log_message("SS", "File reverted: %s", msg->filename);
}

void handle_rename(int client_sock, Message* msg) {
    // Get old and new file paths
    char old_path[MAX_PATH_LENGTH];
    char new_path[MAX_PATH_LENGTH];
    char new_name[MAX_FILENAME_LENGTH];
    
    get_file_path(msg->filename, old_path);
    strncpy(new_name, msg->data, MAX_FILENAME_LENGTH - 1);
    new_name[MAX_FILENAME_LENGTH - 1] = '\0';
    get_file_path(new_name, new_path);
    
    // Check if old file exists
    if (access(old_path, F_OK) != 0) {
        msg->error_code = ERR_FILE_NOT_FOUND;
        strcpy(msg->data, "File not found");
        send_message(client_sock, msg);
        return;
    }
    
    // Check if new file already exists
    if (access(new_path, F_OK) == 0) {
        msg->error_code = ERR_FILE_EXISTS;
        strcpy(msg->data, "A file with the new name already exists");
        send_message(client_sock, msg);
        return;
    }
    
    // Rename the file
    if (rename(old_path, new_path) != 0) {
        msg->error_code = ERR_INTERNAL_ERROR;
        strcpy(msg->data, "Failed to rename file");
        send_message(client_sock, msg);
        log_message("SS", "Failed to rename %s to %s: %s", old_path, new_path, strerror(errno));
        return;
    }
    
    // Update undo stack filenames
    pthread_mutex_lock(&undo_mutex);
    for (int i = 0; i < num_undo_stacks; i++) {
        if (strcmp(file_undo_stacks[i].filename, msg->filename) == 0) {
            strncpy(file_undo_stacks[i].filename, new_name, MAX_FILENAME_LENGTH - 1);
            log_message("SS", "Updated undo stack filename from %s to %s", msg->filename, new_name);
            break;
        }
    }
    pthread_mutex_unlock(&undo_mutex);
    
    msg->error_code = ERR_SUCCESS;
    strcpy(msg->data, "File renamed successfully on storage server");
    send_message(client_sock, msg);
    
    log_message("SS", "File renamed: %s -> %s", msg->filename, new_name);
}

void handle_replicate(int client_sock, Message* msg) {
    // Replicate file - this is called on backup SS to sync a file
    // The message contains the filename and data to replicate
    char filepath[512];
    snprintf(filepath, sizeof(filepath), "%s/%s", storage_dir, msg->filename);
    
    // Ensure parent directories exist
    char* last_slash = strrchr(filepath, '/');
    if (last_slash && last_slash != filepath) {
        *last_slash = '\0';
        char mkdir_cmd[600];
        snprintf(mkdir_cmd, sizeof(mkdir_cmd), "mkdir -p \"%s\"", filepath);
        system(mkdir_cmd);
        *last_slash = '/';
    }
    
    // Write the actual content to backup
    FILE* fp = fopen(filepath, "w");  // Overwrite with new content
    if (fp) {
        if (msg->data[0] != '\0') {
            // Convert escape sequences (like \n) to actual characters before writing
            char converted_content[MAX_BUFFER_SIZE];
            convert_escape_sequences(msg->data, converted_content, sizeof(converted_content));
            fputs(converted_content, fp);
        }
        fclose(fp);
        log_message("SS", "Replication: File %s synced to backup (%zu bytes)", 
                   msg->filename, strlen(msg->data));
    } else {
        log_message("SS", "Replication FAILED for %s: %s", msg->filename, strerror(errno));
    }
    
    // Note: No response sent for async replication to avoid blocking
    (void)client_sock;  // Suppress unused warning
}

// Heartbeat thread - sends periodic updates to Name Server
void* send_heartbeats(void* arg) {
    (void)arg;
    
    while (1) {
        sleep(15);  // Send heartbeat every 15 seconds (well within 30s timeout)
        
        int nm_sock = connect_to_server(nm_ip, nm_port);
        if (nm_sock >= 0) {
            Message heartbeat_msg = {0};
            heartbeat_msg.operation = OP_SS_REGISTER;  // Re-register as heartbeat
            strcpy(heartbeat_msg.ip, "127.0.0.1");
            heartbeat_msg.port = client_port;
            heartbeat_msg.client_port = client_port;
            
            send_message(nm_sock, &heartbeat_msg);
            // Don't wait for response (async heartbeat)
            close(nm_sock);
        }
    }
    
    return NULL;
}

void* handle_client(void* arg) {
    int client_sock = *(int*)arg;
    free(arg);
    Message msg;
    
    while (1) {
        if (receive_message(client_sock, &msg) <= 0) break;
        
        switch (msg.operation) {
            case OP_CREATE: handle_create(client_sock, &msg); break;
            case OP_DELETE: handle_delete(client_sock, &msg); break;
            case OP_READ: handle_read(client_sock, &msg); break;
            case OP_WRITE: handle_write(client_sock, &msg); break;
            case OP_STREAM: handle_stream(client_sock, &msg); break;
            case OP_UNDO: handle_undo(client_sock, &msg); break;
            case OP_REVERT: handle_revert(client_sock, &msg); break;
            case OP_RENAME: handle_rename(client_sock, &msg); break;
            case OP_REPLICATE: handle_replicate(client_sock, &msg); break;
        }
    }
    close(client_sock);
    return NULL;
}

int main(int argc, char* argv[]) {
    if (argc != 4) {
        printf("Usage: %s <nm_ip> <nm_port> <client_port>\n", argv[0]);
        return 1;
    }
    
    strncpy(nm_ip, argv[1], INET_ADDRSTRLEN - 1);
    nm_port = atoi(argv[2]);
    client_port = atoi(argv[3]);
    
    // Initialize logging system
    init_logging("SS");
    
    // Create unique storage directory based on port
    snprintf(storage_dir, sizeof(storage_dir), "%s_%d", STORAGE_DIR_PREFIX, client_port);
    
    ensure_storage_dir();
    
    log_operation(LOG_INFO, "SS", "0.0.0.0", client_port, "SYSTEM", "STARTING", 
                  "Storage Server initializing");
    
    // Register with Name Server
    int nm_sock = connect_to_server(nm_ip, nm_port);
    if (nm_sock < 0) {
        log_operation(LOG_ERROR, "SS", nm_ip, nm_port, "SYSTEM", "REGISTRATION", 
                      "Failed to connect to Name Server");
        return 1;
    }
    
    Message reg_msg = {0};
    reg_msg.operation = OP_SS_REGISTER;
    strcpy(reg_msg.ip, "127.0.0.1");
    reg_msg.port = client_port;  // Fixed: use client_port for NM to connect back
    reg_msg.client_port = client_port;
    
    send_message(nm_sock, &reg_msg);
    receive_message(nm_sock, &reg_msg);
    
    if (reg_msg.error_code == ERR_SUCCESS) {
        strncpy(ss_id, reg_msg.data, sizeof(ss_id) - 1);
        log_operation(LOG_SUCCESS, "SS", nm_ip, nm_port, "SYSTEM", "REGISTRATION", 
                      reg_msg.data);
    } else {
        log_operation(LOG_ERROR, "SS", nm_ip, nm_port, "SYSTEM", "REGISTRATION", 
                      reg_msg.data);
        close(nm_sock);
        return 1;
    }
    
    close(nm_sock);
    
    // Start heartbeat thread
    pthread_t heartbeat_thread;
    if (pthread_create(&heartbeat_thread, NULL, send_heartbeats, NULL) != 0) {
        log_message("SS", "Failed to create heartbeat thread");
        return 1;
    }
    pthread_detach(heartbeat_thread);
    // Heartbeat thread started (logging disabled to reduce log spam)
    
    // Start client server
    int server_sock = create_socket();
    if (server_sock < 0 || bind_socket(server_sock, client_port) < 0) {
        return 1;
    }
    
    // Increase backlog to handle more concurrent connections
    if (listen(server_sock, 1024) < 0) {
        perror("Listen failed");
        return 1;
    }
    
    log_message("SS", "Storage Server started on port %d", client_port);
    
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
    
    close(server_sock);
    close(nm_sock);
    return 0;
}
