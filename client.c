#include "common.h"
#include <termios.h>
#include <ctype.h>
#include <unistd.h>

char username[MAX_USERNAME_LENGTH];
char nm_ip[INET_ADDRSTRLEN];
int nm_port;
int nm_sock = -1;

// Command history
#define MAX_HISTORY 25
#define MAX_CMD_LEN 512
char command_history[MAX_HISTORY][MAX_CMD_LEN];
int history_count = 0;
int history_index = 0;

// Terminal state
struct termios orig_termios;
int is_terminal = 0;  // Global flag for terminal detection

void disable_raw_mode() {
    tcsetattr(STDIN_FILENO, TCSANOW, &orig_termios);
}

void enable_raw_mode() {
    tcgetattr(STDIN_FILENO, &orig_termios);
    atexit(disable_raw_mode);
    
    struct termios raw = orig_termios;
    raw.c_lflag &= ~(ECHO | ICANON);
    raw.c_cc[VMIN] = 1;
    raw.c_cc[VTIME] = 0;
    
    tcsetattr(STDIN_FILENO, TCSAFLUSH, &raw);
}

void add_to_history(const char* cmd) {
    if (strlen(cmd) == 0) return;
    
    // Don't add duplicate of last command
    if (history_count > 0 && strcmp(command_history[(history_count - 1) % MAX_HISTORY], cmd) == 0) {
        return;
    }
    
    strncpy(command_history[history_count % MAX_HISTORY], cmd, MAX_CMD_LEN - 1);
    command_history[history_count % MAX_HISTORY][MAX_CMD_LEN - 1] = '\0';
    history_count++;
}

int read_line_with_history(char* buffer, int max_len) {
    int pos = 0;
    int current_history = history_count;
    char temp_buffer[MAX_CMD_LEN] = {0};
    
    buffer[0] = '\0';
    
    while (1) {
        char c;
        if (read(STDIN_FILENO, &c, 1) != 1) continue;
        
        if (c == '\n') {
            // Enter key
            buffer[pos] = '\0';
            printf("\n");
            return pos;
        }
        else if (c == 127 || c == 8) {
            // Backspace
            if (pos > 0) {
                pos--;
                buffer[pos] = '\0';
                printf("\b \b");
                fflush(stdout);
            }
        }
        else if (c == 27) {
            // Escape sequence
            char seq[2];
            if (read(STDIN_FILENO, &seq[0], 1) != 1) continue;
            if (read(STDIN_FILENO, &seq[1], 1) != 1) continue;
            
            if (seq[0] == '[') {
                if (seq[1] == 'A') {
                    // Up arrow
                    if (current_history > 0) {
                        if (current_history == history_count) {
                            // Save current input
                            strncpy(temp_buffer, buffer, MAX_CMD_LEN - 1);
                        }
                        
                        current_history--;
                        
                        // Clear current line
                        while (pos > 0) {
                            printf("\b \b");
                            pos--;
                        }
                        
                        // Get the correct history index
                        int hist_idx;
                        if (history_count <= MAX_HISTORY) {
                            hist_idx = current_history;
                        } else {
                            hist_idx = current_history % MAX_HISTORY;
                        }
                        
                        // Copy from history
                        strncpy(buffer, command_history[hist_idx], max_len - 1);
                        buffer[max_len - 1] = '\0';
                        pos = strlen(buffer);
                        printf("%s", buffer);
                        fflush(stdout);
                    }
                }
                else if (seq[1] == 'B') {
                    // Down arrow
                    if (current_history < history_count) {
                        current_history++;
                        
                        // Clear current line
                        while (pos > 0) {
                            printf("\b \b");
                            pos--;
                        }
                        
                        if (current_history == history_count) {
                            // Restore saved input
                            strncpy(buffer, temp_buffer, max_len - 1);
                            buffer[max_len - 1] = '\0';
                        } else {
                            // Get the correct history index
                            int hist_idx;
                            if (history_count <= MAX_HISTORY) {
                                hist_idx = current_history;
                            } else {
                                hist_idx = current_history % MAX_HISTORY;
                            }
                            
                            // Copy from history
                            strncpy(buffer, command_history[hist_idx], max_len - 1);
                            buffer[max_len - 1] = '\0';
                        }
                        pos = strlen(buffer);
                        printf("%s", buffer);
                        fflush(stdout);
                    }
                }
            }
        }
        else if (isprint(c)) {
            // Regular character
            if (pos < max_len - 1) {
                buffer[pos++] = c;
                buffer[pos] = '\0';
                printf("%c", c);
                fflush(stdout);
            }
        }
    }
}

void print_prompt() {
    printf("\n%s> ", username);
    fflush(stdout);
}

int send_to_nm(Message* msg) {
    strncpy(msg->username, username, MAX_USERNAME_LENGTH - 1);
    strcpy(msg->ip, "127.0.0.1");
    msg->port = getpid();
    
    if (send_message(nm_sock, msg) <= 0) {
        printf("ERROR: Failed to send message to Name Server\n");
        return -1;
    }
    
    if (receive_message(nm_sock, msg) <= 0) {
        printf("ERROR: Failed to receive response from Name Server\n");
        return -1;
    }
    
    return 0;
}

void handle_view(char* args) {
    Message msg = {0};
    msg.operation = OP_VIEW;
    msg.flags = 0;
    
    // Parse flags - check for -a and -l anywhere in args
    char* ptr = args;
    while (*ptr) {
        if (*ptr == '-') {
            ptr++;
            while (*ptr && *ptr != ' ' && *ptr != '\t') {
                if (*ptr == 'a') msg.flags |= 1;
                if (*ptr == 'l') msg.flags |= 2;
                ptr++;
            }
        } else {
            ptr++;
        }
    }
    
    if (send_to_nm(&msg) < 0) return;
    
    if (msg.error_code == ERR_SUCCESS) {
        printf("%s", msg.data);
    } else {
        printf("ERROR: %s\n", msg.data);
    }
}

void handle_read(char* filename) {
    Message msg = {0};
    msg.operation = OP_READ;
    strncpy(msg.filename, filename, MAX_FILENAME_LENGTH - 1);
    
    if (send_to_nm(&msg) < 0) return;
    
    if (msg.error_code != ERR_SUCCESS) {
        printf("ERROR: %s\n", msg.data);
        return;
    }
    
    // Connect to storage server
    int ss_sock = connect_to_server(msg.ip, msg.port);
    if (ss_sock < 0) {
        printf("ERROR: Failed to connect to storage server\n");
        return;
    }
    
    Message read_msg = {0};
    read_msg.operation = OP_READ;
    strncpy(read_msg.filename, filename, MAX_FILENAME_LENGTH - 1);
    
    send_message(ss_sock, &read_msg);
    receive_message(ss_sock, &read_msg);
    
    if (read_msg.error_code == ERR_SUCCESS) {
        printf("%s\n", read_msg.data);
    } else {
        printf("%s\n", read_msg.data);
    }
    
    close(ss_sock);
}

void handle_create(char* filename) {
    Message msg = {0};
    msg.operation = OP_CREATE;
    strncpy(msg.filename, filename, MAX_FILENAME_LENGTH - 1);
    
    if (send_to_nm(&msg) < 0) return;
    
    if (msg.error_code == ERR_SUCCESS) {
        printf("%s\n", msg.data);
    } else {
        printf("ERROR: %s\n", msg.data);
    }
}

void handle_write(char* filename, int sentence_num) {
    Message msg = {0};
    msg.operation = OP_WRITE;
    strncpy(msg.filename, filename, MAX_FILENAME_LENGTH - 1);
    msg.sentence_num = sentence_num;
    
    if (send_to_nm(&msg) < 0) return;
    
    if (msg.error_code != ERR_SUCCESS) {
        printf("ERROR: %s\n", msg.data);
        return;
    }
    
    // Connect to storage server
    int ss_sock = connect_to_server(msg.ip, msg.port);
    if (ss_sock < 0) {
        printf("ERROR: Failed to connect to storage server\n");
        return;
    }
    
    Message write_msg = {0};
    write_msg.operation = OP_WRITE;
    strncpy(write_msg.filename, filename, MAX_FILENAME_LENGTH - 1);
    strncpy(write_msg.username, username, MAX_USERNAME_LENGTH - 1);
    write_msg.sentence_num = sentence_num;
    
    send_message(ss_sock, &write_msg);
    receive_message(ss_sock, &write_msg);
    
    if (write_msg.error_code != ERR_SUCCESS) {
        printf("ERROR: %s\n", write_msg.data);
        close(ss_sock);
        return;
    }
    
    printf("Enter word updates (word_index content), type 'ETIRW' to finish:\n");
    
    char line[512];
    while (1) {
        printf("%s> ", username);
        fflush(stdout);
        
        int len;
        if (is_terminal) {
            len = read_line_with_history(line, sizeof(line));
            if (len < 0) break;
        } else {
            if (!fgets(line, sizeof(line), stdin)) break;
            line[strcspn(line, "\n")] = 0;
        }
        
        if (strcmp(line, "ETIRW") == 0) {
            write_msg.operation = OP_STOP;
            send_message(ss_sock, &write_msg);
            break;
        }
        
        int word_idx;
        char content[MAX_BUFFER_SIZE];
        if (sscanf(line, "%d %[^\n]", &word_idx, content) == 2) {
            Message update = {0};
            update.operation = OP_WRITE;
            update.word_index = word_idx;
            strncpy(update.data, content, MAX_BUFFER_SIZE - 1);
            send_message(ss_sock, &update);
        }
    }
    
    receive_message(ss_sock, &write_msg);
    printf("%s\n", write_msg.data);
    close(ss_sock);
    
    // Update Name Server with new metadata
    if (write_msg.error_code == ERR_SUCCESS) {
        Message update_msg = {0};
        update_msg.operation = OP_UPDATE_METADATA;
        strncpy(update_msg.filename, filename, MAX_FILENAME_LENGTH - 1);
        update_msg.word_count = write_msg.word_count;
        update_msg.char_count = write_msg.char_count;
        update_msg.sentence_count = write_msg.sentence_count;
        send_to_nm(&update_msg);
    }
}

void handle_delete(char* filename) {
    Message msg = {0};
    msg.operation = OP_DELETE;
    strncpy(msg.filename, filename, MAX_FILENAME_LENGTH - 1);
    
    if (send_to_nm(&msg) < 0) return;
    
    if (msg.error_code == ERR_SUCCESS) {
        printf("%s\n", msg.data);
    } else {
        printf("ERROR: %s\n", msg.data);
    }
}

void handle_info(char* filename) {
    Message msg = {0};
    msg.operation = OP_INFO;
    strncpy(msg.filename, filename, MAX_FILENAME_LENGTH - 1);
    
    if (send_to_nm(&msg) < 0) return;
    
    if (msg.error_code == ERR_SUCCESS) {
        printf("%s", msg.data);
    } else {
        printf("ERROR: %s\n", msg.data);
    }
}

void handle_stream(char* filename) {
    Message msg = {0};
    msg.operation = OP_STREAM;
    strncpy(msg.filename, filename, MAX_FILENAME_LENGTH - 1);
    
    if (send_to_nm(&msg) < 0) return;
    
    if (msg.error_code != ERR_SUCCESS) {
        printf("ERROR: %s\n", msg.data);
        return;
    }
    
    int ss_sock = connect_to_server(msg.ip, msg.port);
    if (ss_sock < 0) {
        printf("ERROR: Failed to connect to storage server\n");
        return;
    }
    
    Message stream_msg = {0};
    stream_msg.operation = OP_STREAM;
    strncpy(stream_msg.filename, filename, MAX_FILENAME_LENGTH - 1);
    
    send_message(ss_sock, &stream_msg);
    int recv_result = receive_message(ss_sock, &stream_msg);
    
    if (recv_result <= 0) {
        printf("ERROR: Connection to storage server lost\n");
        close(ss_sock);
        return;
    }
    
    if (stream_msg.error_code != ERR_SUCCESS) {
        printf("ERROR: %s\n", stream_msg.data);
        close(ss_sock);
        return;
    }
    
    int streaming_complete = 0;
    while (1) {
        recv_result = receive_message(ss_sock, &stream_msg);
        if (recv_result <= 0) {
            printf("\n\nERROR: Storage server went down mid-streaming. Connection lost.\n");
            close(ss_sock);
            return;
        }
        if (stream_msg.operation == OP_STOP) {
            streaming_complete = 1;
            break;
        }
        // Print newlines as-is, add space after words
        if (strcmp(stream_msg.data, "\n") == 0) {
            printf("\n");
        } else {
            printf("%s ", stream_msg.data);
        }
        fflush(stdout);
    }
    
    if (streaming_complete) {
        printf("\n");
    }
    close(ss_sock);
}

void handle_list() {
    Message msg = {0};
    msg.operation = OP_LIST_USERS;
    
    if (send_to_nm(&msg) < 0) return;
    
    if (msg.error_code == ERR_SUCCESS) {
        printf("%s", msg.data);
    } else {
        printf("ERROR: %s\n", msg.data);
    }
}

void handle_add_access(char* flag, char* filename, char* target_user) {
    Message msg = {0};
    msg.operation = OP_ADD_ACCESS;
    strncpy(msg.filename, filename, MAX_FILENAME_LENGTH - 1);
    strncpy(msg.data, target_user, MAX_BUFFER_SIZE - 1);
    msg.flags = (strcmp(flag, "-R") == 0) ? 1 : 2;
    
    if (send_to_nm(&msg) < 0) return;
    
    if (msg.error_code == ERR_SUCCESS) {
        printf("%s\n", msg.data);
    } else {
        printf("ERROR: %s\n", msg.data);
    }
}

void handle_rem_access(char* filename, char* target_user) {
    Message msg = {0};
    msg.operation = OP_REM_ACCESS;
    strncpy(msg.filename, filename, MAX_FILENAME_LENGTH - 1);
    strncpy(msg.data, target_user, MAX_BUFFER_SIZE - 1);
    
    if (send_to_nm(&msg) < 0) return;
    
    if (msg.error_code == ERR_SUCCESS) {
        printf("%s\n", msg.data);
    } else {
        printf("ERROR: %s\n", msg.data);
    }
}

void handle_exec(char* filename) {
    Message msg = {0};
    msg.operation = OP_EXEC;
    strncpy(msg.filename, filename, MAX_FILENAME_LENGTH - 1);
    
    if (send_to_nm(&msg) < 0) return;
    
    if (msg.error_code == ERR_SUCCESS) {
        printf("%s", msg.data);
    } else {
        printf("ERROR: %s\n", msg.data);
    }
}

void handle_undo(char* filename) {
    Message msg = {0};
    msg.operation = OP_UNDO;
    strncpy(msg.filename, filename, MAX_FILENAME_LENGTH - 1);
    
    if (send_to_nm(&msg) < 0) return;
    
    if (msg.error_code != ERR_SUCCESS) {
        printf("ERROR: %s\n", msg.data);
        return;
    }
    
    int ss_sock = connect_to_server(msg.ip, msg.port);
    if (ss_sock < 0) {
        printf("ERROR: Failed to connect to storage server\n");
        return;
    }
    
    Message undo_msg = {0};
    undo_msg.operation = OP_UNDO;
    strncpy(undo_msg.filename, filename, MAX_FILENAME_LENGTH - 1);
    
    send_message(ss_sock, &undo_msg);
    receive_message(ss_sock, &undo_msg);
    
    if (undo_msg.error_code == ERR_SUCCESS) {
        printf("%s\n", undo_msg.data);
    } else {
        printf("ERROR: %s\n", undo_msg.data);
    }
    
    close(ss_sock);
}

void handle_createfolder(char* foldername) {
    Message msg = {0};
    msg.operation = OP_CREATEFOLDER;
    strncpy(msg.filename, foldername, MAX_FILENAME_LENGTH - 1);
    
    if (send_to_nm(&msg) < 0) return;
    
    if (msg.error_code == ERR_SUCCESS) {
        printf("File created successfully!\n");
    } else {
        printf("%s\n", msg.data);
    }
}

void handle_move(char* filename, char* foldername) {
    Message msg = {0};
    msg.operation = OP_MOVE;
    strncpy(msg.filename, filename, MAX_FILENAME_LENGTH - 1);
    strncpy(msg.data, foldername, MAX_BUFFER_SIZE - 1);
    
    if (send_to_nm(&msg) < 0) return;
    
    if (msg.error_code == ERR_SUCCESS) {
        printf("File moved successfully!\n");
    } else {
        printf("ERROR: %s\n", msg.data);
    }
}

void handle_viewfolder(char* foldername) {
    Message msg = {0};
    msg.operation = OP_VIEWFOLDER;
    strncpy(msg.filename, foldername, MAX_FILENAME_LENGTH - 1);
    
    if (send_to_nm(&msg) < 0) return;
    
    if (msg.error_code == ERR_SUCCESS) {
        printf("%s\n", msg.data);
    } else {
        printf("ERROR: %s\n", msg.data);
    }
}

void handle_rename(char* oldname, char* newname) {
    Message msg = {0};
    msg.operation = OP_RENAME;
    strncpy(msg.filename, oldname, MAX_FILENAME_LENGTH - 1);
    strncpy(msg.data, newname, MAX_BUFFER_SIZE - 1);
    
    if (send_to_nm(&msg) < 0) return;
    
    if (msg.error_code == ERR_SUCCESS) {
        printf("File renamed successfully!\n");
    } else {
        printf("ERROR: %s\n", msg.data);
    }
}

void handle_renamefolder(char* oldname, char* newname) {
    Message msg = {0};
    msg.operation = OP_RENAMEFOLDER;
    strncpy(msg.filename, oldname, MAX_FILENAME_LENGTH - 1);
    strncpy(msg.data, newname, MAX_BUFFER_SIZE - 1);
    
    if (send_to_nm(&msg) < 0) return;
    
    if (msg.error_code == ERR_SUCCESS) {
        printf("Folder renamed successfully!\n");
    } else {
        printf("ERROR: %s\n", msg.data);
    }
}

void handle_checkpoint(char* filename, char* tag) {
    Message msg = {0};
    msg.operation = OP_CHECKPOINT;
    strncpy(msg.filename, filename, MAX_FILENAME_LENGTH - 1);
    
    // Auto-generate tag if not provided
    if (tag == NULL || tag[0] == '\0') {
        time_t now = time(NULL);
        struct tm* tm_info = localtime(&now);
        char auto_tag[64];
        strftime(auto_tag, sizeof(auto_tag), "auto_%Y%m%d_%H%M%S", tm_info);
        strncpy(msg.data, auto_tag, MAX_BUFFER_SIZE - 1);
    } else {
        strncpy(msg.data, tag, MAX_BUFFER_SIZE - 1);
    }
    
    if (send_to_nm(&msg) < 0) return;
    
    if (msg.error_code == ERR_SUCCESS) {
        printf("Checkpoint created successfully!\n");
    } else {
        printf("ERROR: %s\n", msg.data);
    }
}

void handle_viewcheckpoint(char* filename, char* tag) {
    Message msg = {0};
    msg.operation = OP_VIEWCHECKPOINT;
    strncpy(msg.filename, filename, MAX_FILENAME_LENGTH - 1);
    strncpy(msg.data, tag, MAX_BUFFER_SIZE - 1);
    
    if (send_to_nm(&msg) < 0) return;
    
    if (msg.error_code == ERR_SUCCESS) {
        printf("%s\n", msg.data);
    } else {
        printf("ERROR: %s\n", msg.data);
    }
}

void handle_revert(char* filename, char* tag) {
    Message msg = {0};
    msg.operation = OP_REVERT;
    strncpy(msg.filename, filename, MAX_FILENAME_LENGTH - 1);
    
    // If no tag provided, send empty string to revert to latest checkpoint
    if (tag == NULL || tag[0] == '\0') {
        msg.data[0] = '\0';  // Empty tag means latest checkpoint
    } else {
        strncpy(msg.data, tag, MAX_BUFFER_SIZE - 1);
    }
    
    if (send_to_nm(&msg) < 0) return;
    
    if (msg.error_code == ERR_SUCCESS) {
        printf("File deleted successfully!\n");
    } else {
        printf("%s\n", msg.data);
    }
}

void handle_listcheckpoints(char* filename) {
    Message msg = {0};
    msg.operation = OP_LISTCHECKPOINTS;
    strncpy(msg.filename, filename, MAX_FILENAME_LENGTH - 1);
    
    if (send_to_nm(&msg) < 0) return;
    
    if (msg.error_code == ERR_SUCCESS) {
        printf("%s\n", msg.data);
    } else {
        printf("ERROR: %s\n", msg.data);
    }
}

void handle_request_access(char* filename, char* access_type) {
    Message msg = {0};
    msg.operation = OP_REQUEST_ACCESS;
    strncpy(msg.filename, filename, MAX_FILENAME_LENGTH - 1);
    strncpy(msg.data, access_type, MAX_BUFFER_SIZE - 1);
    
    if (send_to_nm(&msg) < 0) return;
    
    if (msg.error_code == ERR_SUCCESS) {
        printf("Access request sent successfully!\n");
    } else {
        printf("ERROR: %s\n", msg.data);
    }
}

void handle_list_requests() {
    Message msg = {0};
    msg.operation = OP_LIST_REQUESTS;
    
    if (send_to_nm(&msg) < 0) return;
    
    if (msg.error_code == ERR_SUCCESS) {
        printf("%s\n", msg.data);
    } else {
        printf("ERROR: %s\n", msg.data);
    }
}

void handle_approve_access(char* request_id) {
    Message msg = {0};
    msg.operation = OP_APPROVE_ACCESS;
    strncpy(msg.data, request_id, MAX_BUFFER_SIZE - 1);
    
    if (send_to_nm(&msg) < 0) return;
    
    if (msg.error_code == ERR_SUCCESS) {
        printf("Access request approved!\n");
    } else {
        printf("ERROR: %s\n", msg.data);
    }
}

void handle_deny_access(char* request_id) {
    Message msg = {0};
    msg.operation = OP_DENY_ACCESS;
    strncpy(msg.data, request_id, MAX_BUFFER_SIZE - 1);
    
    if (send_to_nm(&msg) < 0) return;
    
    if (msg.error_code == ERR_SUCCESS) {
        printf("Access request denied!\n");
    } else {
        printf("ERROR: %s\n", msg.data);
    }
}



void process_command(char* input) {
    char cmd[64], arg1[256], arg2[256], arg3[256];
    int n = sscanf(input, "%s %s %s %s", cmd, arg1, arg2, arg3);
    
    if (n < 1) return;
    
    if (strcmp(cmd, "VIEW") == 0) {
        handle_view(input + 4);
    } else if (strcmp(cmd, "READ") == 0 && n >= 2) {
        handle_read(arg1);
    } else if (strcmp(cmd, "CREATE") == 0 && n >= 2) {
        handle_create(arg1);
    } else if (strcmp(cmd, "WRITE") == 0 && n >= 3) {
        handle_write(arg1, atoi(arg2));
    } else if (strcmp(cmd, "DELETE") == 0 && n >= 2) {
        handle_delete(arg1);
    } else if (strcmp(cmd, "INFO") == 0 && n >= 2) {
        handle_info(arg1);
    } else if (strcmp(cmd, "STREAM") == 0 && n >= 2) {
        handle_stream(arg1);
    } else if (strcmp(cmd, "LIST") == 0) {
        handle_list();
    } else if (strcmp(cmd, "ADDACCESS") == 0 && n >= 4) {
        handle_add_access(arg1, arg2, arg3);  // arg1=flag, arg2=filename, arg3=user
    } else if (strcmp(cmd, "REMACCESS") == 0 && n >= 3) {
        handle_rem_access(arg1, arg2);
    } else if (strcmp(cmd, "EXEC") == 0 && n >= 2) {
        handle_exec(arg1);
    } else if (strcmp(cmd, "UNDO") == 0 && n >= 2) {
        handle_undo(arg1);
    } else if (strcmp(cmd, "CREATEFOLDER") == 0 && n >= 2) {
        handle_createfolder(arg1);
    } else if (strcmp(cmd, "MOVE") == 0 && n >= 3) {
        handle_move(arg1, arg2);
    } else if (strcmp(cmd, "VIEWFOLDER") == 0 && n >= 2) {
        handle_viewfolder(arg1);
    } else if (strcmp(cmd, "RENAME") == 0 && n >= 3) {
        handle_rename(arg1, arg2);
    } else if (strcmp(cmd, "RENAMEFOLDER") == 0 && n >= 3) {
        handle_renamefolder(arg1, arg2);
    } else if (strcmp(cmd, "CHECKPOINT") == 0 && n >= 2) {
        handle_checkpoint(arg1, n >= 3 ? arg2 : NULL);
    } else if (strcmp(cmd, "VIEWCHECKPOINT") == 0 && n >= 3) {
        handle_viewcheckpoint(arg1, arg2);
    } else if (strcmp(cmd, "REVERT") == 0 && n >= 2) {
        handle_revert(arg1, n >= 3 ? arg2 : NULL);
    } else if (strcmp(cmd, "LISTCHECKPOINTS") == 0 && n >= 2) {
        handle_listcheckpoints(arg1);
    } else if (strcmp(cmd, "REQUESTACCESS") == 0 && n >= 3) {
        handle_request_access(arg1, arg2);
    } else if (strcmp(cmd, "LISTREQUESTS") == 0) {
        handle_list_requests();
    } else if (strcmp(cmd, "APPROVE") == 0 && n >= 2) {
        handle_approve_access(arg1);
    } else if (strcmp(cmd, "DENY") == 0 && n >= 2) {
        handle_deny_access(arg1);
    } else if (strcmp(cmd, "EXIT") == 0 || strcmp(cmd, "QUIT") == 0) {
        printf("Goodbye!\n");
        exit(0);
    } else {
        printf("ERROR: Invalid command\n");
        printf("Available commands:\n");
        printf("  VIEW [-a] [-l]\n");
        printf("  READ <filename>\n");
        printf("  CREATE <filename>\n");
        printf("  WRITE <filename> <sentence_num>\n");
        printf("  DELETE <filename>\n");
        printf("  INFO <filename>\n");
        printf("  STREAM <filename>\n");
        printf("  LIST\n");
        printf("  ADDACCESS -R|-W <filename> <username>\n");
        printf("  REMACCESS <filename> <username>\n");
        printf("  EXEC <filename>\n");
        printf("  UNDO <filename>\n");
        printf("  CREATEFOLDER <foldername>\n");
        printf("  MOVE <filename> <foldername>\n");
        printf("  VIEWFOLDER <foldername>\n");
        printf("  RENAME <oldname> <newname>\n");
        printf("  RENAMEFOLDER <oldname> <newname>\n");
        printf("  CHECKPOINT <filename> <tag>\n");
        printf("  VIEWCHECKPOINT <filename> <tag>\n");
        printf("  REVERT <filename> <tag>\n");
        printf("  LISTCHECKPOINTS <filename>\n");
        printf("  REQUESTACCESS <filename> <R|W>\n");
        printf("  LISTREQUESTS\n");
        printf("  APPROVE <request_id>\n");
        printf("  DENY <request_id>\n");
        printf("  EXIT\n");
    }
}

int main(int argc, char* argv[]) {
    if (argc != 3) {
        printf("Usage: %s <nm_ip> <nm_port>\n", argv[0]);
        return 1;
    }
    
    strncpy(nm_ip, argv[1], INET_ADDRSTRLEN - 1);
    nm_port = atoi(argv[2]);
    
    printf("Enter username: ");
    if (!fgets(username, sizeof(username), stdin)) {
        printf("Failed to read username\n");
        return 1;
    }
    username[strcspn(username, "\n")] = 0;
    
    nm_sock = connect_to_server(nm_ip, nm_port);
    if (nm_sock < 0) {
        printf("Failed to connect to Name Server\n");
        return 1;
    }
    
    Message reg_msg = {0};
    reg_msg.operation = OP_CLIENT_REGISTER;
    strncpy(reg_msg.username, username, MAX_USERNAME_LENGTH - 1);
    strcpy(reg_msg.ip, "127.0.0.1");
    reg_msg.port = getpid();
    
    send_message(nm_sock, &reg_msg);
    receive_message(nm_sock, &reg_msg);
    
    if (reg_msg.error_code != ERR_SUCCESS) {
        printf("Registration failed: %s\n", reg_msg.data);
        close(nm_sock);
        return 1;
    }
    
    printf("Connected to Docs++ as %s\n", username);
    printf("Type 'EXIT' to quit\n");
    
    // Only enable command history if input is from a terminal
    is_terminal = isatty(STDIN_FILENO);  // Set global flag
    if (is_terminal) {
        printf("Use ↑/↓ arrows to navigate command history\n");
        enable_raw_mode();
    }
    
    char input[512];
    while (1) {
        print_prompt();
        
        int len;
        if (is_terminal) {
            len = read_line_with_history(input, sizeof(input));
        } else {
            // Use fgets for piped/redirected input
            if (!fgets(input, sizeof(input), stdin)) break;
            input[strcspn(input, "\n")] = 0;
            len = strlen(input);
        }
        
        if (len < 0) break;
        
        if (strlen(input) > 0) {
            if (is_terminal) {
                add_to_history(input);
            }
            
            // Check for EXIT command
            if (strcasecmp(input, "EXIT") == 0) {
                printf("Goodbye!\n");
                break;
            }
            
            process_command(input);
        }
    }
    
    if (is_terminal) {
        disable_raw_mode();
    }
    close(nm_sock);
    return 0;
}
