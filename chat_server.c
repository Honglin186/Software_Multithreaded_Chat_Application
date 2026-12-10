#include <stdio.h>
#include <stdlib.h>
#include "udp.h"
#include <pthread.h>
#include <ctype.h>
#include <time.h>
#include <sys/random.h>
#include <errno.h>

#define HISTORY_SIZE 15
#define INACTIVE_TIME 300
#define PING_TIMEOUT 10
#define TOKEN_BYTES 32
#define TOKEN_LEN 64
#define STATE_FILE "accounts.txt"



typedef struct MutedClient {
    unsigned long id;
    struct MutedClient *next;
} MutedClient;

typedef struct HistoryEntry{
    unsigned long sender_id;
    char text[BUFFER_SIZE];
} HistoryEntry;

typedef struct Account {
    unsigned long id;
    char name[BUFFER_SIZE];
    char token[65];
    int online;
    MutedClient *muted_clients;
    HistoryEntry history[HISTORY_SIZE];
    int history_next;
    int history_count;

    struct Account *next;
} Account;

typedef struct Client {
    struct sockaddr_in address;

    Account *account;

    time_t last_active_time;
    time_t ping_sent_time;
    int waiting_ping;

    struct Client *activity_next;
    
    struct Client *left;
    struct Client *right;
    int height;
} Client;

typedef struct Request {
    struct sockaddr_in sender;
    char text[BUFFER_SIZE];
    int sd;
    unsigned long broadcast_ticket;
    struct Request *older;
} Request;

typedef struct HistoryBackup{
    Account *account;
    int slot;
    int old_count;
    HistoryEntry old_entry;
} HistoryBackup;


#include "avl_tree.c"
#include "tcp.c"


Client *clients = NULL;
Client *active_clients = NULL;
Client *waiting_clients = NULL;
Account *accounts = NULL;

char history[HISTORY_SIZE][BUFFER_SIZE];
int history_next = 0;
int history_count = 0;

unsigned long next_client_id = 0;

pthread_rwlock_t clients_lock = PTHREAD_RWLOCK_INITIALIZER;
pthread_rwlock_t history_lock = PTHREAD_RWLOCK_INITIALIZER;
pthread_mutex_t broadcast_lock = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t broadcast_turn = PTHREAD_COND_INITIALIZER;
unsigned long serving_ticket = 0;
Request *pending_requests = NULL;
pthread_mutex_t request_lock = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t request_changed = PTHREAD_COND_INITIALIZER;


void reply_client(Request *cr, char *message){
    udp_socket_write(cr->sd, &cr->sender, message, strlen(message) + 1);
}

time_t current_time(void){
    struct timespec ts;
    if(clock_gettime(CLOCK_MONOTONIC, &ts) != 0){
        perror("clock_gettime");
        exit(EXIT_FAILURE);
    }
    return ts.tv_sec;
}

time_t last_activity_time(Client *c){
    if(c->waiting_ping){
        return c->ping_sent_time;
    }
    return c->last_active_time;
}

Client *find_client(struct sockaddr_in *address){
    Client *root = clients;
    while(root != NULL){
        int order = compare_address(address, &root->address);
        if(order == 0){
            return root;
        }
        if(order < 0){
            root = root->left;
        }
        else{
            root = root->right;
        }
    }
    return NULL;
}

Client *find_client_by_name(Client *root, const char *name){
    if(root == NULL){
        return NULL;
    }
    if(strcmp(root->account->name, name) == 0){
        return root;
    }

    Client *found = find_client_by_name(root->left, name);
    if(found != NULL){
        return found;
    }
    return find_client_by_name(root->right, name);
}

Account *find_account_by_name(char *name){
    Account *a = accounts;
    while(a != NULL){
        if(strcmp(a->name, name) == 0){
            return a;
        }
        a = a->next;
    }
    return NULL;
}

int check_if_muted(MutedClient *m, unsigned long sender_id){
    while(m != NULL){
        if (m->id == sender_id){
            return 1;
        }
        m = m->next;
    }
    return 0;
}

void insert_activity(Client **head, Client *target){
    Client *c = *head;
    Client *previous = NULL;

    while(c != NULL && last_activity_time(c) <= last_activity_time(target)){
        previous = c;
        c = c->activity_next;
    }
    target->activity_next = c;

    if(previous == NULL){
        *head = target;
    }
    else{
        previous->activity_next = target;
    }
}

void remove_activity(Client **head, Client *target){
    Client *c = *head;
    Client *previous = NULL;

    while(c != NULL){
        if(c == target){
            if(previous == NULL){
                *head = c->activity_next;
            }
            else{
                previous->activity_next = c->activity_next;
            }

            c->activity_next = NULL;
            return;
        }
        previous = c;
        c = c->activity_next;
    }
}

void remove_client(Client *target){
    if(target == NULL || find_client(&target->address) != target){
        return;
    }

    separate_client_node(&clients, target);
    if(target->waiting_ping == 1){
        remove_activity(&waiting_clients, target);
    }
    else{
        remove_activity(&active_clients, target);
    }

    target->account->online = 0;
    free(target);
}

void add_history(char *message){
    pthread_rwlock_wrlock(&history_lock);

    snprintf(history[history_next], BUFFER_SIZE, "%s", message);
    history_next = (history_next + 1) % HISTORY_SIZE;
    if(history_count < HISTORY_SIZE){
        history_count++;
    }

    pthread_rwlock_unlock(&history_lock);
}

void record_activity(Request *cr){
    pthread_rwlock_wrlock(&clients_lock);
    Client *c = find_client(&cr->sender);

    if(c == NULL){
        pthread_rwlock_unlock(&clients_lock);
        return;
    }
    
    if(c->waiting_ping == 1){
        c->last_active_time = current_time();
    }
    else{
        remove_activity(&active_clients, c);
        c->last_active_time = current_time();
        insert_activity(&active_clients, c);
    }
    pthread_rwlock_unlock(&clients_lock);
}

void refresh_activity(Request *cr){
    pthread_rwlock_wrlock(&clients_lock);

    Client *c = find_client(&cr->sender);
    if(c == NULL || c->waiting_ping == 0){
        pthread_rwlock_unlock(&clients_lock);
        return;
    }

    remove_activity(&waiting_clients, c);
    c->last_active_time = current_time();
    c->waiting_ping = 0;
    c->ping_sent_time = 0;
    insert_activity(&active_clients, c);

    pthread_rwlock_unlock(&clients_lock);
}

int valid_username(char name[]){
    if (strchr(name,' ') != NULL || strchr(name,'$') != NULL || name[0] == '\0' || strchr(name,'\t') != NULL){
        return 0;
    }
    return 1;
}

int get_token(char token[TOKEN_LEN + 1]){

    unsigned char bytes[TOKEN_BYTES];
    const char hex[] = "0123456789abcdef";

    if(getentropy(bytes, sizeof(bytes)) != 0){
        return -1;
    }

    for(int i = 0; i < TOKEN_BYTES; i++){
        token[2 * i] = hex[bytes[i] >> 4];
        token[2 * i + 1] = hex[bytes[i] & 0x0F];
    }

    token[TOKEN_LEN] = '\0';

    return 0;
}

void add_account_history(Account *recipient, unsigned long sender_id, const char *message) {
    int p = recipient->history_next;
    HistoryEntry *entry = &recipient->history[p];
    entry->sender_id = sender_id;
    snprintf(entry->text, sizeof entry->text, "%s", message);
    recipient->history_next = (p + 1) % HISTORY_SIZE;
    if (recipient->history_count < HISTORY_SIZE) {
        recipient->history_count++;
    }
}

void send_account_history(Request *cr, Account *account) {
    int p = (account->history_next + HISTORY_SIZE - account->history_count) % HISTORY_SIZE;
    for (int i = 0; i < account->history_count; i++) {
        HistoryEntry *entry = &account->history[p];
        if (!check_if_muted(account->muted_clients, entry->sender_id)) {
            reply_client(cr, entry->text);
        }
        p = (p + 1) % HISTORY_SIZE;
    }
}

void say_clients(Client *root, int sd, char *message, const Account *sender){
    if(root == NULL){
        return;
    }

    say_clients(root->left, sd, message, sender);
    if(sender == NULL || check_if_muted(root->account->muted_clients, sender->id) == 0){
        udp_socket_write(sd, &root->address, message, strlen(message) + 1);
    }
    say_clients(root->right, sd, message, sender);
}

int has_earlier_request(Request *cr){
    Request *p = cr->older;
    while(p != NULL){
        if(compare_address(&p->sender, &cr->sender) == 0){
            return 1;
        }
        p = p->older;
    }
    return 0;
}

void finish_request(Request *cr){
    pthread_mutex_lock(&request_lock);

    Request **slot = &pending_requests;
    while(*slot != cr){
        assert(*slot != NULL);
        slot = &(*slot)->older;
    }
    *slot = cr->older;

    pthread_cond_broadcast(&request_changed);
    pthread_mutex_unlock(&request_lock);
    free(cr);
}

int save_accounts(void){
    char temp[] = STATE_FILE ".XXXXXX";
    int fd = mkstemp(temp);
    if(fd == -1){
        return -1;
    }

    FILE *file = fdopen(fd, "w");
    if(file == NULL){
        close(fd);
        unlink(temp);
        return -1;
    }

    Account *a = accounts;
    while(a != NULL){
        fprintf(file, "A %lu %s %s\n", a->id, a->name, a->token);
        MutedClient *m = a->muted_clients;
        while(m != NULL){
            fprintf(file, "M %lu\n", m->id);
            m = m->next;
        }
        int p = (a->history_next + HISTORY_SIZE - a->history_count) % HISTORY_SIZE;
        for(int i = 0; i < a->history_count; i++){
            HistoryEntry *entry = &a->history[p];
            fprintf(file, "H %lu %s", entry->sender_id, entry->text);
            p = (p + 1) % HISTORY_SIZE;
        }
        a = a->next;
    }
    fputs("END\n", file);

    int failed = ferror(file);
    if(fclose(file) != 0){
        failed = 1;
    }
    if(!failed && rename(temp, STATE_FILE) == 0){
        return 0;
    }
    unlink(temp);
    return -1;
}

int load_accounts(void){
    FILE *file = fopen(STATE_FILE, "r");
    if(file == NULL){
        if(errno == ENOENT){
            return 0;
        }
        return -1;
    }

    char line[BUFFER_SIZE + TOKEN_LEN + 64];
    Account *a = NULL;
    int complete = 0;

    while(fgets(line, sizeof(line), file) != NULL){
        if(strcmp(line, "END\n") == 0){
            complete = 1;
            break;
        }
        if(strchr(line, '\n') == NULL || line[1] != ' ' || !isdigit((unsigned char) line[2])){
            break;
        }

        char *rest;
        unsigned long id = strtoul(line + 2, &rest, 10);

        if(line[0] == 'A' && *rest == ' '){
            char *name = rest + 1;
            char *token = strchr(name, ' ');
            if(token == NULL){
                break;
            }

            *token = '\0';
            token++;
            token[strcspn(token, "\n")] = '\0';

            a = calloc(1, sizeof(*a));
            if(a == NULL){
                break;
            }

            a->id = id;
            strcpy(a->name, name);
            strcpy(a->token, token);
            a->next = accounts;
            accounts = a;

            if(id >= next_client_id){
                next_client_id = id + 1;
            }
        }
        else if(line[0] == 'M' && a != NULL && strcmp(rest, "\n") == 0){
            MutedClient *m = malloc(sizeof(*m));
            if(m == NULL){
                break;
            }

            m->id = id;
            m->next = a->muted_clients;
            a->muted_clients = m;
        }
        else if(line[0] == 'H' && a != NULL && *rest == ' '){
            add_account_history(a, id, rest + 1);
        }
        else{
            break;
        }
    }

    if(fclose(file) != 0){
        return -1;
    }
    if(complete){
        return 0;
    }
    else{
        return -1;
    }
}


void connect_client(void *arg){
    char message[BUFFER_SIZE];
    Request *cr = (Request *) arg;

    pthread_rwlock_wrlock(&clients_lock);
    if(find_client(&cr->sender) != NULL){
        pthread_rwlock_unlock(&clients_lock);
        reply_client(cr, "You are already connected.");
        return;
    }
    if(find_account_by_name(cr->text) != NULL){
        pthread_rwlock_unlock(&clients_lock);
        reply_client(cr, "Username already exists.");
        return;
    }
    if(valid_username(cr->text) != 1){
        pthread_rwlock_unlock(&clients_lock);
        reply_client(cr, "Invalid username.");
        return;
    }

    char token[TOKEN_LEN+1];
    if(get_token(token) != 0){
        pthread_rwlock_unlock(&clients_lock);
        reply_client(cr, "Token generation failed.");
        return;
    }
    Client *c = calloc(1, sizeof(*c));
    Account *account = calloc(1, sizeof(*account));
    if(c == NULL || account == NULL){
        pthread_rwlock_unlock(&clients_lock);
        free(c);
        free(account);
        perror("calloc");
        return;
    }

    c->account = account;
    account->id = next_client_id;
    next_client_id ++;
    account->muted_clients = NULL;
    strcpy(account->token, token);
    account->online = 1;
    c->address = cr->sender;
    strcpy(account->name, cr->text);

    c->last_active_time = current_time();
    c->ping_sent_time = 0;
    c->waiting_ping = 0;
    c->activity_next = NULL;
    insert_activity(&active_clients, c);

    insert_client_node(&clients, c);
    account->next = accounts;
    accounts = account;
    if(save_accounts() != 0){
        remove_client(c);
        accounts = account->next;
        next_client_id = account->id;
        free(account);

        pthread_rwlock_unlock(&clients_lock);
        reply_client(cr, "Could not save account.");
        return;
    }

    snprintf(message, sizeof message, "Token: %s\nHi %s, you have successfully connected to the chat\n", account->token, account->name);
    reply_client(cr, message);
    reply_client(cr, "This is chat history.");

    pthread_rwlock_rdlock(&history_lock);
    if(history_count < HISTORY_SIZE){
        for(int i=0; i<history_count; i++){
            reply_client(cr,history[i]);
        }
    }
    else{
        int position = history_next;
        for(int i=0; i< HISTORY_SIZE; i++){
            reply_client(cr,history[position]);
            position = (position + 1) % HISTORY_SIZE;
        }
    }
    pthread_rwlock_unlock(&history_lock);
    pthread_rwlock_unlock(&clients_lock);
}

void reconnect_client(void *arg){
    Request *cr = (Request *) arg;
    char target_account[BUFFER_SIZE];
    char *p = strchr(cr->text, ' ');

    pthread_rwlock_wrlock(&clients_lock);
    Client *test = find_client(&cr->sender);
    if(test != NULL){
        pthread_rwlock_unlock(&clients_lock);
        reply_client(cr, "You are already connected.");
        return;
    }
    if(p == NULL){
        pthread_rwlock_unlock(&clients_lock);
        reply_client(cr, "Invalid command.");
        return;
    }
    
    size_t len_c = p - cr->text;
    char *start_point_r = p + 1;
    while(isspace((unsigned char)*start_point_r)){
        start_point_r++;
    }
    memcpy(target_account, cr->text, len_c);
    target_account[len_c] = '\0';

    Account *a_target = find_account_by_name(target_account);
    if(a_target == NULL){
        pthread_rwlock_unlock(&clients_lock);
        reply_client(cr,"No account finded.");
        return;
    }
    else if(strcmp(a_target->token,start_point_r) != 0){
        pthread_rwlock_unlock(&clients_lock);
        reply_client(cr,"Invalid access.");
        return;
    }
    else if(a_target->online == 1){
        pthread_rwlock_unlock(&clients_lock);
        reply_client(cr, "Account is already online.");
        return;
}
    
    Client *c = calloc(1, sizeof(*c));
    if(c == NULL){
        pthread_rwlock_unlock(&clients_lock);
        perror("calloc");
        return;
    }

    a_target->online = 1;
    c->account = a_target;
    c->address = cr->sender;
    c->last_active_time = current_time();
    c->ping_sent_time = 0;
    c->waiting_ping = 0;
    c->activity_next = NULL;
    insert_activity(&active_clients, c);
    insert_client_node(&clients, c);
    
    reply_client(cr,"You are successfully reconnected.");
    send_account_history(cr, a_target);
    pthread_rwlock_unlock(&clients_lock);
}

void say_client(void *arg){
    Request *cr = (Request *) arg;

    pthread_rwlock_wrlock(&clients_lock);
    Client *c = find_client(&cr->sender);

    if(c == NULL){
        pthread_rwlock_unlock(&clients_lock);
        reply_client(cr, "You are not connected.");
        return;
    }
    else if(cr->text[0] == '\0'){
        pthread_rwlock_unlock(&clients_lock);
        reply_client(cr, "Message cannot be empty.");
        return;
    }
    else{
        char message[BUFFER_SIZE];
        int length = snprintf(message, sizeof(message), "%s: %s\n", c->account->name, cr->text);
        if(length < 0){
            pthread_rwlock_unlock(&clients_lock);
            reply_client(cr, "Can not generate message.");
            return;
        }
        else if(length >= sizeof(message)){
            pthread_rwlock_unlock(&clients_lock);
            reply_client(cr, "Message too long.");
            return;
        }

        
        size_t account_count = 0;
        for(Account *a = accounts; a != NULL; a = a->next){
        account_count++;
        }
        HistoryBackup *backups = calloc(account_count, sizeof(*backups));
        if(backups == NULL){
            pthread_rwlock_unlock(&clients_lock);
            reply_client(cr, "Could not save message.");
            return;
        }
        size_t changed = 0;
        Account *a = accounts;
        while(a != NULL){
            if(check_if_muted(a->muted_clients, c->account->id)){
                a = a->next;
                continue;
            }
            HistoryBackup *backup = &backups[changed];
            backup->account = a;
            backup->slot = a->history_next;
            backup->old_count = a->history_count;
            backup->old_entry = a->history[backup->slot];
            add_account_history(a, c->account->id, message);
            changed++;
            a = a->next;
        }

        if(save_accounts() != 0){
            for(size_t i = 0; i < changed; i++){
                HistoryBackup *backup = &backups[i];
                Account *a = backup->account;
                a->history[backup->slot] = backup->old_entry;
                a->history_next = backup->slot;
                a->history_count = backup->old_count;
            }
            free(backups);
            pthread_rwlock_unlock(&clients_lock);
            reply_client(cr, "Could not save message.");
            return;
        }
        free(backups);
        add_history(message);
        say_clients(clients, cr->sd, message, c->account);
    }

    pthread_rwlock_unlock(&clients_lock);
}

void sayto_client(void *arg){
    Request *cr = (Request *) arg;

    pthread_rwlock_wrlock(&clients_lock);
    char target_client[BUFFER_SIZE], message[BUFFER_SIZE];
    char *p = strchr(cr->text, ' ');
    Client *c_sender = find_client(&cr->sender);

    if(c_sender == NULL){
        pthread_rwlock_unlock(&clients_lock);
        reply_client(cr, "You are not connected.");
        return;
    }
    if(p == NULL){
        pthread_rwlock_unlock(&clients_lock);
        reply_client(cr, "Invalid sayto command.");
        return;
    }
    else{
        size_t len_c = p - cr->text;
        char *start_point_r = p + 1;
        while(isspace((unsigned char)*start_point_r)){
            start_point_r++;
        }
        memcpy(target_client, cr->text, len_c);
        target_client[len_c] = '\0';

        Account *target_c = find_account_by_name(target_client);
        if(target_c == NULL){
            pthread_rwlock_unlock(&clients_lock);
            reply_client(cr, "Client not found.");
            return;
        }
        if(*start_point_r == '\0'){
            pthread_rwlock_unlock(&clients_lock);
            reply_client(cr, "Message cannot be empty.");
            return;
        }
        if(check_if_muted(target_c->muted_clients, c_sender->account->id)){
            pthread_rwlock_unlock(&clients_lock);
            return;
        }
        int length = snprintf(message, sizeof(message), "%s: %s\n", c_sender->account->name, start_point_r);  
        if(length < 0){
            pthread_rwlock_unlock(&clients_lock);
            reply_client(cr, "Can not generate message.");
            return;
        }
        else if(length >= sizeof(message)){
            pthread_rwlock_unlock(&clients_lock);
            reply_client(cr, "Message too long.");
            return;
        }

        int old_next = target_c->history_next;
        int old_count = target_c->history_count;
        HistoryEntry old_entry = target_c->history[old_next];
        add_account_history(target_c, c_sender->account->id, message);
        if(save_accounts() != 0){
            target_c->history[old_next] = old_entry;
            target_c->history_next = old_next;
            target_c->history_count = old_count;
            pthread_rwlock_unlock(&clients_lock);
            reply_client(cr, "Could not save message.");
            return;
        }
        if (target_c->online){
            Client *c_target = find_client_by_name(clients, target_client);
            if (c_target != NULL){
                udp_socket_write(cr->sd, &c_target->address, message, strlen(message) + 1);
            }
        }
    }
    pthread_rwlock_unlock(&clients_lock);
}

void disconn_client(void *arg){
    Request *cr = (Request *) arg;

    pthread_rwlock_wrlock(&clients_lock);
    Client *c = find_client(&cr->sender);
    if(c == NULL){
        pthread_rwlock_unlock(&clients_lock);
        return;
    }
    remove_client(c);
    pthread_rwlock_unlock(&clients_lock);

    reply_client(cr, "Disconnected. Bye!");
}

void rename_client(void *arg){
    Request *cr = (Request *) arg;
    char message[BUFFER_SIZE];

    pthread_rwlock_wrlock(&clients_lock);
    Client *c = find_client(&cr->sender);
    if(c == NULL){
        pthread_rwlock_unlock(&clients_lock);
        reply_client(cr, "You are not connected.");
        return;
    }
    if(valid_username(cr->text) != 1){
        pthread_rwlock_unlock(&clients_lock);
        reply_client(cr, "Invalid username.");
        return;
    }

    Account *target = find_account_by_name(cr->text);
    if(target != NULL && target != c->account){
        pthread_rwlock_unlock(&clients_lock);
        reply_client(cr, "Username already exists.");
        return;
    }
    char old_name[sizeof(c->account->name)];
    strcpy(old_name, c->account->name);
    strcpy(c->account->name, cr->text);

    if(save_accounts() != 0){
        strcpy(c->account->name, old_name);
        pthread_rwlock_unlock(&clients_lock);
        reply_client(cr, "Could not save username.");
        return;
    }
    pthread_rwlock_unlock(&clients_lock);

    snprintf(message, sizeof(message), "You are now known as %s.\n", cr->text);
    reply_client(cr,message);
}

void mute_client(void *arg){
    Request *cr = (Request *) arg;

    pthread_rwlock_wrlock(&clients_lock);
    Client *sender = find_client(&cr->sender);
    Client *target = find_client_by_name(clients, cr->text);
    if(sender == NULL || target == NULL){
        pthread_rwlock_unlock(&clients_lock);
        reply_client(cr, "Client not found.");
        return;
    }
    if(check_if_muted(sender->account->muted_clients, target->account->id)){
        pthread_rwlock_unlock(&clients_lock);
        return;
    }
    MutedClient *m = calloc(1, sizeof(*m));
    if(m == NULL){
        pthread_rwlock_unlock(&clients_lock);
        perror("calloc");
        return;
    }
    m->id = target->account->id;
    m->next = sender->account->muted_clients;
    sender->account->muted_clients = m;
    if(save_accounts() != 0){
        sender->account->muted_clients = m->next;
        free(m);
        pthread_rwlock_unlock(&clients_lock);
        reply_client(cr, "Could not save mute list.");
        return;
    }
    pthread_rwlock_unlock(&clients_lock);

}

void unmute_client(void *arg){
    Request *cr = (Request *) arg;

    pthread_rwlock_wrlock(&clients_lock);
    Client *sender = find_client(&cr->sender);
    Client *target = find_client_by_name(clients, cr->text);
    if(sender == NULL || target == NULL){
        pthread_rwlock_unlock(&clients_lock);
        reply_client(cr, "Client not found.");
        return;
    }
    MutedClient *m = sender->account->muted_clients;
    MutedClient *previous_m = NULL;

    while(m != NULL){
        if(m->id == target->account->id){
            if (previous_m == NULL){
                sender->account->muted_clients = m->next;
            }
            else{
                previous_m->next = m->next;
            }
            if(save_accounts() != 0){
                if(previous_m == NULL){
                    sender->account->muted_clients = m;
                }
                else{
                    previous_m->next = m;
                }
                pthread_rwlock_unlock(&clients_lock);
                reply_client(cr, "Could not save mute list.");
                return;
            }
            free(m);
            break;
        }
        previous_m = m;
        m = m->next;
    }
    pthread_rwlock_unlock(&clients_lock);
}

void kick_client(void *arg){
    Request *cr = (Request *) arg;
    if(ntohs(cr->sender.sin_port) != 6666){
        reply_client(cr, "No Permission.");
        return;
    }

    pthread_rwlock_wrlock(&clients_lock);
    Client *sender = find_client(&cr->sender);
    if(sender == NULL){
        pthread_rwlock_unlock(&clients_lock);
        reply_client(cr, "You are not connected.");
        return;
    }
    Client *target = find_client_by_name(clients, cr->text);
    if(target == NULL){
        pthread_rwlock_unlock(&clients_lock);
        reply_client(cr, "Client not found.");
        return;
    }
    char message_to_target[BUFFER_SIZE], broadcast_message[BUFFER_SIZE];
    snprintf(message_to_target, sizeof(message_to_target), "You have been removed from the chat.\n");
    snprintf(broadcast_message, sizeof(broadcast_message), "%s has been removed from the chat.\n", target->account->name);

    udp_socket_write(cr->sd, &target->address ,message_to_target, strlen(message_to_target) + 1);
    remove_client(target);
    say_clients(clients, cr->sd, broadcast_message, NULL);
    pthread_rwlock_unlock(&clients_lock);
}



void *ping_thread(void *arg){
    int sd = *(int *)arg;

    while(1){
        pthread_rwlock_wrlock(&clients_lock);

        time_t now = current_time();
        while(waiting_clients != NULL && now - waiting_clients->ping_sent_time >= PING_TIMEOUT){
            Client *c = waiting_clients;
            printf("%s has timed out.\n", c->account->name);
            remove_client(c);
        }

        while(active_clients != NULL && now - active_clients->last_active_time >= INACTIVE_TIME){
            Client *c = active_clients;

            remove_activity(&active_clients, c);
            c->waiting_ping = 1;
            c->ping_sent_time = current_time();
            insert_activity(&waiting_clients, c);

            char message[] = "ping$";
            udp_socket_write(sd, &c->address, message, sizeof(message));
        }

        pthread_rwlock_unlock(&clients_lock);
        sleep(1);
    }
    return NULL;
}



void *worker_thread(void *arg){
    Request *cr = (Request *) arg;

    pthread_mutex_lock(&request_lock);
    while(has_earlier_request(cr)){
        pthread_cond_wait(&request_changed, &request_lock);
    }
    pthread_mutex_unlock(&request_lock);

    char client_command[BUFFER_SIZE], client_request[BUFFER_SIZE];
    char *p = strchr(cr->text, '$');

    if(p != NULL){
        size_t len_c = p - cr->text;
        char *start_point_r = p + 1;
        char *end_point = cr->text + strlen(cr->text);
        while(*start_point_r == ' ' || *start_point_r == '\t'){
            start_point_r++;
        }
        while(end_point > cr->text && end_point[-1] == ' '){
            end_point--;
        }
        *end_point = '\0';
        memcpy(client_command, cr->text, len_c);
        client_command[len_c] = '\0';

        memcpy(client_request, start_point_r, strlen(start_point_r) + 1);
    }
    else{
        finish_request(cr);
        return NULL;
    }

    if (strcmp(client_command, "conn") == 0){
        strcpy(cr->text, client_request);
        connect_client(cr);
    }
    else if(strcmp(client_command, "say") == 0){
        strcpy(cr->text, client_request);
        pthread_mutex_lock(&broadcast_lock);

    // wait until it is this request's turn
        while(cr->broadcast_ticket != serving_ticket){
            pthread_cond_wait(&broadcast_turn, &broadcast_lock);
        }

        say_client(cr);
        serving_ticket++;
        pthread_cond_broadcast(&broadcast_turn);
        pthread_mutex_unlock(&broadcast_lock);
    }
    else if(strcmp(client_command, "sayto") == 0){
        strcpy(cr->text, client_request);
        sayto_client(cr);
    }
    else if(strcmp(client_command, "disconn") == 0){
        strcpy(cr->text, client_request);
        disconn_client(cr);
    }
    else if(strcmp(client_command, "mute") == 0){
        strcpy(cr->text, client_request);
        mute_client(cr);
    }
    else if(strcmp(client_command, "unmute") == 0){
        strcpy(cr->text, client_request);
        unmute_client(cr);
    }
    else if(strcmp(client_command, "rename") == 0){
        strcpy(cr->text, client_request);
        rename_client(cr);
    }
    else if(strcmp(client_command, "kick") == 0){
        strcpy(cr->text, client_request);
        kick_client(cr);
    }
    else if(strcmp(client_command, "reconn") == 0){
        strcpy(cr->text, client_request);
        reconnect_client(cr);
    }
    else{
        reply_client(cr,"Unknown Command.");
    }


    finish_request(cr);
    return NULL;
}

void *listener_thread(void *arg){
    int sd = *(int *)arg;
    unsigned long next_ticket = 0;
    printf("Listener thread started on port %d\n", SERVER_PORT);
    while (1) {
        // Storage for request and response messages

        // Demo code (remove later)
        printf("Server is listening on port %d\n", SERVER_PORT);

        // Variable to store incoming client's IP address and port
    
        // This function reads incoming client request from
        // the socket at sd.
        // (See details of the function in udp.h)
        Request *client_requests = malloc(sizeof *client_requests);
        if (client_requests == NULL) {
            perror("malloc");
            return NULL;
        }
        client_requests->sd = sd;
        int rc = udp_socket_read(sd, &client_requests->sender, client_requests->text, sizeof client_requests->text - 1);
        if (rc <= 0){
            free(client_requests);
            continue;
        }
        client_requests->text[rc] = '\0';

        client_requests->text[strcspn(client_requests->text, "\r\n")] = '\0';
        if(strcmp(client_requests->text, "ret-ping$") == 0){
            refresh_activity(client_requests);
            free(client_requests);
            continue;
        }
        record_activity(client_requests);
        
        // check whether this is a broadcast request
        int is_broadcast = strncmp(client_requests->text, "say$", 4) == 0;
        // assign a ticket
        if(is_broadcast){
            client_requests->broadcast_ticket = next_ticket;
        }

        pthread_mutex_lock(&request_lock);
        client_requests->older = pending_requests;
        pending_requests = client_requests;
        pthread_mutex_unlock(&request_lock);

        pthread_t worker;
        rc = pthread_create(&worker, NULL, worker_thread, client_requests);
        if(rc != 0){
            fprintf(stderr, "pthread_create: %s\n", strerror(rc));
            finish_request(client_requests);
            continue;
        }
        if(is_broadcast == 1){
            next_ticket++;
        }
        pthread_detach(worker);
    }
    return NULL;
}



int main(int argc, char *argv[]){
    int sd = udp_socket_open(SERVER_PORT);
    assert(sd > -1);

    if(load_accounts() != 0){
        fprintf(stderr, "Could not load %s.\n", STATE_FILE);
        return EXIT_FAILURE;
    }

    pthread_t listener;
    pthread_t ping;

    int rc = pthread_create(&listener, NULL, listener_thread, &sd);
    if(rc != 0){
        fprintf(stderr, "Listener thread: %s\n", strerror(rc));
        close(sd);
        return EXIT_FAILURE;
    }

    rc = pthread_create(&ping, NULL, ping_thread, &sd);
    if(rc != 0){
        fprintf(stderr, "Ping thread: %s\n", strerror(rc));
        return EXIT_FAILURE;
    }
    pthread_join(listener, NULL);
    pthread_join(ping,NULL);

    close(sd);
    return 0;
}