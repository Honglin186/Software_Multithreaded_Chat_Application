#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include "tcp.c"

#define SERVER_PORT 12000
#define BUFFER_SIZE 1024
#define ADMIN_PORT 6666
#define CHAT_LOG "iChat.txt"

//shared by all threads
static TcpConnection conn;

static void send_to_server(const char *text)
{
    tcp_socket_write(&conn, text, false);
}

// 1 if this server message means our session is over
static int is_final_message(const char *msg)
{
    return strncmp(msg, "Disconnected. Bye!", 18) == 0 ||
           strncmp(msg, "You have been removed from the chat", 35) == 0;
}

//listener thread: appends every server message to iChat.txt
//watch live with: tail -f iChat.txt
static void *listener_thread(void *arg)
{
    (void)arg;
    FILE *log = fopen(CHAT_LOG, "a");
    if (log == NULL) {
        perror("fopen " CHAT_LOG);
        exit(EXIT_FAILURE);
    }

    char buffer[BUFFER_SIZE];

    while (1) {
        int rc = tcp_socket_read(&conn, buffer, BUFFER_SIZE);
        if (rc != 1) {
            printf("Connection to server closed.\n");
            break;
        }

        // Strip only a trailing newline: the token message has one in the middle
        size_t n = strlen(buffer);
        while (n > 0 && (buffer[n - 1] == '\n' || buffer[n - 1] == '\r')) {
            buffer[--n] = '\0';
        }

        //server checking we're still here
        if (strcmp(buffer, "ping$") == 0) {
            send_to_server("ret-ping$");
            continue;
        }

        fprintf(log, "%s\n", buffer);
        fflush(log);   //write now, so tail -f shows it immediately

        if (is_final_message(buffer)) {
            printf("%s\n", buffer);   //show in typing terminal too
            break;
        }
    }

    fclose(log);
    return NULL;
}

//sender thread: send each typed line to server
static void *sender_thread(void *arg)
{
    (void)arg;
    char line[BUFFER_SIZE];

    while (fgets(line, sizeof(line), stdin) != NULL) {
        line[strcspn(line, "\r\n")] = '\0';
        if (line[0] != '\0') {
            send_to_server(line);
        }
    }
    //Ctrl+D: leave properly so the server removes us straight away
    send_to_server("disconn$");
    return NULL;
}

//stop with error if thread cannot be created
static void create_thread(pthread_t *t, void *(*fn)(void *))
{
    int rc = pthread_create(t, NULL, fn, NULL);
    if (rc != 0) {
        fprintf(stderr, "pthread_create: %s\n", strerror(rc));
        exit(EXIT_FAILURE);
    }
}

int main(int argc, char *argv[])
{
    //Usage: ./chat_client [port] [server_ip]
    //if no port the OS picks any free port
    //port 6666: this client is the admin and may use kick$
    int port = (argc > 1) ? atoi(argv[1]) : 0;
    const char *server_ip = (argc > 2) ? argv[2] : "127.0.0.1";

    int sd = tcp_socket_connect(server_ip, SERVER_PORT, port);
    if (sd < 0) {
        fprintf(stderr, "Could not connect to server at %s:%d\n", server_ip, SERVER_PORT);
        return 1;
    }
    if (tcp_connection_init(&conn, sd, NULL) < 0) {
        fprintf(stderr, "Could not set up the connection\n");
        close(sd);
        return 1;
    }

    //ask OS which local port we got
    struct sockaddr_in my_addr;
    socklen_t len = sizeof(my_addr);
    getsockname(sd, (struct sockaddr *)&my_addr, &len);
    int my_port = ntohs(my_addr.sin_port);

    printf("Client on port %d%s\n", my_port, my_port == ADMIN_PORT ? " (admin)" : "");
    printf("Chat appears in %s (run: tail -f %s). Start with  conn$ YourName\n", CHAT_LOG, CHAT_LOG);

    pthread_t listener, sender;
    create_thread(&listener, listener_thread);
    create_thread(&sender, sender_thread);

    pthread_detach(sender);  
    pthread_join(listener, NULL);

    tcp_connection_destroy(&conn);
    return 0;
}