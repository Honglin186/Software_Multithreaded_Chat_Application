#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>
#include <netinet/in.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stddef.h>
#include <errno.h>
#include <pthread.h>
#include <string.h>

#define TCP_RX_SIZE 4096

typedef struct TcpConnection {
    int sd;
    struct sockaddr_in address;

    pthread_mutex_t send_lock;
    atomic_bool stopped;

    char rx[TCP_RX_SIZE];
    size_t p;
    size_t end;
} TcpConnection;



int tcp_socket_open(unsigned short port){
    int sd = socket(AF_INET, SOCK_STREAM, 0);
    if(sd < 0){
        return -1;
    }

    int reuse = 1;
    struct sockaddr_in address = {0};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_ANY);
    address.sin_port = htons(port);

    if(setsockopt(sd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof reuse) < 0 || bind(sd, (struct sockaddr *)&address, sizeof address) < 0 || listen(sd, SOMAXCONN) < 0){
        close(sd);
        return -1;
    }
    return sd;
}

int tcp_socket_connect(const char *ip, unsigned short port, unsigned short local_port){
    struct sockaddr_in address = {0};
    address.sin_family = AF_INET;
    address.sin_port = htons(port);
    if(inet_pton(AF_INET, ip, &address.sin_addr) != 1){
        return -1;
    }
    int sd = socket(AF_INET, SOCK_STREAM, 0);
    if(sd < 0){
        return -1;
    }
    struct sockaddr_in local = {0};
    local.sin_family = AF_INET;
    local.sin_addr.s_addr = htonl(INADDR_ANY);
    local.sin_port = htons(local_port);
    if((local_port != 0 && bind(sd, (struct sockaddr *)&local, sizeof local) < 0) || connect(sd, (struct sockaddr *)&address, sizeof address) < 0){
        close(sd);
        return -1;
    }
    return sd;
}

int tcp_connection_init(TcpConnection *c, int sd, const struct sockaddr_in *address){
    c->sd = sd;
    c->address = address ? *address : (struct sockaddr_in){0};
    c->p = c->end = 0;
    atomic_init(&c->stopped, false);

    int rc = pthread_mutex_init(&c->send_lock, NULL);
    if(rc != 0){
        return -1;
    }
    struct timeval timeout = { .tv_sec = 5, .tv_usec = 0 };
    if(setsockopt(sd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof timeout) < 0){
        pthread_mutex_destroy(&c->send_lock);
        return -1;
    }
    return 0;
}

int tcp_socket_read(TcpConnection *c, char *message, size_t size){
    size_t used = 0;
    while(!atomic_load(&c->stopped)){
        if(c->p == c->end){
            ssize_t n = recv(c->sd, c->rx, sizeof c->rx, 0);
            if(n < 0){
                if(errno == EINTR){
                    continue;
                }
                return -1;
            }
            if(n == 0){
                return used == 0 ? 0 : -1;
            }
            c->p = 0;
            c->end = (size_t)n;
        }

        char ch = c->rx[c->p++];
        if(ch == '\0'){
            message[used] = '\0';
            return 1;
        }
        if(used == size - 1){
            return -1;
        }
        message[used++] = ch;
    }

    return -1;
}

void tcp_connection_stop(TcpConnection *c){
    if (!atomic_exchange(&c->stopped, true)){
        shutdown(c->sd, SHUT_RDWR);
    }
}

void tcp_connection_destroy(TcpConnection *c){
    close(c->sd);
    pthread_mutex_destroy(&c->send_lock);
}

int tcp_socket_write(TcpConnection *c, const char *message, bool last){
    size_t length = strlen(message) + 1;
    size_t sent = 0;

    pthread_mutex_lock(&c->send_lock);

    if(atomic_load(&c->stopped)){
        pthread_mutex_unlock(&c->send_lock);
        return -1;
    }

    while(sent < length){
        ssize_t n = send(c->sd, message + sent, length - sent, 0);

        if(n < 0 && errno == EINTR){
            continue;
        }
        if(n <= 0){
            break;
        }
        sent += (size_t)n;
    }
    if (last || sent != length){
        tcp_connection_stop(c);
    }

    pthread_mutex_unlock(&c->send_lock);
    return sent == length ? 0 : -1;
}