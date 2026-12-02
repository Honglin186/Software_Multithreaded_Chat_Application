# UDP Chat Application

A multithreaded client-server chat application written in C using UDP sockets and POSIX threads.

## 1. Build and Run

Ensure `chat_server.c`, `chat_client.c` and `udp.h` are in the same directory. After applying the pending server fixes, compile using:

```bash
gcc -Wall -Wextra -pthread chat_server.c -o chat_server
gcc -Wall -Wextra -pthread chat_client.c -o chat_client
```

Start the server in one terminal:

```bash
./chat_server
```

Start the client in another terminal:

```bash
./chat_client
```

The default server address is `127.0.0.1:12000`. Multiple clients on the same machine require different local ports.

## 2. Implemented Server Features

| Command / Feature | Description |
| --- | --- |
| `conn$ Alice` | Connect to the chat. |
| `say$ Hello` | Broadcast a message. |
| `sayto$ Alice Hello` | Send a private message. |
| `rename$ Bob` | Change username. |
| `mute$ Alice` | Mute a user's public messages. |
| `unmute$ Alice` | Unmute a user. |
| `kick$ Alice` | Remove a user (admin port 6666). |
| `disconn$` | Disconnect from the chat. |
| Chat history | Store the latest 15 public messages. |
| Inactivity detection | Detect and remove unresponsive clients. |

## 3. Implementation Overview

- **UDP communication:** A listener thread receives requests and creates a worker thread to parse each command and call the corresponding handler.
- **Client management:** A linked list stores client addresses, usernames and IDs. Connection, disconnection and renaming modify this list.
- **Messaging:** Public messages are sent to connected clients, while private messages are sent to the client matching the target username.
- **Mute and unmute:** Each client maintains a linked list of muted user IDs. Broadcast messages are filtered against this list.
- **Administrator control:** Kick requests are accepted from source port 6666. The target client is removed and the remaining clients are notified.
- **Chat history:** A circular buffer stores the latest 15 public messages and provides them to newly connected clients.
- **Inactivity detection:** Two time-ordered linked lists track active clients and clients awaiting a ping response. A background thread sends `ping$` after 300 seconds of inactivity and removes clients that do not reply with `ret-ping$` within 10 seconds.
- **Thread synchronisation:** A read-write lock protects client lists, and a mutex is intended to protect the shared chat history.

## 4. Development Status

The server contains handlers for the features above, but the reviewed snapshot requires bug fixes and integration testing. The available client is a basic connection demo; interactive commands and automatic ping replies have not yet been verified.


## 5. Remaining Client-Side Work

The remaining work is to implement the client-side application:

- Support multiple clients using different available UDP ports, with port 6666 reserved for the administrator.
- Support all server commands and display chat history and server notifications.
- Automatically respond to `ping$` with `ret-ping$`.
- Implement a user interface with separate input and chat display areas, or use `iChat.txt` and `tail -f` as an alternative.
- Perform integration testing with multiple clients and the server.



## Work distribution

| Team member | Contribution and responsibilities |
|---|---|
| Honglin | Implemented the threaded server and command handlers. Added public history, the activity lists, and the ping monitor in the development copy. Owns the remaining server fixes and integration. |
| Nicky | Assigned the interactive client, automatic ping replies, and team multi-client integration tests. |

History and inactivity are core assignment requirements. The team will choose a stretch feature after core client/server integration.