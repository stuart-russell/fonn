#include "fonn.h"

#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "cJSON.h"

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>
typedef SOCKET socket_t;
#define FONN_INVALID INVALID_SOCKET
#define close_socket closesocket
#else
#include <netdb.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>
typedef int socket_t;
#define FONN_INVALID (-1)
#define close_socket close
#endif

struct fonn_event {
    char *line;
    struct fonn_event *next;
};

struct fonn_client {
    socket_t fd;
    long next_id;
    char *token;
    char rbuf[16384];
    size_t rlen;
    struct fonn_event *head;
    struct fonn_event *tail;
};

static void set_error(char *err, size_t errlen, const char *fmt, ...) {
    va_list args;
    if (err == NULL || errlen == 0) {
        return;
    }
    va_start(args, fmt);
    vsnprintf(err, errlen, fmt, args);
    va_end(args);
}

static char *duplicate_string(const char *value) {
    size_t length;
    char *copy;
    if (value == NULL) {
        return NULL;
    }
    length = strlen(value) + 1;
    copy = (char *)malloc(length);
    if (copy != NULL) {
        memcpy(copy, value, length);
    }
    return copy;
}

static int send_all(socket_t fd, const char *data, size_t length) {
    size_t sent = 0;
    while (sent < length) {
#ifdef _WIN32
        int written = send(fd, data + sent, (int)(length - sent), 0);
#else
        ssize_t written = send(fd, data + sent, length - sent, 0);
#endif
        if (written <= 0) {
            return -1;
        }
        sent += (size_t)written;
    }
    return 0;
}

static socket_t connect_tcp(const char *address, char *err, size_t errlen) {
    const char *colon = strrchr(address, ':');
    char host[256];
    const char *port;
    size_t host_length;
    struct addrinfo hints;
    struct addrinfo *result = NULL;
    struct addrinfo *entry;
    socket_t fd = FONN_INVALID;

    if (colon == NULL) {
        set_error(err, errlen, "tcp endpoint must be tcp://host:port");
        return FONN_INVALID;
    }
    host_length = (size_t)(colon - address);
    if (host_length == 0 || host_length >= sizeof(host)) {
        set_error(err, errlen, "tcp host is invalid");
        return FONN_INVALID;
    }
    memcpy(host, address, host_length);
    host[host_length] = '\0';
    port = colon + 1;

    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    if (getaddrinfo(host, port, &hints, &result) != 0) {
        set_error(err, errlen, "cannot resolve %s", address);
        return FONN_INVALID;
    }

    for (entry = result; entry != NULL; entry = entry->ai_next) {
        fd = socket(entry->ai_family, entry->ai_socktype, entry->ai_protocol);
        if (fd == FONN_INVALID) {
            continue;
        }
        if (connect(fd, entry->ai_addr, (int)entry->ai_addrlen) == 0) {
            break;
        }
        close_socket(fd);
        fd = FONN_INVALID;
    }
    freeaddrinfo(result);
    if (fd == FONN_INVALID) {
        set_error(err, errlen, "cannot connect to %s", address);
    }
    return fd;
}

#ifndef _WIN32
static socket_t connect_unix(const char *path, char *err, size_t errlen) {
    struct sockaddr_un address;
    socket_t fd;
    memset(&address, 0, sizeof(address));
    address.sun_family = AF_UNIX;
    if (strlen(path) >= sizeof(address.sun_path)) {
        set_error(err, errlen, "unix socket path is too long");
        return FONN_INVALID;
    }
    strcpy(address.sun_path, path);
    fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd == FONN_INVALID) {
        set_error(err, errlen, "cannot create socket");
        return FONN_INVALID;
    }
    if (connect(fd, (struct sockaddr *)&address, sizeof(address)) != 0) {
        close_socket(fd);
        set_error(err, errlen, "cannot connect to %s", path);
        return FONN_INVALID;
    }
    return fd;
}
#endif

fonn_client *fonn_connect(const char *endpoint, const char *token, char *err, size_t errlen) {
    fonn_client *client;
    socket_t fd = FONN_INVALID;

    if (endpoint == NULL) {
        set_error(err, errlen, "endpoint is required");
        return NULL;
    }

#ifdef _WIN32
    {
        WSADATA data;
        if (WSAStartup(MAKEWORD(2, 2), &data) != 0) {
            set_error(err, errlen, "WSAStartup failed");
            return NULL;
        }
    }
#endif

    if (strncmp(endpoint, "tcp://", 6) == 0) {
        fd = connect_tcp(endpoint + 6, err, errlen);
    } else if (strncmp(endpoint, "unix://", 7) == 0) {
#ifdef _WIN32
        set_error(err, errlen, "unix sockets are not supported on Windows; use tcp://");
#else
        fd = connect_unix(endpoint + 7, err, errlen);
#endif
    } else {
#ifdef _WIN32
        set_error(err, errlen, "use a tcp:// endpoint on Windows");
#else
        fd = connect_unix(endpoint, err, errlen);
#endif
    }

    if (fd == FONN_INVALID) {
#ifdef _WIN32
        WSACleanup();
#endif
        return NULL;
    }

    client = (fonn_client *)calloc(1, sizeof(*client));
    if (client == NULL) {
        close_socket(fd);
        set_error(err, errlen, "out of memory");
#ifdef _WIN32
        WSACleanup();
#endif
        return NULL;
    }
    client->fd = fd;
    client->next_id = 0;
    client->token = duplicate_string(token);
    return client;
}

void fonn_close(fonn_client *client) {
    struct fonn_event *event;
    if (client == NULL) {
        return;
    }
    event = client->head;
    while (event != NULL) {
        struct fonn_event *next = event->next;
        free(event->line);
        free(event);
        event = next;
    }
    free(client->token);
    if (client->fd != FONN_INVALID) {
        close_socket(client->fd);
    }
#ifdef _WIN32
    WSACleanup();
#endif
    free(client);
}

static void enqueue(fonn_client *client, char *line) {
    struct fonn_event *event = (struct fonn_event *)malloc(sizeof(*event));
    if (event == NULL) {
        free(line);
        return;
    }
    event->line = line;
    event->next = NULL;
    if (client->tail != NULL) {
        client->tail->next = event;
    } else {
        client->head = event;
    }
    client->tail = event;
}

static char *dequeue(fonn_client *client) {
    struct fonn_event *event = client->head;
    char *line;
    if (event == NULL) {
        return NULL;
    }
    client->head = event->next;
    if (client->head == NULL) {
        client->tail = NULL;
    }
    line = event->line;
    free(event);
    return line;
}

static char *read_line(fonn_client *client, char *err, size_t errlen) {
    for (;;) {
        char *newline = (char *)memchr(client->rbuf, '\n', client->rlen);
        if (newline != NULL) {
            size_t length = (size_t)(newline - client->rbuf);
            char *line = (char *)malloc(length + 1);
            if (line == NULL) {
                set_error(err, errlen, "out of memory");
                return NULL;
            }
            memcpy(line, client->rbuf, length);
            line[length] = '\0';
            if (length > 0 && line[length - 1] == '\r') {
                line[length - 1] = '\0';
            }
            memmove(client->rbuf, newline + 1, client->rlen - length - 1);
            client->rlen -= length + 1;
            return line;
        }
        if (client->rlen == sizeof(client->rbuf)) {
            set_error(err, errlen, "engine line is too long");
            return NULL;
        }
#ifdef _WIN32
        {
            int received = recv(client->fd, client->rbuf + client->rlen,
                                (int)(sizeof(client->rbuf) - client->rlen), 0);
#else
        {
            ssize_t received = recv(client->fd, client->rbuf + client->rlen,
                                    sizeof(client->rbuf) - client->rlen, 0);
#endif
            if (received <= 0) {
                set_error(err, errlen, "engine connection closed");
                return NULL;
            }
            client->rlen += (size_t)received;
        }
    }
}

char *fonn_request(fonn_client *client, const char *method, const char *params_json,
                   char *err, size_t errlen) {
    cJSON *root;
    cJSON *params;
    char *json;
    char *line;
    size_t length;
    long id;

    if (client == NULL || method == NULL) {
        set_error(err, errlen, "client and method are required");
        return NULL;
    }

    id = ++client->next_id;
    root = cJSON_CreateObject();
    if (root == NULL) {
        set_error(err, errlen, "out of memory");
        return NULL;
    }
    cJSON_AddNumberToObject(root, "id", (double)id);
    cJSON_AddStringToObject(root, "method", method);

    params = NULL;
    if (params_json != NULL && params_json[0] != '\0') {
        params = cJSON_Parse(params_json);
        if (params == NULL) {
            cJSON_Delete(root);
            set_error(err, errlen, "params_json is not valid JSON");
            return NULL;
        }
    }
    if (params == NULL) {
        params = cJSON_CreateObject();
    }
    cJSON_AddItemToObject(root, "params", params);

    json = cJSON_PrintUnformatted(root);
    cJSON_Delete(root);
    if (json == NULL) {
        set_error(err, errlen, "cannot encode request");
        return NULL;
    }
    length = strlen(json);
    line = (char *)malloc(length + 2);
    if (line == NULL) {
        free(json);
        set_error(err, errlen, "out of memory");
        return NULL;
    }
    memcpy(line, json, length);
    line[length] = '\n';
    line[length + 1] = '\0';
    free(json);

    if (send_all(client->fd, line, length + 1) != 0) {
        free(line);
        set_error(err, errlen, "cannot send request");
        return NULL;
    }
    free(line);

    for (;;) {
        char *response = read_line(client, err, errlen);
        cJSON *document;
        cJSON *response_id;
        if (response == NULL) {
            return NULL;
        }
        document = cJSON_Parse(response);
        if (document == NULL) {
            free(response);
            continue;
        }
        response_id = cJSON_GetObjectItemCaseSensitive(document, "id");
        if (response_id != NULL && cJSON_IsNumber(response_id) &&
            (long)response_id->valuedouble == id) {
            cJSON *error = cJSON_GetObjectItemCaseSensitive(document, "error");
            if (error != NULL) {
                cJSON *code = cJSON_GetObjectItemCaseSensitive(error, "code");
                cJSON *message = cJSON_GetObjectItemCaseSensitive(error, "message");
                set_error(err, errlen, "%s: %s",
                          cJSON_IsString(code) ? code->valuestring : "error",
                          cJSON_IsString(message) ? message->valuestring : "request failed");
                cJSON_Delete(document);
                free(response);
                return NULL;
            }
            {
                cJSON *result = cJSON_GetObjectItemCaseSensitive(document, "result");
                char *result_json = result != NULL ? cJSON_PrintUnformatted(result)
                                                   : duplicate_string("null");
                cJSON_Delete(document);
                free(response);
                if (result_json == NULL) {
                    set_error(err, errlen, "cannot encode result");
                }
                return result_json;
            }
        }
        if (response_id == NULL) {
            enqueue(client, response);
        } else {
            free(response);
        }
        cJSON_Delete(document);
    }
}

int fonn_hello(fonn_client *client, const char *client_name, char *err, size_t errlen) {
    cJSON *params;
    char *json;
    char *result;

    if (client == NULL) {
        set_error(err, errlen, "client is required");
        return -1;
    }
    params = cJSON_CreateObject();
    if (params == NULL) {
        set_error(err, errlen, "out of memory");
        return -1;
    }
    cJSON_AddStringToObject(params, "client", client_name != NULL ? client_name : "c");
    cJSON_AddNumberToObject(params, "protocol", 1);
    cJSON_AddItemToObject(params, "capabilities", cJSON_CreateArray());
    if (client->token != NULL) {
        cJSON_AddStringToObject(params, "token", client->token);
    }
    json = cJSON_PrintUnformatted(params);
    cJSON_Delete(params);
    if (json == NULL) {
        set_error(err, errlen, "cannot encode hello");
        return -1;
    }
    result = fonn_request(client, "hello", json, err, errlen);
    free(json);
    if (result == NULL) {
        return -1;
    }
    free(result);
    return 0;
}

static void sleep_ms(int milliseconds) {
#ifdef _WIN32
    Sleep((DWORD)milliseconds);
#else
    struct timespec duration;
    duration.tv_sec = milliseconds / 1000;
    duration.tv_nsec = (long)(milliseconds % 1000) * 1000000L;
    nanosleep(&duration, NULL);
#endif
}

int fonn_qr_login(fonn_client *client, fonn_qr_cb on_url, void *userdata,
                  char *err, size_t errlen) {
    char *started;
    cJSON *document;
    cJSON *url;
    cJSON *session;
    char *session_id;
    int outcome = -1;

    started = fonn_request(client, "auth.qr.start", "{}", err, errlen);
    if (started == NULL) {
        return -1;
    }
    document = cJSON_Parse(started);
    free(started);
    if (document == NULL) {
        set_error(err, errlen, "cannot parse QR response");
        return -1;
    }
    url = cJSON_GetObjectItemCaseSensitive(document, "qr_payload");
    session = cJSON_GetObjectItemCaseSensitive(document, "session_id");
    session_id = duplicate_string(cJSON_IsString(session) ? session->valuestring : NULL);
    if (on_url != NULL && cJSON_IsString(url)) {
        on_url(url->valuestring, userdata);
    }
    cJSON_Delete(document);
    if (session_id == NULL) {
        set_error(err, errlen, "QR response had no session_id");
        return -1;
    }

    for (;;) {
        cJSON *params = cJSON_CreateObject();
        char *params_json;
        char *polled;
        cJSON *result;
        cJSON_AddStringToObject(params, "session_id", session_id);
        params_json = cJSON_PrintUnformatted(params);
        cJSON_Delete(params);
        polled = fonn_request(client, "auth.qr.poll", params_json, err, errlen);
        free(params_json);
        if (polled == NULL) {
            break;
        }
        result = cJSON_Parse(polled);
        free(polled);
        if (result == NULL) {
            break;
        }
        if (cJSON_IsObject(result) &&
            cJSON_GetObjectItemCaseSensitive(result, "Success") != NULL) {
            cJSON_Delete(result);
            outcome = 0;
            break;
        }
        if (cJSON_IsString(result) &&
            (strcmp(result->valuestring, "Expired") == 0 ||
             strcmp(result->valuestring, "Cancelled") == 0)) {
            cJSON_Delete(result);
            outcome = 1;
            break;
        }
        cJSON_Delete(result);
        sleep_ms(2000);
    }

    free(session_id);
    return outcome;
}

int fonn_watch(fonn_client *client, fonn_event_cb callback, void *userdata,
               char *err, size_t errlen) {
    if (client == NULL || callback == NULL) {
        set_error(err, errlen, "client and callback are required");
        return -1;
    }
    for (;;) {
        char *queued = dequeue(client);
        char *line;
        cJSON *document;
        if (queued != NULL) {
            callback(queued, userdata);
            free(queued);
            continue;
        }
        line = read_line(client, err, errlen);
        if (line == NULL) {
            return -1;
        }
        document = cJSON_Parse(line);
        if (document == NULL) {
            free(line);
            continue;
        }
        if (cJSON_GetObjectItemCaseSensitive(document, "event") != NULL) {
            callback(line, userdata);
        }
        free(line);
        cJSON_Delete(document);
    }
}
