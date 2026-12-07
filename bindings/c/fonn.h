#ifndef FONN_H
#define FONN_H

#include <stddef.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct fonn_client fonn_client;

/** Called for every engine event. The JSON string is owned by the client and
 *  is only valid for the duration of the callback. */
typedef void (*fonn_event_cb)(const char *event_json, void *userdata);

/** Called with the QR URL during QR login. */
typedef void (*fonn_qr_cb)(const char *url, void *userdata);

/**
 * Connect to a Fonn engine.
 *
 * endpoint examples:
 *   /run/user/1000/fonn/engine.sock
 *   unix:///run/user/1000/fonn/engine.sock
 *   tcp://127.0.0.1:8765
 *
 * token is forwarded in the hello request and may be NULL.
 * Returns NULL on failure and fills err.
 */
fonn_client *fonn_connect(const char *endpoint, const char *token, char *err, size_t errlen);

void fonn_close(fonn_client *client);

/** Perform the hello/protocol handshake. Returns 0 on success. */
int fonn_hello(fonn_client *client, const char *client_name, char *err, size_t errlen);

/**
 * Send one request and wait for its response.
 *
 * params_json must be a JSON object string (or NULL/"" for {}).
 * Returns the result as an allocated JSON string; call free() on it.
 * Returns NULL on protocol or transport failure and fills err.
 */
char *fonn_request(fonn_client *client, const char *method, const char *params_json,
                   char *err, size_t errlen);

/**
 * Stream events until the connection closes. Blocks.
 * Returns 0 on clean close, -1 on failure.
 */
int fonn_watch(fonn_client *client, fonn_event_cb callback, void *userdata,
               char *err, size_t errlen);

/**
 * Start QR login and poll until it completes.
 * Returns 0 on success, 1 when cancelled/expired, -1 on failure.
 */
int fonn_qr_login(fonn_client *client, fonn_qr_cb on_url, void *userdata,
                  char *err, size_t errlen);

#ifdef __cplusplus
}
#endif

#endif
