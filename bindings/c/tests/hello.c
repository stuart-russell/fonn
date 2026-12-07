#include "fonn.h"

#include <stdio.h>
#include <stdlib.h>

int main(int argc, char **argv) {
    char err[512];
    const char *endpoint = argc > 1 ? argv[1] : "/tmp/fonn.sock";
    const char *token = getenv("FONN_TOKEN");
    fonn_client *client = fonn_connect(endpoint, token, err, sizeof(err));
    char *pong;
    if (client == NULL) {
        fprintf(stderr, "connect: %s\n", err);
        return 1;
    }
    if (fonn_hello(client, "c-test", err, sizeof(err)) != 0) {
        fprintf(stderr, "hello: %s\n", err);
        fonn_close(client);
        return 1;
    }
    pong = fonn_request(client, "ping", "{}", err, sizeof(err));
    if (pong == NULL) {
        fprintf(stderr, "ping: %s\n", err);
        fonn_close(client);
        return 1;
    }
    printf("%s\n", pong);
    free(pong);
    fonn_close(client);
    return 0;
}
