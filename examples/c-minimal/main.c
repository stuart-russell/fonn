#include "fonn.h"

#include <stdio.h>
#include <stdlib.h>

#include "cJSON.h"

static void on_qr(const char *url, void *userdata) {
    (void)userdata;
    printf("Scan this URL with the Discord mobile app:\n%s\n\n", url);
    fflush(stdout);
}

static void on_event(const char *event_json, void *userdata) {
    (void)userdata;
    printf("%s\n", event_json);
    fflush(stdout);
}

int main(int argc, char **argv) {
    char err[512];
    const char *endpoint = argc > 1 ? argv[1] : "/tmp/fonn.sock";
    const char *token = getenv("FONN_TOKEN");
    fonn_client *client;
    char *status;
    cJSON *status_json;
    cJSON *active;
    int session_active = 0;

    client = fonn_connect(endpoint, token, err, sizeof(err));
    if (client == NULL) {
        fprintf(stderr, "connect: %s\n", err);
        return 1;
    }
    if (fonn_hello(client, "c-minimal", err, sizeof(err)) != 0) {
        fprintf(stderr, "hello: %s\n", err);
        fonn_close(client);
        return 1;
    }

    status = fonn_request(client, "session.status", "{}", err, sizeof(err));
    if (status == NULL) {
        fprintf(stderr, "status: %s\n", err);
        fonn_close(client);
        return 1;
    }
    printf("session: %s\n", status);
    status_json = cJSON_Parse(status);
    active = cJSON_GetObjectItemCaseSensitive(status_json, "active");
    session_active = cJSON_IsTrue(active);
    cJSON_Delete(status_json);
    free(status);

    if (!session_active) {
        if (fonn_qr_login(client, on_qr, NULL, err, sizeof(err)) != 0) {
            fprintf(stderr, "qr login: %s\n", err);
            fonn_close(client);
            return 1;
        }
    }

    if (fonn_watch(client, on_event, NULL, err, sizeof(err)) != 0) {
        fprintf(stderr, "watch: %s\n", err);
    }
    fonn_close(client);
    return 0;
}
