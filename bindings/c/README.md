# Fonn C client

A small C99 client for the Fonn engine. It speaks the same newline-delimited
JSON protocol as every other frontend and has no runtime dependencies beyond
the vendored cJSON (MIT).

```bash
cmake -S bindings/c -B bindings/c/build
cmake --build bindings/c/build
./bindings/c/build/fonn-c-example /tmp/fonn.sock
```

The client is single-threaded: do not issue requests from multiple threads at
once. `fonn_watch` blocks, so request login/home/etc. before you start watching.

## API

```c
fonn_client *client = fonn_connect(endpoint, token, err, sizeof(err));
fonn_hello(client, "my-ui", err, sizeof(err));

char *status = fonn_request(client, "session.status", "{}", err, sizeof(err));
free(status);

fonn_qr_login(client, on_qr, userdata, err, sizeof(err));
fonn_watch(client, on_event, userdata, err, sizeof(err));
fonn_close(client);
```

- Endpoints: `/path/to/engine.sock`, `unix:///path`, `tcp://127.0.0.1:8765`.
- `fonn_request` returns an allocated JSON string (free it) or NULL with `err`.
- `fonn_watch` passes the raw event JSON to the callback for the duration of the
  call; copy it if you need to keep it.
- On Windows only `tcp://` endpoints are supported by this client.

cJSON is vendored in `vendor/cJSON` and is MIT licensed; see its `LICENSE`.
