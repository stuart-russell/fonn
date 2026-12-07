# Fonn engine protocol

The engine speaks newline-delimited JSON over a Unix socket, a Windows named
pipe (planned) or loopback TCP. Each line is one JSON object.

## Handshake

```json
{"id":1,"method":"hello","params":{"client":"my-tui","protocol":1,"capabilities":["events"],"token":null}}
```

```json
{"id":1,"result":{"protocol":1,"server":"0.0.1","session_active":false,"capabilities":["core","events"]}}
```

If the engine was started with `--token`, the same token must be supplied in
`hello.params.token`.

## Requests

| Method | Parameters | Result |
|---|---|---|
| `ping` | — | `{"pong":true}` |
| `session.status` | — | `{"active":bool}` |
| `auth.login_password` | `username`, `password`, optional `captcha` | `SessionInfo` |
| `auth.qr.start` | — | `{session_id, qr_payload}` |
| `auth.qr.poll` | `session_id` | `"Pending"`, `{"Success":{token}}`, `"Cancelled"` or `"Expired"` |
| `auth.logout` | — | `{"ok":true}` |
| `home` | — | `{user, servers}` |
| `channels` | `guild_id` | `ChannelSummary[]` |
| `messages` | `channel_id` | `Message[]` |
| `message.send` | `channel_id`, `content` | `Message` |
| `friends` | — | `FriendSummary[]` |
| `presences` | — | `{user_id: Presence}` |
| `dm.list` | — | `DmSummary[]` |
| `dm.create` | `recipient_id` | `DmSummary` |
| `status.set` | `status` (`online`, `idle`, `dnd`, `offline`, `invisible`) | `{"ok":true}` |
| `voice.join` | `guild_id`, `channel_id` | `{"ok":true}` |
| `voice.leave` | `guild_id` | `{"ok":true}` |
| `voice.mute` | `muted` (bool) | `{"ok":true}` |
| `voice.deafen` | `deafened` (bool) | `{"ok":true}` |
| `voice.devices` | — | `{input, output, input_selected, output_selected}` |
| `voice.set_devices` | optional `input`, optional `output` (string or null) | `{"ok":true}` |
| `stream.sources` | — | `ShareSource[]` |
| `stream.start` | `source_id`, `width`, `height`, `fps`, optional `bitrate` | `{"ok":true}` |
| `stream.stop` | — | `{"ok":true}` |
| `stream.watch` | `stream_key` | `{"ok":true}` |
| `stream.unwatch` | `stream_key` | `{"ok":true}` |
| `stream.pause` | `stream_key`, `paused` (bool) | `{"ok":true}` |
| `rpc.status` | — | `{enabled, path, error}` |
| `rpc.activity` | — | `{activity}` (the active Rich Presence or null) |
| `rpc.set_enabled` | `enabled` (bool) | `{ok, status}` |
| `rest.request` | `method`, `path`, optional `body` | raw JSON result |
| `subscribe` | `topics` | `{"subscribed":true}` (events are broadcast to every connection) |

`voice.join` connects the voice transport, opens the selected microphone and
speaker, and starts sending/receiving audio. `voice.mute` and `voice.deafen`
apply immediately while connected and are remembered for the next join.
`voice.set_devices` applies device changes live without leaving the channel;
omit a field to leave that direction unchanged, or send `null` to select the
system default. `voice.devices` lists platform device names and the current
selections, for example:

```json
{"input":["pulse"],"output":["pulse"],"input_selected":null,"output_selected":"pulse"}
```

Audio never crosses the protocol: frontends only issue these commands and
observe the voice events below.

The local Rich Presence RPC listener is controlled with `rpc.set_enabled`;
`rpc.status` reports whether it is listening and which `discord-ipc-*` path it
owns. Games connect to that path directly and never talk to the engine
protocol. `rpc.activity` is the activity currently published from RPC.

### Local RPC commands

In addition to `SET_ACTIVITY` and `GET_USER`, the local RPC listener supports
authorized commands after an app sends `AUTHENTICATE` with an OAuth2 access
token for the signed-in user:

- `GET_GUILDS`, `GET_GUILD`, `GET_CHANNELS`, `GET_CHANNEL`
- `GET_VOICE_SETTINGS`, `SET_VOICE_SETTINGS`
- `GET_SELECTED_VOICE_CHANNEL`, `SELECT_VOICE_CHANNEL`, `SELECT_TEXT_CHANNEL`

`AUTHENTICATE` validates the token with `/oauth2/@me` and `/users/@me`, rejects
tokens for another user or application, and records the granted scopes for that
connection. `rpc` grants every implemented command; narrower scopes include
`guilds`, `guilds.channels.read`, `rpc.voice.read`, and `rpc.voice.write`.
`AUTHORIZE` is not implemented because it requires Discord's internal consent
flow; apps receive a `5000` error telling them to use `AUTHENTICATE`.

RPC clients can subscribe with `SUBSCRIBE`/`UNSUBSCRIBE` (event name in `evt`,
optional `channel_id` in `args`). Voice events require `rpc` or
`rpc.voice.read`: `VOICE_CHANNEL_SELECT`, `VOICE_SETTINGS_UPDATE`,
`VOICE_CONNECTION_STATUS`, `VOICE_STATE_CREATE/UPDATE/DELETE`, and
`SPEAKING_START/STOP`. Message events require `rpc` or `messages.read`:
`MESSAGE_CREATE/UPDATE/DELETE`. `ACTIVITY_JOIN`, `ACTIVITY_JOIN_REQUEST`,
`ACTIVITY_SPECTATE`, and `ACTIVITY_INVITE` are forwarded without a subscription.
`SEND_ACTIVITY_JOIN_INVITE`, `CLOSE_ACTIVITY_REQUEST`, per-user voice settings,
push-to-talk, and `AUTHORIZE` remain unsupported. Errors use the RPC error event
with codes `4000`, `4002`, `4003`, `4004`, `4005`, `4006`, `4009`, `5000`, and
`5003` (force required).

### Screenshare

`stream.sources` returns the shareable screens and windows:

```json
[{"id":"monitor:33","kind":"screen","name":"Display 1","app_name":null,
  "width":1920,"height":1080,"requires_picker":false}]
```

On Wayland the list is a single `portal` source whose name is "Choose a screen
or window": the desktop's ScreenCast picker chooses the source, because a
client cannot enumerate other applications' windows. `requires_picker` is true
for that source.

`stream.start` requires the user to be connected to a voice channel. A
`width` or `height` of `0` uses the source's own size; other values are treated
as a maximum and never enlarge the source. Presets are 480p, 720p, 1080p,
1440p, and Source at 15, 30, or 60 fps. `bitrate` is optional; the engine
chooses a cap from the encoded height. Capture and the platform permission
prompt happen before the stream is announced, so cancelling the picker starts
nothing.

`stream.watch` watches a member's stream in the current call. `stream_key`
uses Discord's `guild:<guild>:<channel>:<user>` (or `call:<channel>:<user>`)
form. `stream.pause` pauses or resumes playback; the stream connection stays
open.

The engine emits `stream.frame` at up to 30 frames per second while sharing or
watching:

```json
{"stream_key":"guild:1:2:3","user_id":"3","width":960,"height":540,
 "jpeg_base64":"/9j/4AAQ…"}
```

The JPEG is a preview; the full-resolution video is never sent over the engine
protocol. Video only: stream audio sharing is a follow-up.

On Linux, capture uses `xcap`, which needs PipeWire development headers and
libclang at build time (for the Wayland path). Wayland also needs a desktop
with the ScreenCast portal. X11 and WSLg sessions fall back to an image loop
when the recording extensions are unavailable.

`rest.request` is the escape hatch for the admin surface (roles, bans, invites,
server settings, audit log, etc.). `path` must be a relative Discord API path
such as `/guilds/123/roles`; absolute URLs are rejected so a frontend can never
redirect the user's token to another host. Example:

```json
{"id":10,"method":"rest.request","params":{"method":"GET","path":"/guilds/123/roles"}}
```

Errors use a stable shape:

```json
{"id":2,"error":{"code":"unauthorized","message":"invalid engine token"}}
```

## Events

Events are pushed to every connected client:

```json
{"event":"message.create","seq":42,"session":"default","data":{"channel_id":"…","message":{…}}}
```

Event names: `message.create`, `message.update`, `message.delete`,
`message.delete_bulk`, `presence.init`, `presence.update`, `voice.state`,
`voice.server_update`, `voice.connected`, `voice.disconnected`, `voice.error`,
`voice.self_state`, `voice.mic_level`, `stream.create`, `stream.update`,
`stream.delete`, `stream.server_update`, `stream.share_started`,
`stream.share_stopped`, `stream.viewers`, `stream.watch_started`,
`stream.watch_stopped`, `stream.frame`, `stream.error`, `rpc.status`,
`rpc.activity`, `members.ready`, `guild_folders.updated`, `servers.updated`,
`notification`.

`rpc.status` reports `{enabled, path, error}` when the Rich Presence listener
starts, stops, or cannot bind. `rpc.activity` reports `{activity}` whenever the
active Rich Presence is set, replaced, cleared, or freed by a disconnecting RPC
client.

`voice.self_state` reports `{guild_id, channel_id, muted, deafened}` whenever the
connection or the user's mute/deafen flags change. `voice.mic_level` reports
`{level, muted, deafened}` about ten times per second while connected; `level`
is normalised to `0.0`–`1.0` and is zero while muted or deafened.

## Versioning

The protocol version is negotiated in `hello`. Additive methods/events keep the
same major version; breaking changes bump `PROTOCOL_VERSION`.
