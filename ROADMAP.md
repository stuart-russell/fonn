# Fonn roadmap

What the **engine** is capable of providing to any frontend. Whether a
particular client actually implements a feature is tracked in that client's own
roadmap (for Chord: `chord/ROADMAP.md`), and a client feature should not jump
ahead of the engine capability it depends on.

Status legend:

- ✅ **Capable** — implemented and exposed (typed or via the engine protocol).
- 🟡 **Partial** — partly there, or reachable only through the raw
  `rest.request` escape hatch / internal crates instead of a typed surface.
- ❌ **Not capable** — not implemented yet.
- 🚫 **Wontfix** — deliberately not going to be provided.

Priority is the suggested order of work: `P0` first … `P3` last. `Verify`
items are confirm-it-works checks, not new features.

## Messaging & message model

| Feature | Capability | Priority | Notes / gaps |
|---|---|---|---|
| Fetch recent messages, send plain text | ✅ | — | Last 50 only; payload is `{"content": …}` only |
| Rich message model (embeds, attachments, reactions, mentions, `referenced_message`/replies, stickers, components, polls, flags) | ❌ | P0 | `parse_message` (`fonn-http`) discards every field except id/author/content/timestamps/kind; `fonn-model::Message` has nowhere to put them |
| Message operations: edit, delete, react/unreact, reply, pin/unpin, forward | ❌ | P0 | No typed methods; gateway drops `MESSAGE_REACTION_*` |
| Attachment upload (multipart) | ❌ | P0 | `rest.request` is JSON-body only, so even the escape hatch can't upload |
| Message history pagination (`before`/`after`/`around`, jump-to) | ❌ | P0 | Fixed `?limit=50`, no params plumbed through `Runtime`/protocol |
| Message search | ❌ | P1 | No typed wrapper |
| Typing indicators (send + receive) | ❌ | P0 | Gateway never handles `TYPING_START` (silently dropped); no send-typing method |
| Read state / ACK sync | ❌ | P0 | No ack handling beyond Identify defaults; clients must fake unread locally |

## Channels, guilds, threads

| Feature | Capability | Priority | Notes / gaps |
|---|---|---|---|
| List guilds/channels, lazy guild loading, member lists | ✅ | — | Channel kinds limited to Text/Voice/Category |
| Channel CRUD, category nesting/order, permission overwrites | 🟡 | P0 | Only via raw `rest.request`; no typed methods |
| Leave guild | ❌ | P0 | One REST call; not wrapped anywhere |
| Announcement, forum/media, stage channel kinds | ❌ | P1 | All collapse to `Other` in the parser |
| Threads (create/join/list/archive, thread messages) | ❌ | P1 | `THREAD_*` gateway events dropped; no model |
| Scheduled events | ❌ | P2 | No wrappers |

## Gateway

| Feature | Capability | Priority | Notes / gaps |
|---|---|---|---|
| Identify/heartbeat/reconnect, lazy guilds, current event set (messages, presence, voice/stream state, folders) | ✅ | — | See `GatewayEvent` |
| Live updates for channel/guild/role/member/ban/emoji/sticker/invite changes | ❌ | P0 | `CHANNEL_UPDATE`, `GUILD_UPDATE/DELETE`, `GUILD_ROLE_*`, `GUILD_MEMBER_*`, `GUILD_BAN_*`, `GUILD_EMOJIS/STICKERS_UPDATE`, `INVITE_*`, `USER_UPDATE` all hit the `_ => {}` arm and vanish |
| Session resume (gateway op 6) | ❌ | P1 | Reconnect always re-Identifies |
| `INTERACTION_CREATE` (slash commands, components) | ❌ | P1 | Dropped; no interaction handling at all |
| Per-connection event subscriptions | 🟡 | P2 | Engine `subscribe` is a no-op broadcast to every connection |

## Voice & streaming

| Feature | Capability | Priority | Notes / gaps |
|---|---|---|---|
| Voice join/leave, mic capture, playback, mute/deafen, device hot-swap, mic level | ✅ | — | Audio devices live on the engine host. Self-state is emitted as soon as a join is *requested* (not only once the transport connects) so frontends can show a connecting panel; connect failures emit `VoiceError` and clear that state |
| Go Live share (screen/window/portal, presets, DAVE) and watch | ✅ | — | Watch pipeline needs live re-verification — see Chord roadmap step 0 |
| Speaking indicators for frontends | 🟡 | P1 | `VoiceEvent::Speaking` feeds local RPC only; engine clients get nothing |
| Camera video | ❌ | P1 | `self_video: false` hardcoded; "later milestone" per README |
| Stream audio (share and watch) | 🟡 | P1 | **Watch side implemented:** Opus SSRC routed from the watch loop, DAVE-audio decrypt, opus2 decode with PLC, mixed into voice playback via an audio sink (`StreamManager::set_audio_sink`). Share side still sends no audio (no app-audio capture yet) |
| Per-user volume/mute, push-to-talk, voice activity threshold, noise suppression / echo cancellation / AGC | ❌ | P1 | Not in `fonn-voice`; RPC `SET_USER_VOICE_SETTINGS` explicitly unsupported |
| Soundboard send/receive | ❌ | P2 | |
| DM / group-DM voice & video calls | ❌ | P1 | Voice join requires a guild+channel pair |

## Auth & account

| Feature | Capability | Priority | Notes / gaps |
|---|---|---|---|
| Password login, QR login, hCaptcha, session restore (keyring + 0600 file) | ✅ | — | Non-MFA accounts only |
| MFA/TOTP submission | ❌ | P0 | `MfaRequired` is detected but no submission function exists — MFA accounts cannot log in by password |
| Structured captcha challenge over the engine protocol | 🟡 | P1 | Typed Rust gets `CaptchaChallenge`; `auth_error()` flattens it to a string for NDJSON clients |
| Login with an existing token | ❌ | P2 | No engine method |
| Registration, password reset, 2FA management, session/device revocation | ❌ | P2 | Out of scope so far; account self-service belongs here if ever built |
| Multi-account sessions | ❌ | P2 | Single hardcoded `"default"` session |

## Presence & local RPC

| Feature | Capability | Priority | Notes / gaps |
|---|---|---|---|
| Set own status (online/idle/DND/invisible), presence events | ✅ | — | Status enum only |
| Custom status text/emoji, client-set activity | ❌ | P1 | No `activity.set` for frontends; RPC activity is opaque `Value` from games |
| Local Discord-compatible RPC: Rich Presence, `AUTHENTICATE` + scoped commands, event subscriptions, activity-invite forwarding | ✅ | — | `fonn-rpc` |
| RPC `AUTHORIZE` consent flow; `SEND_ACTIVITY_JOIN_INVITE`, `CLOSE_ACTIVITY_REQUEST` | ❌ | P2 | Explicitly unsupported (documented); apps must bring their own OAuth token |
| Discord Activities (embedded apps/games in voice) | 🚫 | — | **Wontfix** — client decision, not an engine gap to chase. (Forwarding activity invites to local RPC apps above is separate and stays.) |

## Admin & typed surface

| Feature | Capability | Priority | Notes / gaps |
|---|---|---|---|
| Server settings, roles CRUD, member kick/ban/roles, invites, bans list, audit log, create/join/delete server, profile edit, guild folders | 🟡 | P1 | Typed implementations exist in `fonn-http` but are orphaned: no `Runtime` methods, no engine-protocol methods. Chord works around this by depending on `fonn-http` directly; other frontends only get raw `rest.request` JSON |
| Member browsing over the engine protocol | 🟡 | P1 | `members.ready` carries only `guild_id`; `set_channel`/`request_members` aren't protocol methods |
| Emoji/sticker management, webhooks/integrations, AutoMod, onboarding/discovery, safety settings, templates, vanity URL | ❌ | P1/P2 | No wrappers (reachable only as raw JSON via `rest.request`) |
| Member timeouts, per-server nicknames/profiles | ❌ | P1 | |

## Store, protocol, platform

| Feature | Capability | Priority | Notes / gaps |
|---|---|---|---|
| SQLite cache of servers/channels (300s stale-while-revalidate) | ✅ | — | |
| Persist messages, users, read state for offline history | ❌ | P2 | Store schema has only `servers`/`channels` |
| Python/C SDK typed helpers beyond core chat | 🟡 | P2 | Voice/stream/RPC/admin only via generic `request("rest.request", …)` |
| Windows named-pipe transport | ❌ | P2 | Planned; TCP loopback is the fallback (`docs/protocol.md`) |
| `fonn` facade completeness | 🟡 | P2 | `fonn` re-exports client/protocol/runtime only; embedders must path-depend on `fonn-model` etc. themselves |

## Suggested order

1. **Verify** Go Live watch/share end-to-end (tracked in Chord's roadmap step 0; engine-side suspects noted there).
2. **P0:** rich message model + message operations + attachment upload; pagination; typing; read-state ACK.
3. **P0:** gateway coverage for channel/guild/role/member updates; typed channel CRUD and leave-guild.
4. **P0:** MFA/TOTP login submission.
5. **P1:** expose the orphaned admin REST surface through `Runtime`/protocol; threads/forum/stage kinds; interactions; camera; stream audio; speaking events and voice processing; custom status.
6. **P2:** search, scheduled events, soundboard, store persistence, SDK helpers, Windows named pipe, multi-account.
