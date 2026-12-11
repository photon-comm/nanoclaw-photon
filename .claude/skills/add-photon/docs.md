# Photon 2.0 Channel Reference

Detailed reference for the NanoClaw `photon` channel installed by `/add-photon`.

## Supported Photon 2.0 channels

A single `photon` channel instance subscribes to `/v1/projects/{projectId}/events/ws`
(`apiVersion: "2026-07-01"`) and routes every channel enabled on the Photon
project:

| Platform | Inbound & Outbound Capabilities | Channel Requirements |
| --- | --- | --- |
| `imessage` | Plain text, attachments, voice notes, read receipts, typing indicators | Shared-line assignment (Free/Pro; recipient texts first to opt in) or dedicated line (Business) |
| `sms` | Plain text, MMS attachments | Active Photon SMS number; US recipients require an approved 10DLC campaign attached to the number |
| `whatsapp_business` | Plain text, attachments, voice notes, read receipts, typing indicators | Connected WhatsApp Business Account (BYON or Photon SMS number via Meta signup) |
| `telegram` | Plain text, attachments, voice notes, reactions, typing indicators | Connected Telegram bot (one bot per Photon project) |
| `email` | Threaded plain-text replies (`parentMessageId`), inbound HTML/multipart normalization + `Subject:` header, attachments | Verified domain or subdomain with DKIM, SPF, bounce MX, and receiving MX records |

## Identity and `platform_id` mapping

Direct messages are keyed `photon:<platform>:<handle>`, so the same phone number
or address on two Photon platforms is two separate DM conversations, each with
its own session, and a reply always goes out on the platform the message
arrived on. `PHOTON_ALLOWED_USERS` stays a list of plain handles: each handle is
granted the owner role once and wired on every enabled platform it can arrive
on.

- **Phone DMs**: `photon:imessage:+14155550100`, `photon:sms:+14155550100`,
  `photon:whatsapp_business:+14155550100` (normalized E.164 number).
- **Email DMs**: `photon:email:you@example.com` (lowercase address). Outbound
  replies pass the latest inbound `parentMessageId` so Photon threads mail
  headers automatically. The same address used as an Apple ID over iMessage is
  `photon:imessage:you@example.com`.
- **Telegram DMs**: `photon:telegram:<handle_or_id>` (`senderId` is
  `photon:telegram:<handle_or_id>`).
- **Group Spaces**: `group:<pho_spc_...>`. Group wirings default to matching the
  agent's name (`\b{name}\b`).

## Authorization

- `PHOTON_ALLOWED_USERS` is required. `scripts/photon-v2-setup.ts verify` and
  `wire` fail when it is empty, and the adapter logs
  `PHOTON_ALLOWED_USERS IS EMPTY` on startup, because with no owner handle
  wired every inbound message is dropped. A `*` entry is rejected: public DMs
  are not supported.
- Each owner handle is wired on every enabled platform it can arrive on. SMS
  caller ID and email `From:` can be spoofed, so set `PHOTON_PLATFORMS` to the
  channels you actually use.
- Host approval cards to an owner go to that owner's `photon:<platform>:<handle>`
  DM (the adapter's `openDM` prefers a platform the owner has already written
  on, else the first enabled one), so a `/approve` reply resolves the card.
  Startup repoints a stale `user_dms` row (from a bare-handle id) at that DM.
- For a sender who is not wired to an agent (or does not pass the conversation's
  unknown-sender policy) the adapter persists no route, sends no read receipt,
  and downloads no attachment. The router still receives the text so it can
  record the drop (`no_agent_wired` / `unknown_sender_strict`); the owner gets
  no "New direct message" card for it. The route of the last 64 such
  conversations is kept in memory only, and saved the first time the host
  replies to one (for example after an admin wires it).
- At most 8 attachments per message are downloaded for an authorized sender;
  the rest are reported to the agent as skipped.

## Checkpointing and idempotency

- The Socket.IO consumer saves the last processed `seq` cursor, the recent
  `message.id` ring buffer, and the per-conversation Space cache to
  `data/photon-v2-state.json` (mode `0600`, `version: 2`). A file written
  before DM conversations were keyed per platform keeps its cursor and message
  ids; its Space cache is dropped and rebuilt from the next inbound message.
- Reconnects always subscribe from the persisted `cursor` (never `0`), and a
  handler failure closes the transport so Photon replays from the last committed
  checkpoint.
- A subscribe refusal or `delivery_error` that Photon marks `fatal` and not
  `retryable` (for example a retired API version) stops the stream until
  NanoClaw is restarted instead of reconnecting forever; retryable refusals
  reconnect after 15 s or the server's `retryAfterMs`, whichever is longer.
- Outbound writes derive deterministic `Idempotency-Key` headers from
  NanoClaw's outbox `deliveryId` (`nanoclaw-send:<deliveryId>:<chunk>`,
  `nanoclaw-upload:<deliveryId>:<index>`, `nanoclaw-file:<deliveryId>:<index>`),
  preventing duplicate sends across NanoClaw delivery retries. A cold DM's Space
  is created with `nanoclaw-space:<platform>:<agent>:<peer>`, so a retry joins a
  creation Photon accepted asynchronously instead of starting another.
- An authorized inbound message gets a read receipt: iMessage direct chats call
  `POST /spaces/{id}/read` (`markSpaceRead`, key `nanoclaw-read:<messageId>`);
  iMessage groups skip read receipts; other platforms send `message.read` naming
  the message as `parentMessageId`. Typing is sent as `typing` message content
  (`active: true` before the inbound row is handed to the container, and
  `active: false` if the session stops without replying) and carries no key.

## Migrating from Photon 1.0 (`spectrum-ts`)

Photon 1.0 (`add-imessage` hosted mode using `spectrum-ts` and
`PHOTON_PROJECT_SECRET`) and Photon 2.0 (`add-photon` using `@photon-ai/api` and
`PHOTON_API_KEY`) use separate projects, numbers, and APIs:

1. Create a Photon 2.0 project (`pho_prj_...`) and Project API Key (`pho_sk_...`)
   at `https://app.beta.photon.codes`.
2. Provision your 2.0 channel(s) (for example a shared iMessage line assignment
   for your phone number) and send one opt-in text to the new assigned number.
3. Run `/add-photon`, verify delivery on the new 2.0 line, and only then remove
   legacy 1.0 credentials if desired.
