---
name: add-photon
description: Connect NanoClaw to Photon 2.0 across iMessage, SMS, WhatsApp Business, Telegram, and Email over a single outbound Socket.IO stream and @photon-ai/api. Triggers on "add photon", "photon 2.0", "photon channels", "migrate photon".
---

# Add Photon 2.0 Channel

Connects NanoClaw to a Photon 2.0 project (`pho_prj_...`) over one outbound
Socket.IO event stream (`/v1/projects/{projectId}/events/ws`) and `@photon-ai/api`
(version set in `src/channels/photon-version.ts`). Every channel enabled on the Photon project —
`imessage`, `sms`, `whatsapp_business`, `telegram`, and `email` — flows through
the `photon` channel adapter with no public webhook URL, tunnel, or macOS relay.

Channel-specific setup rules, costs, and Photon 1.0 (`spectrum-ts`) migration
notes live in [docs.md](docs.md).

## Apply

### 1. Copy the Photon 2.0 adapter, setup helper, and tests

Copy the self-contained adapter, verification/wiring CLI, and tests into the
checkout:

```nc:copy
payload/src/channels/photon-version.ts -> src/channels/photon-version.ts
payload/src/channels/photon.ts -> src/channels/photon.ts
payload/src/channels/photon.test.ts -> src/channels/photon.test.ts
payload/src/channels/photon-registration.test.ts -> src/channels/photon-registration.test.ts
payload/scripts/photon-v2-setup.ts -> scripts/photon-v2-setup.ts
payload/scripts/photon-v2-setup.test.ts -> scripts/photon-v2-setup.test.ts
```

### 2. Register the adapter in the channel barrel

Append the self-registration import to `src/channels/index.ts` (skipped if
already present):

```nc:append to:src/channels/index.ts
import './photon.js';
```

### 3. Install pinned Photon 2.0 dependencies

Install exact versions that satisfy NanoClaw's release-age policy:

```nc:dep
@photon-ai/api@0.15.0
socket.io-client@4.8.4
```

### 4. Build and run unit + registration tests

Compile TypeScript and run the barrel registration, adapter, and setup tests:

```nc:run effect:build
pnpm run build
```
```nc:run effect:test
pnpm exec vitest run src/channels/photon-registration.test.ts src/channels/photon.test.ts scripts/photon-v2-setup.test.ts
```

## Credentials and Wiring

`PHOTON_ALLOWED_USERS` is required: it lists the owner handles allowed to DM
the agent, and with none wired NanoClaw drops every inbound Photon message. A
`*` wildcard is rejected; public DMs are not supported.

Check whether `.env` already carries Photon 2.0 credentials and at least one
owner handle (for example from a Photon template `.env`):

```nc:run capture:has_photon_creds
grep -qsE '^PHOTON_PROJECT_ID=pho_prj_' .env && grep -qsE '^PHOTON_API_KEY=pho_' .env && grep -qsE '^PHOTON_ALLOWED_USERS=[^[:space:]]' .env && echo yes || echo no
```

When any of them is missing from `.env`, guide the operator to create or copy
the credentials from the Photon 2.0 dashboard and collect the owner handles to
wire:

```nc:operator when:has_photon_creds=no
Open https://app.beta.photon.codes to grab your Photon 2.0 project credentials:
1. Select or create a project and copy its Project ID (pho_prj_...).
2. Under API Keys, create a Project API Key with project:read and project:write (pho_sk_...).
3. Enable at least one channel (for iMessage Free/Pro, assign a shared line to your phone number).
```

```nc:prompt photon_project_id normalize:trim validate:^pho_prj_[A-Za-z0-9_-]+$ when:has_photon_creds=no
Your Photon 2.0 Project ID (starts with pho_prj_).
```

```nc:prompt photon_api_key secret normalize:trim validate:^pho_(sk|ask)_[A-Za-z0-9_-]+$ when:has_photon_creds=no
Your Photon 2.0 Project API Key (starts with pho_sk_).
```

```nc:prompt photon_allowed_users normalize:trim validate:^[+@A-Za-z0-9._:,\s-]+$ when:has_photon_creds=no
Required: comma-separated owner handles allowed to DM your agent — E.164 phone numbers (+14155550100), email addresses (you@example.com), or telegram:<user_id>.
```

```nc:env-set when:has_photon_creds=no
PHOTON_PROJECT_ID={{photon_project_id}}
PHOTON_API_KEY={{photon_api_key}}
PHOTON_ALLOWED_USERS={{photon_allowed_users}}
```

### Verify Photon 2.0 connectivity

Validate the project ID and API key against Photon 2.0, inspect active
resources and shared-line opt-in state, and fail with the action to take when
`PHOTON_ALLOWED_USERS` is empty or contains `*`:

```nc:run effect:check
pnpm exec tsx scripts/photon-v2-setup.ts verify
```

### Wire owner DM conversations and restart

Create idempotent owner roles and `photon` DM wirings in `data/v2.db` for every
handle in `PHOTON_ALLOWED_USERS` — one DM conversation per enabled Photon
platform the handle can arrive on — then restart the NanoClaw service:

```nc:run effect:wire
pnpm exec tsx scripts/photon-v2-setup.ts wire
```

```nc:run effect:restart
bash setup/lib/restart.sh
```

## Channel Info

- **type**: `photon`
- **platforms**: `imessage`, `sms`, `whatsapp_business`, `telegram`, `email`
- **platform-id-format**: Direct messages use `photon:<platform>:<handle>` with
  the normalized counterpart handle (`photon:imessage:+14155550100`,
  `photon:sms:+14155550100`, `photon:whatsapp_business:+14155550100`,
  `photon:email:you@example.com`, `photon:telegram:<id>`), so the same number
  or address on two platforms is two conversations. Group Spaces use
  `group:<pho_spc_...>`.
- **how-to-find-id**: Prefix your E.164 phone number (`+14155550100`), email
  address, or Telegram user id with `photon:<platform>:`. Active DM and group
  rows can be listed with
  `pnpm exec tsx scripts/q.ts data/v2.db "SELECT platform_id, name FROM messaging_groups WHERE channel_type='photon'"`.
- **supports-threads**: no

## Optional configuration

Set any of these in `.env` and restart (`bash setup/lib/restart.sh`):

- `PHOTON_PLATFORMS` — comma-separated subset of platforms to accept (default:
  `imessage,sms,whatsapp_business,telegram,email`).
- `PHOTON_AUTO_WIRE` — set `false` to disable automatic boot-time DM wiring of
  the required `PHOTON_ALLOWED_USERS` handles (default: `true`).
- `PHOTON_API_ORIGIN` — Photon API origin override (default:
  `https://api.photon.codes`).
- `PHOTON_MAX_INLINE_ATTACHMENT_BYTES` — maximum inbound attachment size staged
  into the session inbox in bytes (default: `20971520`, 20 MB).
- `PHOTON_STATE_FILE` — path storing the Socket.IO stream cursor and Space cache
  (default: `data/photon-v2-state.json`).

## Troubleshooting

**`Detected Photon 1.0 PHOTON_PROJECT_SECRET` error.** Photon 1.0 (`spectrum-ts`)
credentials do not work on Photon 2.0. Create a 2.0 project (`pho_prj_...`) and
API key (`pho_sk_...`) at `https://app.beta.photon.codes`; see [docs.md](docs.md)
for the 1.0 to 2.0 migration checklist.

**Shared iMessage line shows `opt-in: pending` or refuses cold sends.** Shared
iMessage lines only deliver to recipients who have texted their assigned Photon
number at least once since assignment. Send one iMessage from your phone to the
`assignedPhoneNumber` printed by `scripts/photon-v2-setup.ts verify`.

**SMS send fails with `409 SMS_CAMPAIGN_NOT_ELIGIBLE`.** US local SMS numbers
require an approved 10DLC campaign attached to the sending number in the Photon
dashboard (`Organization settings -> Compliance -> 10DLC registration`).

**`PHOTON_ALLOWED_USERS is required but empty` or `no longer accepts "*"` error.**
Set `PHOTON_ALLOWED_USERS` in `.env` to the handle(s) you message the agent
from (`+14155550100`, `you@example.com`, `telegram:<user_id>`), then re-run
`pnpm exec tsx scripts/photon-v2-setup.ts wire` and restart. The same condition
logs `PHOTON_ALLOWED_USERS IS EMPTY` in `logs/nanoclaw.log` on startup.

**Messages arrive in Photon but NanoClaw drops them (`no_agent_wired` or `unknown_sender_strict`).**
Confirm the sender's exact normalized handle (phone vs Apple ID email) is listed
in `PHOTON_ALLOWED_USERS` and its platform is enabled in `PHOTON_PLATFORMS`, run
`pnpm exec tsx scripts/photon-v2-setup.ts wire`, and restart with
`bash setup/lib/restart.sh`.

**Stream does not connect (`connect_error` in `logs/nanoclaw.log`).** Verify
`PHOTON_PROJECT_ID` and `PHOTON_API_KEY` belong to the same project and the key
holds `project:read` and `project:write` scopes by running
`pnpm exec tsx scripts/photon-v2-setup.ts verify`.
