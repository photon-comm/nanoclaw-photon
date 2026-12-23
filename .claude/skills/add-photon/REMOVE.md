# Remove Photon 2.0 Channel

Reverses `/add-photon`. Every step is idempotent and safe to re-run.

## 1. Remove the self-registration import

Delete `import './photon.js';` from `src/channels/index.ts`.

## 2. Delete the adapter, setup helper, and tests

```bash
rm -f \
  src/channels/photon-version.ts \
  src/channels/photon.ts \
  src/channels/photon.test.ts \
  src/channels/photon-registration.test.ts \
  scripts/photon-v2-setup.ts \
  scripts/photon-v2-setup.test.ts
```

## 3. Uninstall Photon 2.0 packages

```bash
pnpm remove @photon-ai/api socket.io-client
```

## 4. Strip Photon 2.0 keys from `.env`

Remove any of these keys present in `.env`:

```bash
PHOTON_PROJECT_ID
PHOTON_API_KEY
PHOTON_API_ORIGIN
PHOTON_PLATFORMS
PHOTON_ALLOWED_USERS
PHOTON_AUTO_WIRE
PHOTON_MAX_INLINE_ATTACHMENT_BYTES
PHOTON_STATE_FILE
```

## 5. Remove local stream checkpoint state (optional)

```bash
rm -f data/photon-v2-state.json
```

## 6. Rebuild and restart

```bash
pnpm run build
bash setup/lib/restart.sh
```

## 7. Delete wired Photon messaging groups (optional)

With the service running:

```bash
(
  ids=$(pnpm exec tsx scripts/q.ts data/v2.db "SELECT id FROM messaging_groups WHERE channel_type='photon'") || exit 1
  for id in $(printf '%s\n' "$ids"); do
    bin/ncl messaging-groups delete --id "$id" || exit 1
  done
)
```
