import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

import { afterEach, describe, expect, it, vi } from 'vitest';

import { closeDb, getDb, initSqliteTestDb } from '../db/connection.js';
import { createMessagingGroup, getMessagingGroupAgents, getMessagingGroupByPlatform } from '../db/messaging-groups.js';
import { runMigrations } from '../db/migrations/index.js';
import { setDeliveryAdapter } from '../delivery.js';
import { log } from '../log.js';
import { requestChannelApproval } from '../modules/permissions/channel-approval.js';
import { upsertUserDm } from '../modules/permissions/db/user-dms.js';
import { isOwner } from '../modules/permissions/db/user-roles.js';
import '../modules/permissions/index.js';
import { ensureUserDm } from '../modules/permissions/user-dm.js';
import { namespacedPlatformId } from '../platform-id.js';
import { routeInbound } from '../router.js';
import type { ChannelSetup, InboundEvent, InboundMessage } from './adapter.js';
import {
  createChannelDeliveryAdapter,
  initChannelAdapters,
  registerChannelAdapter,
  teardownChannelAdapters,
} from './channel-registry.js';
import {
  attachmentFilename,
  chunkText,
  createPhotonV2Adapter,
  normalizePhotonHandle,
  optionToCommand,
  parseAllowedUsers,
  parsePhotonInboundEvent,
  PHOTON_API_VERSION,
  PHOTON_DEFAULTS,
  PHOTON_SUPPORTED_PLATFORMS,
  PHOTON_WILDCARD_REJECTED,
  photonDmPlatformId,
  photonReactionEmoji,
  photonReactionTargetId,
  PhotonStateStore,
  stripHtmlToPlain,
  wirePhotonAllowedUsers,
  type PhotonApiModule,
  type PhotonRuntimeBundle,
  type PhotonSdkClient,
  type PhotonSocket,
  type PhotonSubscribeAck,
  type PhotonV2Config,
} from './photon.js';

// ---------------------------------------------------------------------------
// Fake Socket.IO + @photon-ai/api harness
// ---------------------------------------------------------------------------

class FakeSocket implements PhotonSocket {
  connected = false;
  private listeners = new Map<string, Array<(...args: unknown[]) => void>>();
  subscribeCalls: Array<{
    payload: { startSeq: number; apiVersion: string };
    ack: (err: unknown, result?: PhotonSubscribeAck) => void;
  }> = [];
  engineClosedCount = 0;
  io = {
    engine: {
      close: () => {
        this.engineClosedCount += 1;
        this.connected = false;
        this.fire('disconnect', 'transport close');
      },
    },
  };

  on(event: string, listener: (...args: unknown[]) => void): this {
    const arr = this.listeners.get(event) ?? [];
    arr.push(listener);
    this.listeners.set(event, arr);
    return this;
  }

  removeAllListeners(): this {
    this.listeners.clear();
    return this;
  }

  timeout(_ms: number) {
    return {
      emit: (
        event: string,
        payload: { startSeq: number; apiVersion: string },
        ack: (err: unknown, result?: PhotonSubscribeAck) => void,
      ) => {
        if (event === 'subscribe') {
          this.subscribeCalls.push({ payload, ack });
        }
      },
    };
  }

  connect(): this {
    this.connected = true;
    this.fire('connect');
    return this;
  }

  disconnect(): this {
    this.connected = false;
    return this;
  }

  fire(event: string, ...args: unknown[]): void {
    for (const fn of this.listeners.get(event) ?? []) {
      fn(...args);
    }
  }
}

function makeTempDir(): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), 'nanoclaw-photon-v2-test-'));
}

const tempDirs: string[] = [];
afterEach(async () => {
  for (const dir of tempDirs.splice(0)) {
    fs.rmSync(dir, { recursive: true, force: true });
  }
  try {
    await closeDb();
  } catch (_err) {
    // DB not open in pure unit tests
  }
});

function buildFakeRuntime() {
  const socket = new FakeSocket();
  let capturedApiOpts: { baseUrl?: string; headers?: Record<string, string> } | undefined;
  let capturedSocketOpts:
    | {
        uri: string;
        opts: { path: string; transports: string[]; extraHeaders: Record<string, string>; autoConnect: boolean };
      }
    | undefined;

  const client: PhotonSdkClient = {
    projects: {
      get: vi.fn().mockResolvedValue({ projectId: 'pho_prj_test', name: 'Test Project' }),
      sendMessage: vi.fn().mockImplementation(async () => ({
        id: `pho_msg_out_${Math.random().toString(36).slice(2, 7)}`,
        platform: 'imessage',
        status: 'dispatched',
      })),
      markSpaceRead: vi.fn().mockResolvedValue(undefined),
      uploadAttachment: vi.fn().mockResolvedValue({
        id: 'pho_att_uploaded_1',
        contentType: 'image/png',
        filename: 'chart.png',
        sizeBytes: 4,
      }),
      getAttachment: vi.fn().mockResolvedValue({
        id: 'pho_att_in_1',
        contentType: 'image/png',
        filename: 'photo.png',
        sizeBytes: 5,
      }),
      downloadAttachment: vi.fn().mockResolvedValue(new Blob([Buffer.from('hello')], { type: 'image/png' })),
      createOrGetUser: vi.fn().mockImplementation(async ({ body }) => ({
        id: `pho_usr_${body.platform}_${body.handle.replace(/[^A-Za-z0-9]/g, '')}`,
        platform: body.platform,
        kind: body.handle === '+16285550199' ? 'agent' : 'human',
        handle: body.handle,
      })),
      createOrGetSpace: vi.fn().mockImplementation(async ({ body }) => ({
        id: `pho_spc_${body.platform}_cold`,
        platform: body.platform,
      })),
      listUsers: vi.fn().mockResolvedValue({ items: [] }),
      platforms: {
        listResources: vi.fn().mockResolvedValue({ resources: [] }),
        imessage: {
          assignments: {
            list: vi.fn().mockResolvedValue({
              assignments: [
                {
                  handle: '+14155550100',
                  assignedPhoneNumber: '+16285550199',
                  platform: 'imessage',
                  optIn: { state: 'received' },
                },
              ],
            }),
          },
        },
      },
    },
  };

  class FakeApiError extends Error {
    status: number;
    body?: unknown;
    requestId?: string;
    constructor(status: number, code: string, message = code) {
      super(message);
      this.status = status;
      this.body = { code };
    }
  }

  class FakeResponseValidationError extends Error {
    status: number;
    constructor(status: number) {
      super(`Validation error ${status}`);
      this.status = status;
    }
  }

  class FakePhoton {
    constructor(opts: { baseUrl?: string; headers?: Record<string, string> }) {
      capturedApiOpts = opts;
      return client;
    }
  }

  const bundle: PhotonRuntimeBundle = {
    api: {
      Photon: FakePhoton as unknown as PhotonApiModule['Photon'],
      ApiError: FakeApiError as unknown as PhotonApiModule['ApiError'],
      ResponseValidationError: FakeResponseValidationError as unknown as PhotonApiModule['ResponseValidationError'],
    },
    socketIo: {
      io: (uri, opts) => {
        capturedSocketOpts = { uri, opts };
        return socket;
      },
    },
  };

  return {
    bundle,
    socket,
    client,
    FakeApiError,
    FakeResponseValidationError,
    getApiOpts: () => capturedApiOpts,
    getSocketOpts: () => capturedSocketOpts,
  };
}

function defaultTestConfig(stateFile: string): PhotonV2Config {
  return {
    projectId: 'pho_prj_test',
    apiKey: 'pho_sk_test_secret',
    origin: 'https://api.photon.codes',
    platforms: new Set(PHOTON_SUPPORTED_PLATFORMS),
    allowedUsers: [],
    autoWire: false,
    maxInlineAttachmentBytes: 1024 * 1024,
    stateFile,
  };
}

/** Open an in-memory central DB with these handles wired as owners. */
async function initWiredDb(allowedUsers: string[]): Promise<void> {
  const db = await initSqliteTestDb();
  await runMigrations(db);
  await wirePhotonAllowedUsers({ allowedUsers, agentGroupFolder: 'photon-test-main', agentName: 'PhotonBot' });
}

function directMessage(o: {
  id: string;
  platform: string;
  from: string;
  spaceId: string;
  agentUserId: string;
  content?: Record<string, unknown>;
  spaceKind?: 'direct' | 'group';
}): unknown {
  return {
    apiVersion: PHOTON_API_VERSION,
    type: 'message.received',
    data: {
      object: {
        id: o.id,
        platform: o.platform,
        sentBy: { id: `pho_usr_sender_${o.id}`, handle: o.from, kind: 'human' },
        receivedBy: { id: o.agentUserId, kind: 'agent' },
        space: { id: o.spaceId, kind: o.spaceKind ?? 'direct' },
        content: o.content ?? { type: 'text', format: 'plain', text: `hello on ${o.platform}` },
      },
    },
  };
}

/** Start an adapter on the fake runtime with an acknowledged subscription. */
async function startAdapter(overrides: Partial<PhotonV2Config> = {}) {
  const dir = makeTempDir();
  tempDirs.push(dir);
  const stateFile = path.join(dir, 'photon-state.json');
  const runtime = buildFakeRuntime();
  const inbound: Array<{ platformId: string; content: Record<string, unknown> }> = [];
  const adapter = createPhotonV2Adapter({ ...defaultTestConfig(stateFile), ...overrides }, async () => runtime.bundle);
  await adapter.setup({
    onInbound: async (platformId, _threadId, message) => {
      inbound.push({ platformId, content: message.content as Record<string, unknown> });
    },
    onInboundEvent: vi.fn(),
    onMetadata: vi.fn(),
    onAction: async () => 'accepted' as const,
  });
  runtime.socket.subscribeCalls[0]!.ack(null, { ok: true, apiVersion: PHOTON_API_VERSION, startSeq: 0 });
  return { adapter, stateFile, inbound, ...runtime };
}

// ---------------------------------------------------------------------------
// Unit tests: pure normalization & parsing across all 5 channels
// ---------------------------------------------------------------------------

describe('Photon 2.0 handle normalization & event parsing', () => {
  it('normalizes phone numbers, emails, Telegram handles, and allowlists consistently with namespacedPlatformId', () => {
    expect(normalizePhotonHandle('+1 (415) 555-0100')).toBe('+14155550100');
    expect(normalizePhotonHandle('photon:+14155550100')).toBe('+14155550100');
    expect(normalizePhotonHandle('Alice@Example.COM')).toBe('alice@example.com');
    expect(normalizePhotonHandle('123456789', 'telegram')).toBe('telegram:123456789');
    expect(normalizePhotonHandle('@alice_bot', 'telegram')).toBe('telegram:alice_bot');
    expect(parseAllowedUsers('+1 (415) 555-0100, Alice@Example.com, +14155550100, telegram:@bob')).toEqual([
      '+14155550100',
      'alice@example.com',
      'telegram:bob',
    ]);

    // A `*` entry is rejected: public DMs are not supported.
    expect(() => parseAllowedUsers('*')).toThrow(PHOTON_WILDCARD_REJECTED);
    expect(() => parseAllowedUsers('+14155550100, *')).toThrow(PHOTON_WILDCARD_REJECTED);

    // DM platform ids carry the sub-platform and pass through NanoClaw's core
    // namespacedPlatformId('photon', ...) unchanged, as do group ids.
    expect(photonDmPlatformId('sms', '+14155550100')).toBe('photon:sms:+14155550100');
    expect(photonDmPlatformId('email', 'alice@example.com')).toBe('photon:email:alice@example.com');
    expect(photonDmPlatformId('telegram', 'telegram:123456789')).toBe('photon:telegram:123456789');
    expect(namespacedPlatformId('photon', 'photon:sms:+14155550100')).toBe('photon:sms:+14155550100');
    expect(namespacedPlatformId('photon', 'photon:email:alice@example.com')).toBe('photon:email:alice@example.com');
    expect(namespacedPlatformId('photon', 'group:pho_spc_abc')).toBe('group:pho_spc_abc');
    expect(namespacedPlatformId('photon', 'telegram:123456789')).toBe('photon:telegram:123456789');
  });

  it.each([
    {
      platform: 'imessage',
      sentBy: { id: 'pho_usr_h1', handle: '+14155550100', kind: 'human', name: 'Claudia' },
      expectedPlatformId: 'photon:imessage:+14155550100',
      expectedSender: '+14155550100',
    },
    {
      platform: 'sms',
      sentBy: { id: 'pho_usr_h2', handle: '+14155550101', kind: 'human' },
      expectedPlatformId: 'photon:sms:+14155550101',
      expectedSender: '+14155550101',
    },
    {
      platform: 'whatsapp_business',
      sentBy: { id: 'pho_usr_h3', handle: '+14155550102', kind: 'human' },
      expectedPlatformId: 'photon:whatsapp_business:+14155550102',
      expectedSender: '+14155550102',
    },
    {
      platform: 'telegram',
      sentBy: { id: 'pho_usr_h4', handle: '99887766', kind: 'human', name: 'TgUser' },
      expectedPlatformId: 'photon:telegram:99887766',
      expectedSender: 'telegram:99887766',
    },
    {
      platform: 'email',
      sentBy: { id: 'pho_usr_h5', handle: 'Founder@Photon.Codes', kind: 'human' },
      expectedPlatformId: 'photon:email:founder@photon.codes',
      expectedSender: 'founder@photon.codes',
    },
  ] as const)(
    'parses direct inbound message on $platform',
    ({ platform, sentBy, expectedPlatformId, expectedSender }) => {
      const parsed = parsePhotonInboundEvent({
        id: 'evt_1',
        apiVersion: PHOTON_API_VERSION,
        type: 'message.received',
        data: {
          object: {
            id: `pho_msg_${platform}`,
            platform,
            sentBy,
            receivedBy: { id: 'pho_usr_agent_1', handle: '+16285550199', kind: 'agent' },
            space: { id: `pho_spc_${platform}`, kind: 'direct' },
            content: { type: 'text', format: 'plain', text: 'Hello NanoClaw' },
            createdAt: '2026-12-06T07:00:00Z',
          },
        },
      });

      expect(parsed).not.toBeNull();
      expect(parsed?.platform).toBe(platform);
      expect(parsed?.platformId).toBe(expectedPlatformId);
      expect(parsed?.senderHandle).toBe(expectedSender);
      expect(parsed?.isGroup).toBe(false);
      expect(parsed?.text).toBe('Hello NanoClaw');
    },
  );

  it('parses group space messages, email multipart/alternative with subject, and filters echoes/signals', () => {
    // Group conversation uses group:<spaceId>
    const groupMsg = parsePhotonInboundEvent({
      apiVersion: PHOTON_API_VERSION,
      type: 'message.received',
      data: {
        object: {
          id: 'pho_msg_grp',
          platform: 'imessage',
          sentBy: { id: 'pho_usr_1', handle: '+14155550100', kind: 'human' },
          receivedBy: { id: 'pho_usr_agent', kind: 'agent' },
          space: { id: 'pho_spc_group99', kind: 'group' },
          content: { type: 'text', text: '@NanoClaw status?' },
        },
      },
    });
    expect(groupMsg?.isGroup).toBe(true);
    expect(groupMsg?.platformId).toBe('group:pho_spc_group99');
    expect(groupMsg?.senderHandle).toBe('+14155550100');

    // Email multipart/alternative prefers plain text over HTML and prepends Subject
    const emailMsg = parsePhotonInboundEvent({
      apiVersion: PHOTON_API_VERSION,
      type: 'message.received',
      data: {
        object: {
          id: 'pho_msg_email_1',
          platform: 'email',
          sentBy: { id: 'pho_usr_e1', handle: 'user@example.com', kind: 'human' },
          receivedBy: { id: 'pho_usr_agent_e', handle: 'agent@mail.example.com', kind: 'agent' },
          space: { id: 'pho_spc_email_1', kind: 'direct' },
          content: {
            type: 'group',
            metadata: { email: { subject: 'Q4 Summary' } },
            parts: [
              { type: 'text', format: 'plain', text: 'Plain body' },
              { type: 'text', format: 'html', text: '<p>HTML body</p>' },
            ],
          },
        },
      },
    });
    expect(emailMsg?.text).toBe('Subject: Q4 Summary\nPlain body');

    // Subject falls back to message-level metadata
    const emailMsgLevelSubject = parsePhotonInboundEvent({
      apiVersion: PHOTON_API_VERSION,
      type: 'message.received',
      data: {
        object: {
          id: 'pho_msg_email_2',
          platform: 'email',
          sentBy: { id: 'pho_usr_e1', handle: 'user@example.com', kind: 'human' },
          receivedBy: { id: 'pho_usr_agent_e', handle: 'agent@mail.example.com', kind: 'agent' },
          space: { id: 'pho_spc_email_1', kind: 'direct' },
          metadata: { email: { subject: 'Invoice' } },
          content: { type: 'text', format: 'plain', text: 'See attached' },
        },
      },
    });
    expect(emailMsgLevelSubject?.text).toBe('Subject: Invoice\nSee attached');

    // HTML-only email strips tags cleanly
    expect(stripHtmlToPlain('<p>Hello <b>World</b><br/>Line 2 &amp; more</p>')).toBe('Hello World\nLine 2 & more');

    // Ignores agent echoes and signal-only read/typing frames
    expect(
      parsePhotonInboundEvent({
        apiVersion: PHOTON_API_VERSION,
        type: 'message.received',
        data: {
          object: {
            id: 'pho_msg_echo',
            platform: 'imessage',
            sentBy: { id: 'pho_usr_agent', kind: 'agent' },
            receivedBy: { id: 'pho_usr_agent', kind: 'agent' },
            space: { id: 'pho_spc_1', kind: 'direct' },
            content: { type: 'text', text: 'echo' },
          },
        },
      }),
    ).toBeNull();

    expect(
      parsePhotonInboundEvent({
        apiVersion: PHOTON_API_VERSION,
        type: 'message.received',
        data: {
          object: {
            id: 'pho_msg_typing',
            platform: 'imessage',
            sentBy: { id: 'pho_usr_h1', handle: '+14155550100', kind: 'human' },
            receivedBy: { id: 'pho_usr_agent', kind: 'agent' },
            space: { id: 'pho_spc_1', kind: 'direct' },
            content: { type: 'space.typing.update' },
          },
        },
      }),
    ).toBeNull();

    // Since the 2026-12 contract a human's typing indicator arrives as `typing` content
    expect(
      parsePhotonInboundEvent({
        apiVersion: PHOTON_API_VERSION,
        type: 'message.received',
        data: {
          object: {
            id: 'pho_msg_typing_new',
            platform: 'imessage',
            sentBy: { id: 'pho_usr_h1', handle: '+14155550100', kind: 'human' },
            receivedBy: { id: 'pho_usr_agent', kind: 'agent' },
            space: { id: 'pho_spc_1', kind: 'direct' },
            content: { type: 'typing', active: true },
          },
        },
      }),
    ).toBeNull();

    // Stickers download like attachments; app cards fall back to their text
    const stickerAndApp = parsePhotonInboundEvent({
      apiVersion: PHOTON_API_VERSION,
      type: 'message.received',
      data: {
        object: {
          id: 'pho_msg_sticker',
          platform: 'imessage',
          sentBy: { id: 'pho_usr_h1', handle: '+14155550100', kind: 'human', metadata: { displayName: 'Claudia W' } },
          receivedBy: { id: 'pho_usr_agent', kind: 'agent' },
          space: { id: 'pho_spc_1', kind: 'direct' },
          content: {
            type: 'group',
            parts: [
              { type: 'sticker', attachmentId: 'pho_att_sticker' },
              { type: 'app', layout: {}, fallbackText: 'Shared a link', url: 'https://example.com' },
            ],
          },
        },
      },
    });
    expect(stickerAndApp?.attachments).toEqual([{ attachmentId: 'pho_att_sticker', kind: 'attachment' }]);
    expect(stickerAndApp?.text).toBe('Shared a link');
    expect(stickerAndApp?.senderName).toBe('Claudia W');
  });

  it('sanitizes unsafe attachment names, maps reaction aliases, and chunks text cleanly', () => {
    expect(attachmentFilename('att_1', 'attachment', '../../etc/passwd', 'image/png')).toBe('attachment-att_1.png');
    expect(attachmentFilename('att_2', 'voice', undefined, 'audio/x-caf')).toBe('voice-att_2.caf');
    expect(attachmentFilename('att_3', 'attachment', 'report.pdf', 'application/pdf')).toBe('report.pdf');
    expect(photonReactionEmoji('thumbs_up')).toBe('👍');
    expect(photonReactionTargetId('pho_msg_123:ag-main')).toBe('pho_msg_123');
    expect(chunkText('a\nb\nc', 3)).toEqual(['a\nb', 'c']);
  });
});

// ---------------------------------------------------------------------------
// End-to-end mocked adapter stream & REST delivery tests
// ---------------------------------------------------------------------------

describe('Photon 2.0 ChannelAdapter lifecycle, checkpointing, and delivery', () => {
  it('subscribes with Photon-Version 2026-07-01, stages inbound media, persists cursor across reconnects, and replies', async () => {
    await initWiredDb(['+14155550100']);
    const dir = makeTempDir();
    tempDirs.push(dir);
    const stateFile = path.join(dir, 'photon-state.json');

    const { bundle, socket, client, getApiOpts, getSocketOpts } = buildFakeRuntime();
    const inboundReceived: Array<{ platformId: string; message: InboundMessage }> = [];
    const actionsReceived: Array<{ questionId: string; value: string; userId: string }> = [];

    const setupHooks: ChannelSetup = {
      onInbound: async (platformId, _threadId, message) => {
        inboundReceived.push({ platformId, message });
      },
      onInboundEvent: vi.fn(),
      onMetadata: vi.fn(),
      onAction: async (questionId, selectedOption, userId) => {
        actionsReceived.push({ questionId, value: selectedOption, userId });
        return 'accepted' as const;
      },
    };

    const adapter = createPhotonV2Adapter(defaultTestConfig(stateFile), async () => bundle);
    await adapter.setup(setupHooks);

    // Verify Photon-Version header on both HTTP client and Socket.IO handshake + subscribe
    expect(getApiOpts()?.headers).toEqual({
      Authorization: 'Bearer pho_sk_test_secret',
      'Photon-Version': PHOTON_API_VERSION,
    });
    expect(getSocketOpts()?.opts.path).toBe('/v1/projects/pho_prj_test/events/ws');
    expect(getSocketOpts()?.opts.extraHeaders['Photon-Version']).toBe(PHOTON_API_VERSION);
    expect(socket.subscribeCalls).toHaveLength(1);
    expect(socket.subscribeCalls[0]!.payload).toEqual({ startSeq: 0, apiVersion: PHOTON_API_VERSION });

    socket.subscribeCalls[0]!.ack(null, {
      ok: true,
      connectionId: 'conn_1',
      apiVersion: PHOTON_API_VERSION,
      startSeq: 0,
    });
    expect(adapter.isConnected()).toBe(true);

    // Emit inbound message with text + attachment at seq=42
    socket.fire(
      'delivery',
      {
        id: 'evt_42',
        apiVersion: PHOTON_API_VERSION,
        type: 'message.received',
        data: {
          object: {
            id: 'pho_msg_in_42',
            platform: 'imessage',
            sentBy: { id: 'pho_usr_claudia', handle: '+14155550100', name: 'Claudia', kind: 'human' },
            receivedBy: { id: 'pho_usr_agent_line', handle: '+16285550199', kind: 'agent' },
            space: { id: 'pho_spc_dm_claudia', kind: 'direct' },
            content: {
              type: 'group',
              parts: [
                { type: 'text', format: 'plain', text: 'Check this screenshot' },
                { type: 'attachment', attachmentId: 'pho_att_in_1' },
              ],
            },
            createdAt: '2026-12-06T07:15:00Z',
          },
        },
      },
      { seq: 42 },
    );

    await vi.waitFor(() => expect(inboundReceived).toHaveLength(1));
    expect(inboundReceived[0]!.platformId).toBe('photon:imessage:+14155550100');
    const content = inboundReceived[0]!.message.content as Record<string, unknown>;
    expect(content.senderId).toBe('photon:+14155550100');
    expect(content.text).toBe('Check this screenshot');
    expect(content.attachments).toEqual([
      {
        type: 'attachment',
        name: 'photo.png',
        mimeType: 'image/png',
        size: 5,
        data: Buffer.from('hello').toString('base64'),
      },
    ]);
    // iMessage direct chats mark the Space read via POST /spaces/{id}/read
    expect(client.projects.markSpaceRead).toHaveBeenCalledWith({
      path: { projectId: 'pho_prj_test', spaceId: 'pho_spc_dm_claudia' },
      query: { actorId: 'pho_usr_agent_line' },
      headers: { idempotencyKey: 'nanoclaw-read:pho_msg_in_42' },
    });
    expect(client.projects.sendMessage).not.toHaveBeenCalledWith(
      expect.objectContaining({
        body: expect.objectContaining({ content: { type: 'message.read' } }),
      }),
    );

    // Reconnect should subscribe from checkpoint 42, NEVER 0, and skip redelivered message id
    socket.fire('disconnect', 'transport close');
    socket.connect();
    expect(socket.subscribeCalls[1]!.payload).toEqual({ startSeq: 42, apiVersion: PHOTON_API_VERSION });
    socket.subscribeCalls[1]!.ack(null, { ok: true, apiVersion: PHOTON_API_VERSION, startSeq: 42 });

    socket.fire(
      'delivery',
      {
        apiVersion: PHOTON_API_VERSION,
        type: 'message.received',
        data: {
          object: {
            id: 'pho_msg_in_42',
            platform: 'imessage',
            sentBy: { id: 'pho_usr_claudia', handle: '+14155550100', kind: 'human' },
            receivedBy: { id: 'pho_usr_agent_line', kind: 'agent' },
            space: { id: 'pho_spc_dm_claudia', kind: 'direct' },
            content: { type: 'text', text: 'Check this screenshot' },
          },
        },
      },
      { seq: 43 },
    );
    await new Promise((r) => setTimeout(r, 30));
    expect(inboundReceived).toHaveLength(1);

    // Outbound reply reuses cached Space + agentUserId and passes deliveryId-scoped idempotency key
    const outId = await adapter.deliver('photon:imessage:+14155550100', null, {
      kind: 'chat',
      deliveryId: 'outbox-row-99',
      content: { text: 'Looks sharp!' },
      files: [{ filename: 'chart.png', data: Buffer.from([1, 2, 3, 4]) }],
    });
    expect(outId).toMatch(/^pho_msg_out_/);
    expect(client.projects.uploadAttachment).toHaveBeenCalledTimes(1);
    expect(client.projects.sendMessage).toHaveBeenCalledWith({
      path: { projectId: 'pho_prj_test' },
      headers: { idempotencyKey: 'nanoclaw-send:outbox-row-99:0' },
      body: {
        spaceId: 'pho_spc_dm_claudia',
        senderId: 'pho_usr_agent_line',
        content: { type: 'text', format: 'plain', text: 'Looks sharp!' },
      },
    });

    // ask_question + slash-command reply (/approve)
    await adapter.deliver('photon:imessage:+14155550100', null, {
      kind: 'chat',
      deliveryId: 'q-1',
      content: {
        type: 'ask_question',
        questionId: 'qid-77',
        title: 'Deploy approval',
        question: 'Proceed with deploy?',
        options: [
          { label: 'Approve', value: 'yes' },
          { label: 'Reject', value: 'no' },
        ],
      },
    });

    socket.fire(
      'delivery',
      {
        apiVersion: PHOTON_API_VERSION,
        type: 'message.received',
        data: {
          object: {
            id: 'pho_msg_in_44',
            platform: 'imessage',
            sentBy: { id: 'pho_usr_claudia', handle: '+14155550100', kind: 'human' },
            receivedBy: { id: 'pho_usr_agent_line', kind: 'agent' },
            space: { id: 'pho_spc_dm_claudia', kind: 'direct' },
            content: { type: 'text', text: '/approve' },
          },
        },
      },
      { seq: 44 },
    );

    await vi.waitFor(() => expect(actionsReceived).toHaveLength(1));
    expect(actionsReceived[0]).toEqual({
      questionId: 'qid-77',
      value: 'yes',
      userId: 'photon:+14155550100',
    });

    await adapter.teardown();
    expect(adapter.isConnected()).toBe(false);
  });

  it('warns prominently on startup when PHOTON_ALLOWED_USERS is empty', async () => {
    const warn = vi.spyOn(log, 'warn');
    try {
      const empty = await startAdapter({ allowedUsers: [] });
      expect(warn).toHaveBeenCalledWith(expect.stringContaining('PHOTON_ALLOWED_USERS IS EMPTY'));
      await empty.adapter.teardown();

      warn.mockClear();
      const configured = await startAdapter({ allowedUsers: ['+14155550100'] });
      expect(warn).not.toHaveBeenCalledWith(expect.stringContaining('PHOTON_ALLOWED_USERS IS EMPTY'));
      await configured.adapter.teardown();
    } finally {
      warn.mockRestore();
    }
  });

  it('keeps DMs from one handle on different sub-platforms apart and replies on the channel each arrived on', async () => {
    await initWiredDb(['+14155550100', 'alice@example.com']);
    const { adapter, socket, client, inbound, stateFile } = await startAdapter();

    socket.fire(
      'delivery',
      directMessage({
        id: 'pho_msg_im',
        platform: 'imessage',
        from: '+14155550100',
        spaceId: 'pho_spc_im',
        agentUserId: 'pho_usr_agent_im',
      }),
      { seq: 1 },
    );
    socket.fire(
      'delivery',
      directMessage({
        id: 'pho_msg_sms',
        platform: 'sms',
        from: '+14155550100',
        spaceId: 'pho_spc_sms',
        agentUserId: 'pho_usr_agent_sms',
      }),
      { seq: 2 },
    );
    socket.fire(
      'delivery',
      directMessage({
        id: 'pho_msg_mail',
        platform: 'email',
        from: 'alice@example.com',
        spaceId: 'pho_spc_mail',
        agentUserId: 'pho_usr_agent_mail',
      }),
      { seq: 3 },
    );
    socket.fire(
      'delivery',
      directMessage({
        id: 'pho_msg_appleid',
        platform: 'imessage',
        from: 'alice@example.com',
        spaceId: 'pho_spc_appleid',
        agentUserId: 'pho_usr_agent_im',
      }),
      { seq: 4 },
    );
    await vi.waitFor(() => expect(inbound).toHaveLength(4));
    expect(inbound.map((m) => m.platformId)).toEqual([
      'photon:imessage:+14155550100',
      'photon:sms:+14155550100',
      'photon:email:alice@example.com',
      'photon:imessage:alice@example.com',
    ]);

    // The reply to the earlier iMessage turn still goes out over iMessage
    // although an SMS from the same number arrived after it.
    const routes: Array<[string, string, string]> = [
      ['photon:imessage:+14155550100', 'pho_spc_im', 'pho_usr_agent_im'],
      ['photon:sms:+14155550100', 'pho_spc_sms', 'pho_usr_agent_sms'],
      ['photon:email:alice@example.com', 'pho_spc_mail', 'pho_usr_agent_mail'],
      ['photon:imessage:alice@example.com', 'pho_spc_appleid', 'pho_usr_agent_im'],
    ];
    for (const [platformId, spaceId, senderId] of routes) {
      await adapter.deliver(platformId, null, { kind: 'chat', content: { text: 'reply' } });
      expect(client.projects.sendMessage).toHaveBeenLastCalledWith(
        expect.objectContaining({ body: expect.objectContaining({ spaceId, senderId }) }),
      );
    }
    // Only the email conversation threads on the email message id (read receipts aside).
    const replies = vi.mocked(client.projects.sendMessage).mock.calls.filter((c) => c[0].body.content.type === 'text');
    expect(replies.map((c) => c[0].body.parentMessageId)).toEqual([undefined, undefined, 'pho_msg_mail', undefined]);

    const persisted = JSON.parse(fs.readFileSync(stateFile, 'utf8'));
    expect(persisted.conversations['photon:imessage:+14155550100'].spaceId).toBe('pho_spc_im');
    expect(persisted.conversations['photon:sms:+14155550100'].spaceId).toBe('pho_spc_sms');
    expect(persisted.conversations['+14155550100']).toBeUndefined();
    expect(persisted.conversations['alice@example.com']).toBeUndefined();

    await adapter.teardown();
  });

  it('drops the bare-handle conversation cache of a version 1 state file but keeps its cursor', () => {
    const dir = makeTempDir();
    tempDirs.push(dir);
    const stateFile = path.join(dir, 'photon-state.json');
    fs.writeFileSync(
      stateFile,
      JSON.stringify({
        projectId: 'pho_prj_test',
        cursor: 7,
        handledMessageIds: ['pho_msg_old'],
        conversations: {
          '+14155550100': { spaceId: 'pho_spc_sms', agentUserId: 'pho_usr_agent_sms', platform: 'sms' },
        },
      }),
    );

    const store = new PhotonStateStore(stateFile, 'pho_prj_test');
    expect(store.cursor).toBe(7);
    expect(store.hasHandledMessage('pho_msg_old')).toBe(true);
    expect(store.getConversation('+14155550100')).toBeUndefined();

    store.setConversation('photon:sms:+14155550100', {
      spaceId: 'pho_spc_sms',
      agentUserId: 'pho_usr_agent_sms',
      platform: 'sms',
    });
    const reloaded = new PhotonStateStore(stateFile, 'pho_prj_test');
    expect(reloaded.getConversation('photon:sms:+14155550100')?.spaceId).toBe('pho_spc_sms');
  });

  it('resolves the agent line for a cold SMS or WhatsApp Business DM from the resource with that ability', async () => {
    const { adapter, client } = await startAdapter();
    vi.mocked(client.projects.platforms.listResources).mockResolvedValue({
      resources: [
        { id: 'pho_res_sms', state: 'active', abilities: ['sms'], detail: { phoneNumber: '+14155550001' } },
        {
          id: 'pho_res_wa',
          state: 'active',
          abilities: ['whatsapp_business'],
          detail: { phoneNumber: '+14155550002' },
        },
      ],
    });

    await adapter.deliver('photon:whatsapp_business:+14155550100', null, { kind: 'chat', content: { text: 'hi' } });
    expect(client.projects.createOrGetUser).toHaveBeenCalledWith({
      path: { projectId: 'pho_prj_test' },
      body: { handle: '+14155550002', platform: 'whatsapp_business' },
    });
    expect(client.projects.createOrGetUser).not.toHaveBeenCalledWith({
      path: { projectId: 'pho_prj_test' },
      body: { handle: '+14155550001', platform: 'whatsapp_business' },
    });

    await adapter.deliver('photon:sms:+14155550100', null, { kind: 'chat', content: { text: 'hi' } });
    expect(client.projects.createOrGetUser).toHaveBeenCalledWith({
      path: { projectId: 'pho_prj_test' },
      body: { handle: '+14155550001', platform: 'sms' },
    });
    expect(client.projects.createOrGetUser).not.toHaveBeenCalledWith({
      path: { projectId: 'pho_prj_test' },
      body: { handle: '+14155550002', platform: 'sms' },
    });

    await adapter.teardown();
  });

  it('spends nothing on an unauthorized sender: no persisted route, read receipt, or attachment download', async () => {
    await initWiredDb(['+14155550100']);
    const { adapter, socket, client, inbound, stateFile } = await startAdapter();

    socket.fire(
      'delivery',
      directMessage({
        id: 'pho_msg_stranger',
        platform: 'imessage',
        from: '+14155559999',
        spaceId: 'pho_spc_stranger',
        agentUserId: 'pho_usr_agent_im',
        content: {
          type: 'group',
          parts: [
            { type: 'text', format: 'plain', text: 'Open this' },
            { type: 'attachment', attachmentId: 'pho_att_big' },
          ],
        },
      }),
      { seq: 1 },
    );
    await vi.waitFor(() => expect(JSON.parse(fs.readFileSync(stateFile, 'utf8')).cursor).toBe(1));

    expect(client.projects.sendMessage).not.toHaveBeenCalled();
    expect(client.projects.markSpaceRead).not.toHaveBeenCalled();
    expect(client.projects.getAttachment).not.toHaveBeenCalled();
    expect(client.projects.downloadAttachment).not.toHaveBeenCalled();
    const persisted = JSON.parse(fs.readFileSync(stateFile, 'utf8'));
    expect(persisted.conversations).toEqual({});
    expect(persisted.handledMessageIds).toEqual([]);

    // The router still gets the text, so it can record the drop; the adapter wires nothing itself.
    expect(inbound).toHaveLength(1);
    expect(inbound[0]!.platformId).toBe('photon:imessage:+14155559999');
    expect(inbound[0]!.content.text).toBe('Open this\n[1 attachment(s) not downloaded — sender is not authorized]');
    expect(inbound[0]!.content.attachments).toBeUndefined();
    expect(await getMessagingGroupByPlatform('photon', 'photon:imessage:+14155559999')).toBeUndefined();

    await adapter.teardown();
  });

  it('caps attachments per message and does not wait for the read receipt of an authorized sender', async () => {
    await initWiredDb(['+14155550100']);
    const { adapter, socket, client, inbound } = await startAdapter();
    vi.mocked(client.projects.markSpaceRead).mockReturnValue(new Promise(() => undefined));

    socket.fire(
      'delivery',
      directMessage({
        id: 'pho_msg_album',
        platform: 'imessage',
        from: '+14155550100',
        spaceId: 'pho_spc_im',
        agentUserId: 'pho_usr_agent_im',
        content: {
          type: 'group',
          parts: Array.from({ length: 10 }, (_unused, i) => ({ type: 'attachment', attachmentId: `pho_att_${i}` })),
        },
      }),
      { seq: 1 },
    );
    await vi.waitFor(() => expect(inbound).toHaveLength(1));

    expect(client.projects.markSpaceRead).toHaveBeenCalledTimes(1);
    expect(client.projects.sendMessage).not.toHaveBeenCalled();
    expect(client.projects.getAttachment).toHaveBeenCalledTimes(8);
    expect(inbound[0]!.content.attachments).toHaveLength(8);
    expect(inbound[0]!.content.text).toBe('[2 more attachment(s) skipped — limit is 8 per message]');

    await adapter.teardown();
  });

  it('retries a retryable subscribe refusal and stops on a fatal non-retryable one', async () => {
    const retryable = await startAdapter();
    const terminal = await startAdapter();
    vi.useFakeTimers();
    try {
      retryable.socket.fire('disconnect', 'transport close');
      retryable.socket.connect();
      retryable.socket.subscribeCalls[1]!.ack(null, {
        ok: false,
        error: { code: 'capacity', message: 'busy', fatal: true, retryable: true },
      });
      vi.advanceTimersByTime(15_000);
      expect(retryable.socket.subscribeCalls).toHaveLength(3);

      terminal.socket.fire('disconnect', 'transport close');
      terminal.socket.connect();
      terminal.socket.subscribeCalls[1]!.ack(null, {
        ok: false,
        error: {
          code: 'protocol_violation',
          reason: 'api_version_retired',
          message: 'retired',
          fatal: true,
          retryable: false,
        },
      });
      terminal.socket.fire('disconnect', 'io server disconnect');
      vi.advanceTimersByTime(10 * 60_000);
      expect(terminal.socket.subscribeCalls).toHaveLength(2);
      expect(terminal.adapter.isConnected()).toBe(false);

      await retryable.adapter.teardown();
      await terminal.adapter.teardown();
    } finally {
      vi.useRealTimers();
    }
  });

  it('threads email replies via parentMessageId, resolves cold DMs, and refreshes stale Spaces', async () => {
    await initWiredDb(['bob@example.com']);
    const dir = makeTempDir();
    tempDirs.push(dir);
    const { bundle, socket, client, FakeApiError } = buildFakeRuntime();

    const adapter = createPhotonV2Adapter(defaultTestConfig(path.join(dir, 'state.json')), async () => bundle);
    await adapter.setup({
      onInbound: async () => undefined,
      onInboundEvent: vi.fn(),
      onMetadata: vi.fn(),
      onAction: async () => 'accepted' as const,
    });
    socket.subscribeCalls[0]!.ack(null, { ok: true, apiVersion: PHOTON_API_VERSION, startSeq: 0 });

    // Inbound email populates lastMessageId
    socket.fire(
      'delivery',
      {
        apiVersion: PHOTON_API_VERSION,
        type: 'message.received',
        data: {
          object: {
            id: 'pho_msg_email_in_1',
            platform: 'email',
            sentBy: { id: 'pho_usr_e1', handle: 'bob@example.com', kind: 'human' },
            receivedBy: { id: 'pho_usr_agent_email', handle: 'bot@mail.example.com', kind: 'agent' },
            space: { id: 'pho_spc_email_bob', kind: 'direct' },
            content: { type: 'text', format: 'plain', text: 'Ping via email' },
          },
        },
      },
      { seq: 1 },
    );

    await vi.waitFor(() => expect(client.projects.sendMessage).toHaveBeenCalled());

    await adapter.deliver('photon:email:bob@example.com', null, {
      kind: 'chat',
      deliveryId: 'email-reply-1',
      content: { text: 'Pong via email' },
    });

    expect(client.projects.sendMessage).toHaveBeenLastCalledWith({
      path: { projectId: 'pho_prj_test' },
      headers: { idempotencyKey: 'nanoclaw-send:email-reply-1:0' },
      body: {
        spaceId: 'pho_spc_email_bob',
        senderId: 'pho_usr_agent_email',
        parentMessageId: 'pho_msg_email_in_1',
        content: { type: 'text', format: 'plain', text: 'Pong via email' },
      },
    });

    // Cold outbound iMessage DM (no prior inbound) resolves via shared-line assignment
    // First send fails with SPACE_NOT_FOUND to exercise stale-cache eviction & re-resolution
    let firstAttempt = true;
    vi.mocked(client.projects.sendMessage).mockImplementation(async () => {
      if (firstAttempt) {
        firstAttempt = false;
        throw new FakeApiError(404, 'SPACE_NOT_FOUND', 'Space vanished');
      }
      return { id: 'pho_msg_recovered', platform: 'imessage', status: 'accepted' };
    });

    const recoveredId = await adapter.deliver('photon:imessage:+14155550100', null, {
      kind: 'chat',
      deliveryId: 'cold-dm-1',
      content: { text: 'Hello after recovery' },
    });
    expect(recoveredId).toBe('pho_msg_recovered');
    expect(client.projects.createOrGetSpace).toHaveBeenCalledTimes(2);

    // Unsupported reaction (422 UNSUPPORTED_CONTENT) and typing (OPERATION_UNAVAILABLE) degrade cleanly
    vi.mocked(client.projects.sendMessage).mockRejectedValueOnce(
      new FakeApiError(422, 'UNSUPPORTED_CONTENT', 'Reactions unavailable'),
    );
    await expect(
      adapter.deliver('photon:imessage:+14155550100', null, {
        kind: 'chat',
        content: { operation: 'reaction', messageId: 'pho_msg_1', emoji: 'thumbs_up' },
      }),
    ).resolves.toBeUndefined();

    // Typing is sent as message content in the conversation's Space
    await adapter.setTyping?.('photon:imessage:+14155550100', null);
    expect(client.projects.sendMessage).toHaveBeenLastCalledWith({
      path: { projectId: 'pho_prj_test' },
      body: {
        spaceId: 'pho_spc_imessage_cold',
        senderId: 'pho_usr_imessage_16285550199',
        content: { type: 'typing', active: true },
      },
    });

    vi.mocked(client.projects.sendMessage).mockRejectedValueOnce(
      new FakeApiError(422, 'OPERATION_UNAVAILABLE', 'No typing on SMS'),
    );
    await expect(adapter.setTyping?.('photon:imessage:+14155550100', null)).resolves.toBeUndefined();

    await adapter.teardown();
  });

  it('idempotently wires PHOTON_ALLOWED_USERS into NanoClaw central DB', async () => {
    const db = await initSqliteTestDb();
    await runMigrations(db);

    const allowed = parseAllowedUsers('+1 (415) 555-0100, alice@example.com, telegram:778899');
    const first = await wirePhotonAllowedUsers({
      allowedUsers: allowed,
      agentGroupFolder: 'photon-test-main',
      agentName: 'PhotonBot',
    });
    expect(first).not.toBeNull();
    expect(first!.wiredPlatformIds).toEqual([
      'photon:imessage:+14155550100',
      'photon:sms:+14155550100',
      'photon:whatsapp_business:+14155550100',
      'photon:email:alice@example.com',
      'photon:imessage:alice@example.com',
      'photon:telegram:778899',
    ]);

    // Re-running is completely idempotent
    const second = await wirePhotonAllowedUsers({
      allowedUsers: allowed,
      agentGroupFolder: 'photon-test-main',
      agentName: 'PhotonBot',
    });
    expect(second!.agentGroupId).toBe(first!.agentGroupId);

    expect(await isOwner('photon:+14155550100')).toBe(true);
    expect(await isOwner('photon:alice@example.com')).toBe(true);
    expect(await isOwner('photon:telegram:778899')).toBe(true);

    for (const platformId of first!.wiredPlatformIds) {
      const mg = await getMessagingGroupByPlatform('photon', platformId);
      expect(mg).toBeDefined();
      const wirings = await getMessagingGroupAgents(mg!.id);
      expect(wirings).toHaveLength(1);
      expect(wirings[0]!.agent_group_id).toBe(first!.agentGroupId);
    }

    // Only enabled platforms get a DM conversation
    const smsOnly = await wirePhotonAllowedUsers({
      allowedUsers: ['+14155550177'],
      platforms: new Set(['sms'] as const),
      agentGroupFolder: 'photon-test-main',
      agentName: 'PhotonBot',
    });
    expect(smsOnly!.wiredPlatformIds).toEqual(['photon:sms:+14155550177']);

    // A `*` entry is rejected and wires nothing: public DMs are not supported
    await expect(
      wirePhotonAllowedUsers({ allowedUsers: ['*'], agentGroupFolder: 'photon-test-main', agentName: 'PhotonBot' }),
    ).rejects.toThrow(PHOTON_WILDCARD_REJECTED);
    expect(await isOwner('photon:*')).toBe(false);
  });
});

// ---------------------------------------------------------------------------
// Unauthorized routes, and the adapter running inside the host's registry
// ---------------------------------------------------------------------------

describe('Photon 2.0 routes of unauthorized conversations', () => {
  it('replies to an unauthorized conversation over the route it arrived on and only then persists it', async () => {
    await initWiredDb(['+14155550100']);
    const { adapter, socket, client, inbound, stateFile } = await startAdapter();

    socket.fire(
      'delivery',
      directMessage({
        id: 'pho_msg_carol',
        platform: 'email',
        from: 'carol@example.com',
        spaceId: 'pho_spc_carol',
        agentUserId: 'pho_usr_agent_mail',
      }),
      { seq: 1 },
    );
    socket.fire(
      'delivery',
      directMessage({
        id: 'pho_msg_grp_stranger',
        platform: 'imessage',
        from: '+14155559999',
        spaceId: 'pho_spc_grp',
        agentUserId: 'pho_usr_agent_grp',
        spaceKind: 'group',
      }),
      { seq: 2 },
    );
    await vi.waitFor(() => expect(inbound).toHaveLength(2));
    expect(JSON.parse(fs.readFileSync(stateFile, 'utf8')).conversations).toEqual({});

    // As after the host accepts the conversation: the reply keeps the email thread...
    await adapter.deliver('photon:email:carol@example.com', null, { kind: 'chat', content: { text: 'Welcome' } });
    expect(client.projects.sendMessage).toHaveBeenLastCalledWith(
      expect.objectContaining({
        body: expect.objectContaining({
          spaceId: 'pho_spc_carol',
          senderId: 'pho_usr_agent_mail',
          parentMessageId: 'pho_msg_carol',
        }),
      }),
    );
    // ...and a group with no authorized speaker yet is answered instead of throwing.
    await adapter.deliver('group:pho_spc_grp', null, { kind: 'chat', content: { text: 'Hi all' } });
    expect(client.projects.sendMessage).toHaveBeenLastCalledWith(
      expect.objectContaining({
        body: expect.objectContaining({ spaceId: 'pho_spc_grp', senderId: 'pho_usr_agent_grp' }),
      }),
    );
    expect(client.projects.createOrGetSpace).not.toHaveBeenCalled();

    const persisted = JSON.parse(fs.readFileSync(stateFile, 'utf8'));
    expect(persisted.conversations['photon:email:carol@example.com'].spaceId).toBe('pho_spc_carol');
    expect(persisted.conversations['group:pho_spc_grp'].spaceId).toBe('pho_spc_grp');

    await adapter.teardown();
  });

  it('keeps the routes of only the 64 most recent unauthorized conversations', async () => {
    await initWiredDb(['+14155550100']);
    const { adapter, socket, inbound } = await startAdapter();

    for (let i = 0; i <= 64; i++) {
      socket.fire(
        'delivery',
        directMessage({
          id: `pho_msg_g${i}`,
          platform: 'imessage',
          from: '+14155559999',
          spaceId: `pho_spc_g${i}`,
          agentUserId: 'pho_usr_agent_grp',
          spaceKind: 'group',
        }),
        { seq: i + 1 },
      );
    }
    await vi.waitFor(() => expect(inbound).toHaveLength(65));

    await expect(adapter.deliver('group:pho_spc_g0', null, { kind: 'chat', content: { text: 'x' } })).rejects.toThrow(
      /no cached sender identity/,
    );
    await expect(adapter.deliver('group:pho_spc_g64', null, { kind: 'chat', content: { text: 'x' } })).resolves.toMatch(
      /^pho_msg_out_/,
    );

    await adapter.teardown();
  });
});

describe('Photon 2.0 adapter inside the host', () => {
  afterEach(async () => {
    await teardownChannelAdapters();
  });

  /**
   * Start the adapter through the host's channel registry, so ensureUserDm and
   * the delivery bridge find it. `route` hands inbound messages to the router.
   */
  async function startHostAdapter(opts: { route?: boolean } = {}) {
    const dir = makeTempDir();
    tempDirs.push(dir);
    const runtime = buildFakeRuntime();
    const adapter = createPhotonV2Adapter(
      defaultTestConfig(path.join(dir, 'photon-state.json')),
      async () => runtime.bundle,
    );
    registerChannelAdapter('photon', { factory: () => adapter, defaults: PHOTON_DEFAULTS });

    const events: InboundEvent[] = [];
    const routed: Array<Promise<void>> = [];
    const actions: Array<{ questionId: string; value: string; userId: string }> = [];
    await initChannelAdapters((a): ChannelSetup => ({
      onInbound: (platformId, threadId, message) => {
        const event: InboundEvent = {
          channelType: a.channelType,
          instance: a.channelType,
          platformId,
          threadId,
          message: {
            id: message.id,
            kind: message.kind,
            content: JSON.stringify(message.content),
            timestamp: message.timestamp,
            isMention: message.isMention,
            isGroup: message.isGroup,
          },
        };
        events.push(event);
        if (opts.route) routed.push(routeInbound(event));
      },
      onInboundEvent: vi.fn(),
      onMetadata: vi.fn(),
      onAction: async (questionId, value, userId) => {
        actions.push({ questionId, value, userId });
        return 'accepted' as const;
      },
    }));
    runtime.socket.subscribeCalls[0]!.ack(null, { ok: true, apiVersion: PHOTON_API_VERSION, startSeq: 0 });
    return { adapter, events, routed, actions, ...runtime };
  }

  it("delivers host approval cards to the owner's inbound DM id, where a /approve reply answers them", async () => {
    await initWiredDb(['+14155550100']);
    const { socket, actions } = await startHostAdapter();

    const ownerInbound = directMessage({
      id: 'pho_msg_owner_reply',
      platform: 'imessage',
      from: '+14155550100',
      spaceId: 'pho_spc_owner',
      agentUserId: 'pho_usr_agent_im',
      content: { type: 'text', format: 'plain', text: '/approve' },
    });
    const mg = await ensureUserDm('photon:+14155550100');
    expect(mg?.platform_id).toBe(parsePhotonInboundEvent(ownerInbound)!.platformId);
    expect(mg?.platform_id).toBe('photon:imessage:+14155550100');

    await createChannelDeliveryAdapter().deliver(
      'photon',
      mg!.platform_id,
      null,
      'chat',
      JSON.stringify({
        type: 'ask_question',
        questionId: 'approval-1',
        title: 'New sender',
        question: 'Allow them?',
        options: [
          { label: 'Approve', value: 'approve' },
          { label: 'Reject', value: 'reject' },
          { label: 'Reject with reason…', value: 'reject_with_reason' },
        ],
      }),
      undefined,
      'photon',
      'card-1',
    );

    socket.fire('delivery', ownerInbound, { seq: 1 });
    await vi.waitFor(() => expect(actions).toHaveLength(1));
    expect(actions[0]).toEqual({ questionId: 'approval-1', value: 'approve', userId: 'photon:+14155550100' });
  });

  it('answers an approval card from a typeable command, with or without trailing text', async () => {
    expect(optionToCommand('Reject with reason…')).toBe('/reject-with-reason');
    expect(optionToCommand('Approve')).toBe('/approve');

    await initWiredDb(['+14155550100']);
    const { socket, actions } = await startHostAdapter();
    const mg = await ensureUserDm('photon:+14155550100');
    await createChannelDeliveryAdapter().deliver(
      'photon',
      mg!.platform_id,
      null,
      'chat',
      JSON.stringify({
        type: 'ask_question',
        questionId: 'approval-2',
        title: 'Install packages',
        question: 'Allow ffmpeg?',
        options: [
          { label: 'Approve', value: 'approve' },
          { label: 'Reject with reason…', value: 'reject_with_reason' },
        ],
      }),
      undefined,
      'photon',
      'card-2',
    );

    socket.fire(
      'delivery',
      directMessage({
        id: 'pho_msg_owner_reason',
        platform: 'imessage',
        from: '+14155550100',
        spaceId: 'pho_spc_owner',
        agentUserId: 'pho_usr_agent_im',
        content: { type: 'text', format: 'plain', text: '/Reject-with-reason too big' },
      }),
      { seq: 1 },
    );
    await vi.waitFor(() => expect(actions).toHaveLength(1));
    expect(actions[0]).toEqual({
      questionId: 'approval-2',
      value: 'reject_with_reason',
      userId: 'photon:+14155550100',
    });
  });

  it('opens the owner DM on a platform the owner has already written on', async () => {
    await initWiredDb(['+14155550100']);
    const { adapter, socket, events } = await startHostAdapter();
    expect(await adapter.openDM!('+14155550100')).toBe('photon:imessage:+14155550100');

    socket.fire(
      'delivery',
      directMessage({
        id: 'pho_msg_owner_sms',
        platform: 'sms',
        from: '+14155550100',
        spaceId: 'pho_spc_owner_sms',
        agentUserId: 'pho_usr_agent_sms',
      }),
      { seq: 1 },
    );
    await vi.waitFor(() => expect(events).toHaveLength(1));
    expect(await adapter.openDM!('+14155550100')).toBe('photon:sms:+14155550100');
    expect(await adapter.openDM!('telegram:778899')).toBe('photon:telegram:778899');
  });

  it('repoints a bare-handle user_dms row left by an earlier install at the owner DM', async () => {
    await initWiredDb(['+14155550100']);
    const now = new Date().toISOString();
    await createMessagingGroup({
      id: 'mg-bare-owner',
      channel_type: 'photon',
      platform_id: '+14155550100',
      name: 'old owner DM',
      is_group: 0,
      unknown_sender_policy: 'strict',
      created_at: now,
    });
    await upsertUserDm({
      user_id: 'photon:+14155550100',
      channel_type: 'photon',
      messaging_group_id: 'mg-bare-owner',
      resolved_at: now,
    });

    await wirePhotonAllowedUsers({
      allowedUsers: ['+14155550100'],
      agentGroupFolder: 'photon-test-main',
      agentName: 'PhotonBot',
    });
    expect((await ensureUserDm('photon:+14155550100'))?.platform_id).toBe('photon:imessage:+14155550100');
  });

  it('records an unknown sender as dropped and sends the owner no approval card', async () => {
    await initWiredDb(['+14155550100']);
    const { socket, client, events, routed } = await startHostAdapter({ route: true });
    setDeliveryAdapter(createChannelDeliveryAdapter());

    socket.fire(
      'delivery',
      directMessage({
        id: 'pho_msg_unknown',
        platform: 'imessage',
        from: '+14155559999',
        spaceId: 'pho_spc_unknown',
        agentUserId: 'pho_usr_agent_im',
      }),
      { seq: 1 },
    );
    await vi.waitFor(() => expect(routed).toHaveLength(1));
    await routed[0];

    const platformId = 'photon:imessage:+14155559999';
    const dropped = await getDb().get(
      'SELECT reason FROM unregistered_senders WHERE channel_type = ? AND platform_id = ?',
      'photon',
      platformId,
    );
    expect(dropped).toEqual({ reason: 'no_agent_wired' });

    // The router fires the channel-request gate without awaiting it; run the
    // same request to completion here.
    const mg = await getMessagingGroupByPlatform('photon', platformId);
    await requestChannelApproval({ messagingGroupId: mg!.id, event: events[0]! });

    expect(client.projects.sendMessage).not.toHaveBeenCalled();
    expect(await getDb().get('SELECT COUNT(*) AS c FROM pending_channel_approvals')).toEqual({ c: 0 });
  });

  it('uses markSpaceRead on iMessage DMs, skips it on iMessage groups, and keeps message.read on other platforms', async () => {
    await initWiredDb(['+14155550100']);
    const { socket, client } = await startHostAdapter();

    // Wire an iMessage group so it counts as authorized
    const now = new Date().toISOString();
    await createMessagingGroup({
      id: 'mg-imsg-group',
      channel_type: 'photon',
      platform_id: 'group:pho_spc_imsg_grp',
      name: 'iMessage Group',
      is_group: 1,
      unknown_sender_policy: 'public',
      created_at: now,
    });
    const ag = (await getDb().get('SELECT id FROM agent_groups LIMIT 1')) as { id: string };
    await getDb().run(
      'INSERT INTO messaging_group_agents (messaging_group_id, agent_group_id, engage_mode, engage_pattern, session_mode, priority, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)',
      'mg-imsg-group',
      ag.id,
      'pattern',
      '.',
      'shared',
      0,
      now,
    );

    // iMessage group: neither markSpaceRead nor message.read is sent
    socket.fire(
      'delivery',
      {
        apiVersion: PHOTON_API_VERSION,
        type: 'message.received',
        data: {
          object: {
            id: 'pho_msg_grp_1',
            platform: 'imessage',
            sentBy: { id: 'pho_usr_h1', handle: '+14155550100', kind: 'human' },
            receivedBy: { id: 'pho_usr_agent_im', kind: 'agent' },
            space: { id: 'pho_spc_imsg_grp', kind: 'group' },
            content: { type: 'text', text: 'hi group' },
          },
        },
      },
      { seq: 1 },
    );

    // WhatsApp Business DM: still sends message.read with parentMessageId
    socket.fire(
      'delivery',
      directMessage({
        id: 'pho_msg_wa_1',
        platform: 'whatsapp_business',
        from: '+14155550100',
        spaceId: 'pho_spc_wa_dm',
        agentUserId: 'pho_usr_agent_wa',
      }),
      { seq: 2 },
    );

    await vi.waitFor(() =>
      expect(client.projects.sendMessage).toHaveBeenCalledWith({
        path: { projectId: 'pho_prj_test' },
        headers: { idempotencyKey: 'nanoclaw-read:pho_msg_wa_1' },
        body: {
          spaceId: 'pho_spc_wa_dm',
          senderId: 'pho_usr_agent_wa',
          parentMessageId: 'pho_msg_wa_1',
          content: { type: 'message.read' },
        },
      }),
    );
    expect(client.projects.markSpaceRead).not.toHaveBeenCalled();
  });

  it('serializes typing ahead of concurrent replies and sends typing active=false only when stopped without a reply', async () => {
    await initWiredDb(['+14155550100']);
    const dir = makeTempDir();
    tempDirs.push(dir);
    const { bundle, socket, client } = buildFakeRuntime();

    const order: string[] = [];
    let releaseTyping!: () => void;
    let releaseReply!: () => void;

    vi.mocked(client.projects.sendMessage).mockImplementation(async ({ body }) => {
      const type = String(body.content.type ?? '');
      if (type === 'typing') {
        const active = body.content.active === true;
        order.push(active ? 'typing:true:start' : 'typing:false');
        if (active && order.filter((e) => e === 'typing:true:start').length === 1) {
          await new Promise<void>((resolve) => {
            releaseTyping = resolve;
          });
          order.push('typing:true:done');
        }
      } else if (type === 'text') {
        order.push('text:start');
        await new Promise<void>((resolve) => {
          releaseReply = resolve;
        });
        order.push('text:done');
      }
      return { id: 'pho_msg_out_1', platform: 'imessage', status: 'dispatched' };
    });

    const adapter = createPhotonV2Adapter(defaultTestConfig(path.join(dir, 'state.json')), async () => bundle);
    await adapter.setup({
      onInbound: vi.fn().mockResolvedValue(undefined),
      onInboundEvent: vi.fn(),
      onMetadata: vi.fn(),
      onAction: vi.fn().mockResolvedValue('accepted'),
    });
    socket.subscribeCalls[0]!.ack(null, { ok: true, apiVersion: PHOTON_API_VERSION, startSeq: 0 });

    // Seed the conversation via inbound DM
    socket.fire(
      'delivery',
      directMessage({
        id: 'pho_msg_in_1',
        platform: 'imessage',
        from: '+14155550100',
        spaceId: 'pho_spc_dm_1',
        agentUserId: 'pho_usr_agent_im',
      }),
      { seq: 1 },
    );
    await vi.waitFor(() => expect(client.projects.markSpaceRead).toHaveBeenCalledTimes(1));

    const platformId = 'photon:imessage:+14155550100';

    // 1. Typing starts, then a fast reply arrives while typing is still in flight.
    const typingPromise = adapter.setTyping!(platformId, null);
    await vi.waitFor(() => expect(order).toEqual(['typing:true:start']));

    const deliverPromise = adapter.deliver(platformId, null, {
      kind: 'chat',
      deliveryId: 'd-1',
      content: { text: 'Quick error reply' },
    });
    await Promise.resolve();
    // Reply must wait for the in-flight typing request before hitting Photon.
    expect(order).toEqual(['typing:true:start']);

    releaseTyping();
    await typingPromise;
    await vi.waitFor(() => expect(order).toEqual(['typing:true:start', 'typing:true:done', 'text:start']));

    // An overlapping typing refresh during an active delivery is dropped.
    await adapter.setTyping!(platformId, null);
    expect(order).toEqual(['typing:true:start', 'typing:true:done', 'text:start']);

    releaseReply();
    await deliverPromise;
    expect(order).toEqual(['typing:true:start', 'typing:true:done', 'text:start', 'text:done']);

    // 2. Stopping typing AFTER a reply already landed is a no-op (no typing:false).
    await adapter.stopTyping!(platformId, null);
    expect(order).toEqual(['typing:true:start', 'typing:true:done', 'text:start', 'text:done']);

    // 3. Starting typing and stopping WITHOUT a reply sends typing active=false.
    await adapter.setTyping!(platformId, null);
    await adapter.stopTyping!(platformId, null);
    expect(order).toEqual([
      'typing:true:start',
      'typing:true:done',
      'text:start',
      'text:done',
      'typing:true:start',
      'typing:false',
    ]);

    await adapter.teardown();
  });
});

// ---------------------------------------------------------------------------
// Real SDK contract smoke check (auto-skips when packages aren't installed yet)
// ---------------------------------------------------------------------------

describe('installed @photon-ai/api + socket.io-client contract', () => {
  it('exposes expected Photon 2.0 SDK methods and Socket.IO client factory', async () => {
    let apiMod: Record<string, unknown> | null = null;
    let socketMod: Record<string, unknown> | null = null;
    try {
      const apiSpec = `@photon-ai/api/${PHOTON_API_VERSION}`;
      const socketSpec = 'socket.io-client';
      apiMod = (await import(apiSpec)) as Record<string, unknown>;
      socketMod = (await import(socketSpec)) as Record<string, unknown>;
    } catch (_err) {
      return; // Not installed in bare trunk test runs
    }

    expect(typeof apiMod.Photon).toBe('function');
    expect(typeof socketMod.io).toBe('function');
    const Ctor = apiMod.Photon as new (opts: Record<string, unknown>) => PhotonSdkClient;
    const instance = new Ctor({
      headers: { Authorization: 'Bearer pho_sk_smoke', 'Photon-Version': PHOTON_API_VERSION },
    });
    expect(typeof instance.projects.sendMessage).toBe('function');
    expect(typeof instance.projects.markSpaceRead).toBe('function');
    expect(typeof instance.projects.uploadAttachment).toBe('function');
    expect(typeof instance.projects.downloadAttachment).toBe('function');
  });
});
