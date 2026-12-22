#!/usr/bin/env tsx
/**
 * Photon 2.0 setup & wiring helper for NanoClaw (/add-photon).
 *
 * Subcommands:
 *   pnpm exec tsx scripts/photon-v2-setup.ts verify
 *     Validates PHOTON_PROJECT_ID and PHOTON_API_KEY against Photon 2.0
 *     (using the channel API date), prints active channels/lines and shared
 *     iMessage opt-in state, warns on legacy 1.0 PHOTON_PROJECT_SECRET, and
 *     fails when PHOTON_ALLOWED_USERS is empty.
 *
 *   pnpm exec tsx scripts/photon-v2-setup.ts wire [--allow +14155550100,...] [--folder main] [--agent-name NanoClaw]
 *     Idempotently wires PHOTON_ALLOWED_USERS (or --allow handles) into
 *     NanoClaw's central DB (data/v2.db) as owner DM conversations, one per
 *     enabled Photon platform each handle can arrive on. Fails when no handle
 *     is given.
 */
import { existsSync, realpathSync } from 'node:fs';
import { pathToFileURL } from 'node:url';

import '../src/channels/index.js';
import {
  loadPhotonApi,
  normalizePhotonOrigin,
  parseAllowedUsers,
  parseConfiguredPlatforms,
  PHOTON_API_VERSION,
  wirePhotonAllowedUsers,
  type PhotonApiModule,
  type PhotonAssignmentItem,
  type PhotonResourceItem,
} from '../src/channels/photon.js';
import { CENTRAL_DB_PATH } from '../src/config.js';
import { closeDb, initDb } from '../src/db/connection.js';
import { runMigrations } from '../src/db/migrations/index.js';
import { readEnvFile } from '../src/env.js';

export interface VerifyPhotonOptions {
  projectId: string;
  apiKey: string;
  origin?: string;
  legacySecret?: string;
  loadApi?: () => Promise<PhotonApiModule>;
}

export interface VerifyPhotonSummary {
  projectId: string;
  projectName: string;
  origin: string;
  activeResources: Array<{ id: string; abilities: string[]; phoneNumber?: string; domain?: string }>;
  imessageAssignments: Array<{ handle: string; assignedPhoneNumber: string; optInState: string }>;
}

export function validatePhotonV2Credentials(input: { projectId?: string; apiKey?: string; legacySecret?: string }): {
  projectId: string;
  apiKey: string;
} {
  const projectId = (input.projectId ?? '').trim();
  const apiKey = (input.apiKey ?? '').trim();
  const legacySecret = (input.legacySecret ?? '').trim();

  if (!apiKey && legacySecret) {
    throw new Error(
      'Detected Photon 1.0 PHOTON_PROJECT_SECRET without PHOTON_API_KEY. ' +
        'Photon 2.0 uses a project API key (pho_sk_...) and project ID (pho_prj_...) from https://app.beta.photon.codes.',
    );
  }
  if (!projectId) {
    throw new Error('Missing PHOTON_PROJECT_ID (expected pho_prj_...) in .env or environment.');
  }
  if (!projectId.startsWith('pho_prj_')) {
    throw new Error(`Invalid PHOTON_PROJECT_ID "${projectId}": Photon 2.0 project IDs start with "pho_prj_".`);
  }
  if (!apiKey) {
    throw new Error('Missing PHOTON_API_KEY (expected pho_sk_...) in .env or environment.');
  }
  if (!apiKey.startsWith('pho_sk_') && !apiKey.startsWith('pho_ask_')) {
    throw new Error('Invalid PHOTON_API_KEY: expected a Photon 2.0 project API key starting with "pho_sk_".');
  }
  return { projectId, apiKey };
}

export async function verifyPhotonProject(opts: VerifyPhotonOptions): Promise<VerifyPhotonSummary> {
  const { projectId, apiKey } = validatePhotonV2Credentials(opts);
  const origin = normalizePhotonOrigin(opts.origin);
  const apiMod = await (opts.loadApi ?? loadPhotonApi)();
  const photon = new apiMod.Photon({
    baseUrl: origin,
    headers: {
      Authorization: `Bearer ${apiKey}`,
      'Photon-Version': PHOTON_API_VERSION,
    },
  });

  const project = await photon.projects.get({ path: { projectId } });

  const resources: PhotonResourceItem[] = [];
  let pageToken: string | undefined;
  try {
    do {
      const page = await photon.projects.platforms.listResources({
        path: { projectId },
        ...(pageToken ? { query: { pageToken } } : {}),
      });
      resources.push(...page.resources);
      pageToken = page.nextPageToken;
    } while (pageToken);
  } catch (_err) {
    // Key may have project:read without platforms:read; project.get already proved auth.
  }

  const assignments: PhotonAssignmentItem[] = [];
  pageToken = undefined;
  try {
    do {
      const page = await photon.projects.platforms.imessage.assignments.list({
        path: { projectId },
        ...(pageToken ? { query: { pageToken } } : {}),
      });
      assignments.push(...page.assignments.filter((a) => !a.releasedAt && a.platform === 'imessage'));
      pageToken = page.nextPageToken;
    } while (pageToken);
  } catch (_err) {
    // Ignore when iMessage shared-line assignments are not enabled or out of scope.
  }

  return {
    projectId: project.projectId,
    projectName: project.name,
    origin,
    activeResources: resources
      .filter((r) => r.state === 'active')
      .map((r) => ({
        id: r.id,
        abilities: r.abilities,
        phoneNumber: typeof r.detail?.phoneNumber === 'string' ? r.detail.phoneNumber : undefined,
        domain: typeof r.detail?.domain === 'string' ? r.detail.domain : undefined,
      })),
    imessageAssignments: assignments.map((a) => ({
      handle: a.handle,
      assignedPhoneNumber: a.assignedPhoneNumber,
      optInState: a.optIn?.state ?? 'unknown',
    })),
  };
}

/**
 * PHOTON_ALLOWED_USERS is required: with no owner handle wired, NanoClaw drops
 * every inbound Photon message. Throws on an empty list and on a `*` entry.
 */
export function requireAllowedUsers(raw: string | undefined): string[] {
  const allowedUsers = parseAllowedUsers(raw);
  if (allowedUsers.length === 0) {
    throw new Error(
      'PHOTON_ALLOWED_USERS is required but empty, so every inbound Photon message would be dropped. ' +
        'Set it in .env to the handle(s) you will message the agent from — E.164 phone (+14155550100), ' +
        'email (you@example.com), or telegram:<user_id>, comma-separated — then re-run this command.',
    );
  }
  return allowedUsers;
}

function parseFlag(argv: string[], flag: string): string | undefined {
  const idx = argv.indexOf(flag);
  return idx >= 0 && idx + 1 < argv.length ? argv[idx + 1] : undefined;
}

async function main(): Promise<void> {
  const argv = process.argv.slice(2);
  const sub = argv[0] ?? 'verify';
  const env = readEnvFile([
    'PHOTON_PROJECT_ID',
    'PHOTON_API_KEY',
    'PHOTON_PROJECT_SECRET',
    'PHOTON_API_ORIGIN',
    'PHOTON_PLATFORMS',
    'PHOTON_ALLOWED_USERS',
  ]);

  if (sub === 'verify') {
    const summary = await verifyPhotonProject({
      projectId: process.env.PHOTON_PROJECT_ID ?? env.PHOTON_PROJECT_ID ?? '',
      apiKey: process.env.PHOTON_API_KEY ?? env.PHOTON_API_KEY ?? '',
      origin: process.env.PHOTON_API_ORIGIN ?? env.PHOTON_API_ORIGIN,
      legacySecret: process.env.PHOTON_PROJECT_SECRET ?? env.PHOTON_PROJECT_SECRET,
    });

    console.log(`Photon 2.0 project verified: ${summary.projectName} (${summary.projectId})`);
    if (summary.activeResources.length > 0) {
      for (const r of summary.activeResources) {
        const label = r.phoneNumber ?? r.domain ?? r.id;
        console.log(`  Active resource: ${label} [${r.abilities.join(', ')}]`);
      }
    }
    if (summary.imessageAssignments.length > 0) {
      for (const a of summary.imessageAssignments) {
        console.log(`  iMessage shared line: ${a.handle} -> ${a.assignedPhoneNumber} (opt-in: ${a.optInState})`);
        if (a.optInState === 'pending') {
          console.log(
            `    Action needed: send one iMessage from ${a.handle} to ${a.assignedPhoneNumber} to complete opt-in.`,
          );
        }
      }
    }
    const allowedUsers = requireAllowedUsers(process.env.PHOTON_ALLOWED_USERS ?? env.PHOTON_ALLOWED_USERS);
    console.log(`  Owner handles (PHOTON_ALLOWED_USERS): ${allowedUsers.join(', ')}`);
    return;
  }

  if (sub === 'wire') {
    const allowedUsers = requireAllowedUsers(
      parseFlag(argv, '--allow') ?? process.env.PHOTON_ALLOWED_USERS ?? env.PHOTON_ALLOWED_USERS,
    );
    const platforms = parseConfiguredPlatforms(process.env.PHOTON_PLATFORMS ?? env.PHOTON_PLATFORMS);
    const folder = parseFlag(argv, '--folder');
    const agentName = parseFlag(argv, '--agent-name');

    const db = await initDb(CENTRAL_DB_PATH);
    try {
      await runMigrations(db);
      const res = await wirePhotonAllowedUsers({ allowedUsers, platforms, agentGroupFolder: folder, agentName });
      if (!res || res.wiredPlatformIds.length === 0) {
        throw new Error(
          `No Photon DM conversation wired: none of ${allowedUsers.join(', ')} can arrive on the enabled ` +
            `PHOTON_PLATFORMS (${[...platforms].join(', ')}).`,
        );
      }
      console.log(
        `Wired ${res.wiredPlatformIds.length} Photon DM conversation(s) to agent group ${res.agentGroupId}: ${res.wiredPlatformIds.join(', ')}`,
      );
    } finally {
      await closeDb();
    }
    return;
  }

  throw new Error(`Unknown subcommand "${sub}" (expected "verify" or "wire")`);
}

if (
  process.argv[1] &&
  existsSync(process.argv[1]) &&
  import.meta.url === pathToFileURL(realpathSync(process.argv[1])).href
) {
  main().catch((err) => {
    console.error(err instanceof Error ? err.message : String(err));
    process.exitCode = 1;
  });
}
