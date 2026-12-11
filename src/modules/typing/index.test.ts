/**
 * Typing-refresh instance forwarding tests.
 *
 * Three tick sites can fire setTyping — the immediate tick on a new
 * refresher, the 4s interval tick, and the immediate re-trigger when
 * startTypingRefresh is called for an already-refreshing session. All three
 * must forward the adapter instance, or a named instance's typing indicator
 * fires through the wrong bot.
 */
import { describe, it, expect, afterEach, beforeEach, vi } from 'vitest';

vi.mock('../../config.js', async () => {
  const actual = await vi.importActual('../../config.js');
  return { ...actual, DATA_DIR: '/tmp/nanoclaw-test-typing' };
});

import { pauseTypingRefreshAfterDelivery, setTypingAdapter, startTypingRefresh, stopTypingRefresh } from './index.js';

type Call = { channelType: string; platformId: string; threadId: string | null; instance?: string };

function captureAdapter() {
  const calls: Call[] = [];
  const stops: Call[] = [];
  setTypingAdapter({
    async setTyping(channelType, platformId, threadId, instance) {
      calls.push({ channelType, platformId, threadId, instance });
    },
    async stopTyping(channelType, platformId, threadId, instance) {
      stops.push({ channelType, platformId, threadId, instance });
    },
  });
  return { calls, stops };
}

beforeEach(() => {
  vi.useFakeTimers();
});

afterEach(() => {
  stopTypingRefresh('sess-1');
  vi.useRealTimers();
});

describe('startTypingRefresh — instance forwarding', () => {
  it('immediate tick passes the instance to the adapter', async () => {
    const { calls } = captureAdapter();
    void startTypingRefresh('sess-1', 'ag-1', 'slack', 'slack:C1', null, 'slack-tester');
    await vi.advanceTimersByTimeAsync(0);
    expect(calls).toHaveLength(1);
    expect(calls[0]).toEqual({
      channelType: 'slack',
      platformId: 'slack:C1',
      threadId: null,
      instance: 'slack-tester',
    });
  });

  it('interval ticks inside the grace window pass the stored entry instance', async () => {
    const { calls } = captureAdapter();
    void startTypingRefresh('sess-1', 'ag-1', 'slack', 'slack:C1', 'T1', 'slack-tester');
    await vi.advanceTimersByTimeAsync(0);
    calls.length = 0;

    // Two 4s ticks — well inside the 15s grace window, so they fire
    // unconditionally (no heartbeat file needed) from the stored entry.
    await vi.advanceTimersByTimeAsync(8_500);
    expect(calls.length).toBeGreaterThanOrEqual(2);
    for (const c of calls) {
      expect(c.instance).toBe('slack-tester');
      expect(c.threadId).toBe('T1');
    }
  });

  it('re-trigger on an active session passes (and stores) the new instance', async () => {
    const { calls } = captureAdapter();
    void startTypingRefresh('sess-1', 'ag-1', 'slack', 'slack:C1', null, 'slack-tester');
    await vi.advanceTimersByTimeAsync(0);
    calls.length = 0;

    // Second call for the same session: immediate tick with the new value.
    void startTypingRefresh('sess-1', 'ag-1', 'slack', 'slack:C1', null, 'slack-worker');
    await vi.advanceTimersByTimeAsync(0);
    expect(calls).toHaveLength(1);
    expect(calls[0].instance).toBe('slack-worker');

    // And the stored entry was updated — subsequent interval ticks carry it.
    calls.length = 0;
    await vi.advanceTimersByTimeAsync(4_500);
    expect(calls.length).toBeGreaterThanOrEqual(1);
    expect(calls[calls.length - 1].instance).toBe('slack-worker');
  });

  it('re-trigger with a changed address updates the whole entry — interval ticks stay self-consistent', async () => {
    const { calls } = captureAdapter();
    void startTypingRefresh('sess-1', 'ag-1', 'slack', 'slack:C1', 'T1', 'slack-tester');
    await vi.advanceTimersByTimeAsync(0);
    calls.length = 0;

    // Same session re-triggered from a different platform and chat
    // (agent-shared sessions span messaging groups). The stored entry must
    // not tear: keeping the old address with the new instance would hand a
    // telegram platformId to the slack-tester adapter on the next tick.
    void startTypingRefresh('sess-1', 'ag-1', 'telegram', 'tg:99', null, 'telegram');
    await vi.advanceTimersByTimeAsync(0);
    expect(calls).toHaveLength(1);
    expect(calls[0]).toEqual({
      channelType: 'telegram',
      platformId: 'tg:99',
      threadId: null,
      instance: 'telegram',
    });

    // Interval ticks fire from the stored entry — all four fields must
    // have moved together.
    calls.length = 0;
    await vi.advanceTimersByTimeAsync(4_500);
    expect(calls.length).toBeGreaterThanOrEqual(1);
    for (const c of calls) {
      expect(c).toEqual({
        channelType: 'telegram',
        platformId: 'tg:99',
        threadId: null,
        instance: 'telegram',
      });
    }
  });
});

describe('typing lifecycle — delivery pause, grace window, and stopTyping', () => {
  it('ends the cold-start grace window on delivery so a fast reply does not re-trigger typing at t=12s', async () => {
    const { calls, stops } = captureAdapter();
    await startTypingRefresh('sess-1', 'ag-1', 'photon', 'photon:imessage:+14155550100', null, 'photon');
    expect(calls).toHaveLength(1);
    calls.length = 0;

    // Fast reply at t=1s (e.g. instant quota error): pause for 10s (until t=11s).
    await vi.advanceTimersByTimeAsync(1_000);
    pauseTypingRefreshAfterDelivery('sess-1');

    // Advance past t=11s (still inside the original 15s grace window at t=12s)
    // and well beyond it. With no fresh heartbeat, typing must NEVER re-fire.
    await vi.advanceTimersByTimeAsync(16_000);
    expect(calls).toHaveLength(0);
    expect(stops).toHaveLength(1);
    expect(stops[0]).toEqual({
      channelType: 'photon',
      platformId: 'photon:imessage:+14155550100',
      threadId: null,
      instance: 'photon',
    });
  });

  it('calls stopTyping when stopped explicitly or when idle past the grace window', async () => {
    const { stops } = captureAdapter();
    await startTypingRefresh('sess-1', 'ag-1', 'photon', 'photon:imessage:+14155550100', null, 'photon');
    stopTypingRefresh('sess-1');
    await vi.advanceTimersByTimeAsync(0);
    expect(stops).toHaveLength(1);

    // Second run expires naturally after the 15s grace window with no heartbeat.
    stops.length = 0;
    await startTypingRefresh('sess-1', 'ag-1', 'photon', 'photon:imessage:+14155550100', null, 'photon');
    await vi.advanceTimersByTimeAsync(16_500);
    expect(stops).toHaveLength(1);
  });

  it('startTypingRefresh resolves only after the initial setTyping call settles', async () => {
    let resolveTyping!: () => void;
    const order: string[] = [];
    setTypingAdapter({
      setTyping() {
        order.push('typing:start');
        return new Promise<void>((resolve) => {
          resolveTyping = () => {
            order.push('typing:done');
            resolve();
          };
        });
      },
    });

    const p = startTypingRefresh('sess-1', 'ag-1', 'photon', 'photon:imessage:+14155550100', null, 'photon');
    let settled = false;
    void p.then(() => {
      settled = true;
    });
    await Promise.resolve();
    expect(order).toEqual(['typing:start']);
    expect(settled).toBe(false);

    resolveTyping();
    await p;
    expect(order).toEqual(['typing:start', 'typing:done']);
    expect(settled).toBe(true);
  });
});
