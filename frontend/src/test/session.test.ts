import { afterEach, describe, expect, it, vi } from 'vitest';
import { idleExpired, watchForIdle } from '../auth/idle';
import { loadActingAs, loadDevSession, safeReturnTo, saveActivity, viewAs } from '../auth/session';

describe('console session', () => {
  afterEach(() => { vi.useRealTimers(); });

  it('discards legacy operator scope without a reason and malformed dev credentials', () => {
    sessionStorage.setItem('auditflow.actingAs', '"someone-else"');
    localStorage.setItem('auditflow.devSession', '{"customerId":"me","operator":"false"}');
    expect(loadActingAs()).toBeNull();
    expect(loadDevSession()).toBeNull();
  });

  it('defaults legacy operator sessions to auditor and rejects combined customer role values', () => {
    localStorage.setItem('auditflow.devSession', '{"customerId":"me","operator":true}');
    expect(loadDevSession()).toEqual({ customerId: 'me', operator: true, role: 'auditor' });
    localStorage.setItem('auditflow.devSession', '{"customerId":"me","operator":false,"role":"admin,operator"}');
    expect(loadDevSession()).toBeNull();
  });

  it('accepts only nonblank bounded reasons', () => {
    expect(viewAs('acme', ' Help #12 ')).toEqual({ customerId: 'acme', reason: 'Help #12' });
    for (const reason of ['   ', 'a'.repeat(201), 'ticket\r\nother']) {
      expect(() => viewAs('acme', reason)).toThrow();
    }
  });

  it('preserves dashboard filters and refuses external redirects', () => {
    expect(safeReturnTo('/alerts?range=30d')).toBe('/alerts?range=30d');
    for (const path of ['//example.com', 'https://example.com', '/\\example.com', '/a/..//example.com', 1]) {
      expect(safeReturnTo(path)).toBe('/dashboard');
    }
  });

  it('only user input extends the deadline', () => {
    vi.useFakeTimers();
    const signOut = vi.fn();
    const stop = watchForIdle(1, signOut);
    vi.advanceTimersByTime(30_000);
    window.dispatchEvent(new Event('keydown'));
    vi.advanceTimersByTime(59_999);
    window.dispatchEvent(new Event('focus'));
    expect(signOut).not.toHaveBeenCalled();
    vi.advanceTimersByTime(1);
    expect(signOut).toHaveBeenCalledOnce();
    stop();
  });

  it('rejects a stale tab on wake, before its first input can reset the deadline', () => {
    vi.useFakeTimers();
    const signOut = vi.fn();
    const stop = watchForIdle(30, signOut);
    vi.setSystemTime(Date.now() + 31 * 60_000);
    window.dispatchEvent(new Event('pointerdown'));
    expect(signOut).toHaveBeenCalledOnce();
    stop();
    saveActivity(Date.now() - 31 * 60_000);
    expect(idleExpired(30)).toBe(true);
    expect(idleExpired(undefined)).toBe(false);
  });
});
