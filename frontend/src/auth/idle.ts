import { lastActivity, saveActivity } from './session';

/** Also covers a tab restored from sleep or reloaded after the deadline. */
export function idleExpired(minutes?: number): boolean {
  const last = lastActivity();
  return !!minutes && minutes > 0 && last !== null && Date.now() - last >= minutes * 60_000;
}

/** Background refreshes and returning to the tab are not user activity. */
export function watchForIdle(minutes: number, signOut: () => void): () => void {
  const interval = minutes * 60_000;
  let last = lastActivity() ?? Date.now();
  let timer: ReturnType<typeof setTimeout>;
  saveActivity(last);

  function check() {
    clearTimeout(timer);
    const remaining = last + interval - Date.now();
    if (remaining <= 0) {
      stop();
      signOut();
      return;
    }
    timer = setTimeout(check, Math.min(remaining, 2_147_483_647));
  }

  function activity() {
    const now = Date.now();
    if (now - last >= interval) return check();
    last = now;
    saveActivity(now);
    // The existing timer checks the new deadline when it wakes up.
  }

  const inputs = ['pointerdown', 'keydown', 'wheel'];
  function stop() {
    clearTimeout(timer);
    for (const event of inputs) window.removeEventListener(event, activity, true);
    window.removeEventListener('focus', check);
    window.removeEventListener('pageshow', check);
    document.removeEventListener('visibilitychange', check);
  }
  for (const event of inputs) window.addEventListener(event, activity, { passive: true, capture: true });
  window.addEventListener('focus', check);
  window.addEventListener('pageshow', check);
  document.addEventListener('visibilitychange', check);
  check();
  return stop;
}
