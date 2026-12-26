import type { Me } from '../api/types';

// Only the password-gated demo proxy adds this marker. It authenticates
// visitors and enforces the customer and write restrictions on every call.
export const DEMO_CUSTOMER = 'helios-payments';
export const AUDITOR_BASE = '/auditor';

export function isSharedDemo() {
  return document.head.querySelector<HTMLMetaElement>('meta[name="auditflow-demo"]')?.content === DEMO_CUSTOMER;
}

// The proxy binds the role to a path. Config and static assets stay at the root.
export function demoBase() {
  const { pathname } = window.location;
  return isSharedDemo() && (pathname === AUDITOR_BASE || pathname.startsWith(AUDITOR_BASE + '/'))
    ? AUDITOR_BASE : '';
}

export function isDemoIdentity({ customerId, actingAs, actingAsName, roles, permissions }: Me) {
  if (customerId !== DEMO_CUSTOMER || actingAs != null || actingAsName != null ||
      !Array.isArray(roles) || roles.length !== 2 || !roles.includes('USER') ||
      !Array.isArray(permissions)) return false;
  if (demoBase() === AUDITOR_BASE) return roles.includes('AUDITOR') && permissions.length === 0;
  return roles.includes('ANALYST') && permissions.length === 2 &&
    permissions.includes('PREVIEW_RULES') && permissions.includes('EXPORT_REPORTS');
}
