import { CUSTOMER_ROLES, type Me } from '../api/types';

/** Use only the gateway's verified scope. Local sign-in choices never grant access. */
export function customerAccess(me: Me | null) {
  const roles = CUSTOMER_ROLES.filter(role => me?.roles.includes(role));
  const role = roles.length === 1 ? roles[0] : null;
  const permissions = me && !me.actingAs && role && role !== 'AUDITOR' && Array.isArray(me.permissions)
    ? me.permissions : [];
  const canPreview = permissions.includes('PREVIEW_RULES');
  return {
    role,
    canPreview,
    canManage: role === 'ADMIN' && canPreview && permissions.includes('MANAGE_RULES'),
    canExport: permissions.includes('EXPORT_REPORTS'),
  };
}
