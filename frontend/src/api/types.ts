/** Shapes the gateway returns. Field names match the Java records exactly. */

export interface ConsoleConfig {
  authEnabled: boolean;
  issuerUri?: string;
  clientId?: string;
  hostedUiDomain?: string;
  idleSignOutMinutes?: number;
}

export const CUSTOMER_ROLES = ['AUDITOR', 'ANALYST', 'ADMIN'] as const;
export type CustomerRole = (typeof CUSTOMER_ROLES)[number];
export type Role = 'USER' | 'OPERATOR' | CustomerRole;
export type Permission = 'PREVIEW_RULES' | 'EXPORT_REPORTS' | 'MANAGE_RULES';

export interface Me {
  customerId: string;
  grantVersion?: string;
  customerName?: string | null;
  subject?: string | null;
  roles: Role[];
  permissions: Permission[];
  actingAs?: string | null;
  actingAsName?: string | null;
}

export const EVENT_TYPES = ['DATABASE_QUERY', 'API_CALL', 'AUTH_EVENT', 'FILE_ACCESS', 'PERMISSION_CHANGE', 'DATA_EXPORT'] as const;
export type EventType = (typeof EVENT_TYPES)[number];

export const RISK_LEVELS = ['LOW', 'MEDIUM', 'HIGH', 'CRITICAL'] as const;
export type RiskLevel = (typeof RISK_LEVELS)[number];

export interface AuditLogRow {
  eventId: string;
  userId: string | null;
  sessionId: string | null;
  occurredAt: string;
  eventType: string;
  resource: string | null;
  action: string | null;
  riskLevel: string | null;
  anomalous: boolean;
  /** "SOC2:AC-2,GDPR:Art-30" */
  controls: string | null;
}

/** Older pages start after the last ID in the preceding page. */
export interface PageFilter {
  olderThan?: string;
  limit?: number;
}

export interface AuditLogFilter extends PageFilter {
  type?: string;
  riskLevel?: string;
  userId?: string;
  anomalous?: boolean;
  q?: string;
  from?: string;
  to?: string;
}

export const DELIVERY_STATES = ['PENDING', 'SENT', 'PARTIAL', 'FAILED', 'SUPPRESSED'] as const;
export type Delivery = (typeof DELIVERY_STATES)[number];

export interface AlertRow {
  alertId: string;
  ruleId: string | null;
  ruleName: string | null;
  eventId: string;
  triggeredAt: string;
  notifiedChannels: string | null;
  ruleChannels: string | null;
  delivery: Delivery;
  deliveredAt: string | null;
  /** Evidence matched when the alert was recorded, independent of event retention. */
  evidenceVerified: boolean;
  evidenceKey: string | null;
  evidenceSha256: string | null;
  /** Null if the exact event is unavailable or this is a legacy alert. */
  event: AuditLogRow | null;
}

export interface AlertFilter extends PageFilter {
  ruleId?: string;
  delivery?: Delivery;
  from?: string;
  to?: string;
}

export interface EventContext {
  sourceId: string | null;
  ipAddress: string | null;
  userAgent: string | null;
  location: string | null;
  query: string | null;
  tags: Record<string, string> | null;
  recordedAt: string | null;
  evidenceKey: string | null;
  evidenceSha256: string | null;
}

export interface AuditLogDetail {
  event: AuditLogRow;
  context: EventContext;
  alerts: AlertRow[];
}

export interface AlertDetail {
  alert: AlertRow;
  context: EventContext | null;
  configuredChannels: string[];
  notifiedChannels: string[];
  /** Configured channels without a recorded success. Actual delivery can be uncertain. */
  undeliveredChannels: string[];
}

export interface AlertRule {
  ruleId: string;
  customerId: string;
  name: string;
  description: string | null;
  eventType: EventType | null;
  riskThreshold: RiskLevel | null;
  conditionExpression: string | null;
  enabled: boolean;
  notificationChannels: string[];
}

export interface AlertRuleRequest {
  name: string;
  description?: string | null;
  eventType?: EventType | null;
  riskThreshold?: RiskLevel | null;
  conditionExpression?: string | null;
  enabled?: boolean;
  notificationChannels?: string[];
}

export interface RuleDraft {
  eventType?: EventType | null;
  riskThreshold?: RiskLevel | null;
  conditionExpression?: string | null;
}

export interface RuleValidation {
  valid: boolean;
  error?: string | null;
}

export interface DryRun {
  from: string;
  to: string;
  complete: boolean;
  scanned: number;
  matched: number;
  sample: AuditLogRow[];
}

export interface Totals {
  events: number;
  alerts: number;
  undelivered: number;
  critical: number;
  anomalous: number;
  users: number;
}

interface Bucket {
  events: number;
  alerts: number;
  anomalous: number;
  byRisk: Record<string, number>;
}

export interface DayBucket extends Bucket {
  day: string;
}

export interface HourBucket extends Bucket {
  hour: string;
}

export interface NameCount {
  name: string;
  count: number;
}

export interface Stats {
  window: { from: string; to: string };
  totals: Totals;
  previous: Totals;
  perDay: DayBucket[];
  perHour: HourBucket[];
  /** Indexed by weekday (Monday first) and hour, both UTC. */
  byHourOfWeek: number[][];
  byType: Record<string, number>;
  byRisk: Record<string, number>;
  byControl: Record<string, number>;
  topUsers: NameCount[];
  topResources: NameCount[];
}

export interface ReportFramework {
  id: string;
  title: string;
  source: string;
  controls: { id: string; title: string }[];
}

export interface ReportSummary {
  framework: string;
  title: string;
  from: string;
  to: string;
  events: number;
  controls: { id: string; title: string | null; events: number }[];
  byRisk: Record<string, number>;
  byType: Record<string, number>;
  coverage: ReportCoverage;
}

export type CoverageStatus = 'COMPLETE' | 'UNVERIFIED' | 'INCOMPLETE';

/** What the ledger can hold, apart from a first enrollment. Every one needs its words in ReportCoverage.tsx. */
export type GapReason = 'CHECKPOINT_LOST' | 'LOG_REPLACED' | 'RECORDING_OFF' | 'EVENTS_REFUSED' | 'LEDGER_BEHIND'
  | 'TIMES_UNCERTAIN';
export type InterruptionReason = 'RECORDS_EXPIRED' | 'TOPIC_REPLACED' | 'OWNER_UNKNOWN';

/** Lists can be cut. The counts next to them say how many there are. */
export interface ReportCoverage {
  status: CoverageStatus;
  /** null when no part of the period is confirmed */
  confirmedThrough: string | null;
  expiredBefore: string | null;
  /** Accepted and not stored yet, at most: a group of events that reaches into the period counts as a whole */
  pendingCount: number;
  /** Accepted and lost, counted in the same way */
  lostCount: number;
  setAside: number;
  setAsideUndated: number;
  /** Not in the report because another event has the same ID */
  conflictCount: number;
  conflictsUndated: number;
  interruptions: { to: string; reason: InterruptionReason }[];
  interruptionCount: number;
  gapCount: number;
  sources: {
    sourceId: string;
    kind: string;
    status: CoverageStatus;
    coveredFrom: string | null;
    coveredThrough: string | null;
    gaps: { from: string; to: string; reason: GapReason }[];
    gapCount: number;
  }[];
  sourceCount: number;
}

export interface AccessLogEntry {
  entryId: string;
  at: string;
  lastAt: string;
  times: number;
  actor: string;
  operator: boolean;
  action: 'VIEWED' | 'REPORT_DOWNLOADED' | 'RULE_CREATED' | 'RULE_CHANGED' | 'RULE_DELETED';
  target: string;
  reason: string | null;
  detail: Record<string, unknown> | null;
}

export interface OperatorCustomer {
  customerId: string;
  name: string | null;
  events24h: number;
  events7d: number;
  alerts7d: number;
  rules: number;
  lastEventAt: string | null;
}

export interface PlatformStats {
  window: { from: string; to: string };
  totals: { events: number; alerts: number; customers: number };
  perDay: { day: string; events: number; alerts: number; eventsByCustomer: Record<string, number> }[];
  topCustomers: { customerId: string; name: string | null; events: number; alerts: number }[];
  byCustomer: Record<string, string | null>;
}
