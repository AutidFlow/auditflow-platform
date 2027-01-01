package com.auditflow.agent.collector;

import java.time.Instant;

/**
 * A login that later activity can still prove, whatever was delivered about it so far.
 *
 * @param eventId of what was delivered, the attempt or its refusal
 * @param time    when it was logged
 * @param unnamed whether its row named nobody
 * @param refused whether it was not let into a database. That ends a login, but not a session that already is logged in
 */
record OpenLogin(String eventId, Instant time, boolean unnamed, boolean refused) {
}
