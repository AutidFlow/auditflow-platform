package com.auditflow.agent.collector;

import java.time.Instant;

/**
 * A login that was delivered as an attempt, because nothing had shown yet how it ended.
 *
 * @param eventId of that attempt
 * @param time    when it was logged
 * @param unnamed whether its row named nobody
 */
record OpenLogin(String eventId, Instant time, boolean unnamed) {
}
