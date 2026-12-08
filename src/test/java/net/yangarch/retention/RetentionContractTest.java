package net.yangarch.retention;

import static org.junit.jupiter.api.Assertions.*;
import org.junit.jupiter.api.Test;

class RetentionContractTest {
    static String event(String kind, String time) {
        return "{\"game_id\":\"alpha\",\"user_id\":\"a\",\"event_id\":\"e1\",\"kind\":\"" + kind + "\",\"event_time\":\"" + time + "\"}";
    }
    @Test void kstBoundaryIsIndependentOfHostTimezone() throws Exception {
        assertEquals("2026-12-08", RetentionJob.parse(event("login", "2026-12-08T14:59:59Z")).eventDate);
        assertEquals("2026-12-09", RetentionJob.parse(event("login", "2026-12-08T15:00:00Z")).eventDate);
    }
    @Test void d1UsesCalendarDaysInsteadOf24HourElapsedTime() {
        assertTrue(RetentionJob.isD1("2026-12-07", "2026-12-08"));
        assertFalse(RetentionJob.isD1("2026-12-07", "2026-12-07"));
        assertFalse(RetentionJob.isD1("2026-12-07", "2026-12-09"));
        assertTrue(RetentionJob.isD1("2026-12-31", "2027-01-01"));
    }
    @Test void rejectsMissingOffsetAndInvalidEnvelope() {
        assertThrows(Exception.class, () -> RetentionJob.parse(event("login", "2026-12-08T10:00:00")));
        assertThrows(IllegalArgumentException.class, () -> RetentionJob.parse("[]"));
        assertThrows(IllegalArgumentException.class, () -> RetentionJob.parse(event("purchase", "2026-12-08T00:00:00Z")));
    }
    @Test void rejectsAmbiguousKeyAndMissingIdentity() {
        assertThrows(IllegalArgumentException.class, () -> RetentionJob.parse(event("install", "2026-12-07T00:00:00Z").replace("alpha", "a:b")));
        assertThrows(IllegalArgumentException.class, () -> RetentionJob.parse("{\"kind\":\"login\"}"));
    }
}
