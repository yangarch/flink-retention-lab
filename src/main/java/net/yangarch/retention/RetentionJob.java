package net.yangarch.retention;

import java.io.Serializable;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.CheckpointConfig.ExternalizedCheckpointCleanup;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/** Calendar-day D1 retention with continuously emitted intermediate results. */
public class RetentionJob {
    static final ZoneId ZONE = ZoneId.of("Asia/Seoul");
    static final ObjectMapper JSON = new ObjectMapper();
    static final OutputTag<Audit> AUDIT = new OutputTag<Audit>("classified-inputs") {};

    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        // Explicitly triggered by the verification driver to prove replay after an external DB write.
        env.enableCheckpointing(3_600_000, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointStorage("file:///checkpoints");
        env.getCheckpointConfig().setCheckpointTimeout(60_000);
        env.getCheckpointConfig().enableExternalizedCheckpoints(ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(10, Duration.ofSeconds(2)));
        var source = KafkaSource.<String>builder().setBootstrapServers("kafka:9092")
            .setTopics("retention-events").setGroupId("retention-lab")
            .setStartingOffsets(OffsetsInitializer.earliest()).setValueOnlyDeserializer(new SimpleStringSchema()).build();
        var changes = env.fromSource(source, WatermarkStrategy.noWatermarks(), "install-login-log")
            .uid("install-login-log").map(RetentionJob::parse).returns(Event.class)
            .name("event-contract").uid("event-contract")
            .keyBy(e -> e.gameId + ":" + e.userId)
            .process(new UserRetention()).name("per-user-d1").uid("per-user-d1");
        changes.keyBy(d -> d.gameId + ":" + d.cohortDate)
            .process(new CohortTotals()).name("cohort-totals").uid("cohort-totals")
            .addSink(JdbcSink.sink(
                "INSERT INTO retention_metrics VALUES (?, ?, ?, ?, ?) ON CONFLICT (game_id, cohort_date) " +
                "DO UPDATE SET installed_users=EXCLUDED.installed_users, returned_users=EXCLUDED.returned_users",
                (ps, m) -> { ps.setString(1, m.gameId); ps.setDate(2, java.sql.Date.valueOf(m.cohortDate));
                    ps.setDate(3, java.sql.Date.valueOf(LocalDate.parse(m.cohortDate).plusDays(1)));
                    ps.setLong(4, m.installed); ps.setLong(5, m.returned); }, options(), connection()))
            .name("retention-upsert").uid("retention-upsert");
        changes.getSideOutput(AUDIT).addSink(JdbcSink.sink(
            "INSERT INTO event_audit VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
            (ps, a) -> { ps.setString(1, a.gameId); ps.setString(2, a.userId); ps.setString(3, a.eventId);
                ps.setString(4, a.reason); ps.setDate(5, java.sql.Date.valueOf(a.eventDate)); }, options(), connection()))
            .name("audit-upsert").uid("audit-upsert");
        env.execute("calendar-d1-retention-lab");
    }

    private static JdbcExecutionOptions options() {
        return JdbcExecutionOptions.builder().withBatchSize(1).withBatchIntervalMs(100).withMaxRetries(3).build();
    }
    private static JdbcConnectionOptions connection() {
        return new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
            .withUrl("jdbc:postgresql://postgres:5432/lab").withDriverName("org.postgresql.Driver")
            .withUsername("lab").withPassword("local-lab-only").build();
    }
    static Event parse(String json) throws Exception {
        JsonNode n = JSON.readTree(json);
        if (n == null || !n.isObject()) throw new IllegalArgumentException("Expected an event object");
        Event e = new Event();
        e.gameId = text(n, "game_id"); e.userId = text(n, "user_id"); e.eventId = text(n, "event_id");
        for (String id : new String[]{e.gameId, e.userId, e.eventId})
            if (!id.matches("[a-z0-9_-]{1,64}")) throw new IllegalArgumentException("IDs must be 1..64 lowercase ASCII letters, digits, '_' or '-'");
        e.kind = text(n, "kind");
        if (!e.kind.equals("install") && !e.kind.equals("login")) throw new IllegalArgumentException("Expected install or login");
        // Offset/UTC timestamp is required. Host timezone and delivery date never select the cohort.
        e.eventTimeMs = OffsetDateTime.parse(text(n, "event_time")).toInstant().toEpochMilli();
        e.eventDate = Instant.ofEpochMilli(e.eventTimeMs).atZone(ZONE).toLocalDate().toString();
        return e;
    }
    private static String text(JsonNode n, String key) {
        if (!n.has(key) || !n.get(key).isTextual()) throw new IllegalArgumentException("Missing text: " + key);
        return n.get(key).textValue();
    }
    public static class Event implements Serializable {
        public String gameId, userId, eventId, kind, eventDate;
        public long eventTimeMs;
        public Event() {}
        String signature() { return kind + ":" + eventTimeMs; }
    }
    public static class Audit implements Serializable {
        public String gameId, userId, eventId, reason, eventDate;
        public Audit() {}
        Audit(Event e, String why) { gameId=e.gameId; userId=e.userId; eventId=e.eventId; reason=why; eventDate=e.eventDate; }
    }
    public static class Delta implements Serializable {
        public String gameId, cohortDate;
        public long installed, returned;
        public Delta() {}
        Delta(Event e, String date, long installs, long returns) { gameId=e.gameId; cohortDate=date; installed=installs; returned=returns; }
    }
    public static class Metric implements Serializable {
        public String gameId, cohortDate;
        public long installed, returned;
        public Metric() {}
    }

    public static class UserRetention extends KeyedProcessFunction<String, Event, Delta> {
        private transient ValueState<String> installDate;
        private transient ValueState<Boolean> returned;
        private transient MapState<String, Boolean> pendingLoginDates;
        private transient MapState<String, String> eventIds;
        @Override public void open(Configuration parameters) {
            installDate=getRuntimeContext().getState(new ValueStateDescriptor<>("install-date", String.class));
            returned=getRuntimeContext().getState(new ValueStateDescriptor<>("returned-d1", Boolean.class));
            pendingLoginDates=getRuntimeContext().getMapState(new MapStateDescriptor<>("pending-login-dates", String.class, Boolean.class));
            eventIds=getRuntimeContext().getMapState(new MapStateDescriptor<>("seen-event-signatures", String.class, String.class));
        }
        @Override public void processElement(Event e, Context ctx, Collector<Delta> out) throws Exception {
            String previous=eventIds.get(e.eventId);
            if (previous != null) {
                ctx.output(AUDIT, new Audit(e, previous.equals(e.signature()) ? "duplicate_event" : "conflicting_event"));
                return;
            }
            eventIds.put(e.eventId, e.signature());
            String cohort=installDate.value();
            if (e.kind.equals("install")) {
                if (cohort != null) {
                    ctx.output(AUDIT, new Audit(e, cohort.equals(e.eventDate) ? "repeat_install" : "conflicting_install"));
                    return;
                }
                cohort=e.eventDate;
                installDate.update(cohort);
                boolean hadReturn=pendingLoginDates.contains(LocalDate.parse(cohort).plusDays(1).toString());
                returned.update(hadReturn);
                pendingLoginDates.clear();
                out.collect(new Delta(e, cohort, 1, hadReturn ? 1 : 0));
                ctx.output(AUDIT, new Audit(e, hadReturn ? "installed_with_pending_return" : "installed"));
            } else if (cohort == null) {
                pendingLoginDates.put(e.eventDate, true);
                ctx.output(AUDIT, new Audit(e, "pending_install"));
            } else if (!isD1(cohort, e.eventDate)) {
                ctx.output(AUDIT, new Audit(e, "outside_d1"));
            } else if (Boolean.TRUE.equals(returned.value())) {
                ctx.output(AUDIT, new Audit(e, "repeat_login"));
            } else {
                returned.update(true);
                out.collect(new Delta(e, cohort, 0, 1));
                ctx.output(AUDIT, new Audit(e, "returned_d1"));
            }
        }
    }
    static boolean isD1(String cohortDate, String loginDate) {
        return LocalDate.parse(cohortDate).plusDays(1).toString().equals(loginDate);
    }
    public static class CohortTotals extends KeyedProcessFunction<String, Delta, Metric> {
        private transient ValueState<Long> installs, returns;
        @Override public void open(Configuration parameters) {
            installs=getRuntimeContext().getState(new ValueStateDescriptor<>("installed-count", Long.class));
            returns=getRuntimeContext().getState(new ValueStateDescriptor<>("returned-count", Long.class));
        }
        @Override public void processElement(Delta d, Context ctx, Collector<Metric> out) throws Exception {
            long n=Math.addExact(installs.value() == null ? 0 : installs.value(), d.installed);
            long r=Math.addExact(returns.value() == null ? 0 : returns.value(), d.returned);
            if (n <= 0 || r < 0 || r > n) throw new IllegalStateException("Retention invariant violated");
            installs.update(n); returns.update(r);
            Metric m=new Metric(); m.gameId=d.gameId; m.cohortDate=d.cohortDate; m.installed=n; m.returned=r;
            out.collect(m);
        }
    }
}
