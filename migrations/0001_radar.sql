CREATE TABLE sources (
    name TEXT PRIMARY KEY,
    attempted_at INTEGER,
    succeeded_at INTEGER,
    failed_at INTEGER,
    next_poll INTEGER NOT NULL DEFAULT 0
);
INSERT INTO sources(name) VALUES ('codex'), ('tracker'), ('claude'), ('musecode');

-- The sequence orders the public history even when an older event arrives late.
CREATE TABLE events (
    seq INTEGER PRIMARY KEY,
    id TEXT NOT NULL UNIQUE,
    source TEXT NOT NULL REFERENCES sources(name),
    topic TEXT NOT NULL,
    effective_at INTEGER NOT NULL,
    body TEXT NOT NULL CHECK (json_valid(body))
);
CREATE INDEX events_by_topic ON events(topic, effective_at);

CREATE TABLE reports (
    report_id TEXT PRIMARY KEY,
    source TEXT NOT NULL REFERENCES sources(name),
    series TEXT NOT NULL,
    predicted INTEGER NOT NULL,
    active INTEGER NOT NULL DEFAULT 1,
    event_id TEXT NOT NULL REFERENCES events(id)
);
CREATE INDEX report_versions ON reports(series, active);
CREATE INDEX current_reports ON reports(event_id) WHERE active=1;
CREATE INDEX active_predictions ON reports(source) WHERE active=1 AND predicted=1;

CREATE TABLE evidence (
    event_id TEXT NOT NULL REFERENCES events(id),
    url TEXT NOT NULL,
    PRIMARY KEY (event_id, url)
);

CREATE TABLE outbox (
    event_id TEXT PRIMARY KEY REFERENCES events(id),
    attempts INTEGER NOT NULL DEFAULT 0,
    due_at INTEGER NOT NULL,
    outcome TEXT CHECK (outcome IN ('delivered', 'failed'))
);
CREATE INDEX pending ON outbox(due_at) WHERE outcome IS NULL;

-- Resolve each report inside the write transaction, including earlier rows in this feed.
CREATE VIEW incoming AS
SELECT source, topic, effective_at, body, id AS report_id, NULL AS series, NULL AS urls,
       NULL AS notify, NULL AS now FROM events WHERE 0;

CREATE TRIGGER merge_report INSTEAD OF INSERT ON incoming BEGIN
    UPDATE reports SET active=0 WHERE series=NEW.series AND report_id<>NEW.report_id AND active=1;
    INSERT OR IGNORE INTO reports(report_id, source, series, predicted, event_id)
    VALUES (NEW.report_id, NEW.source, NEW.series, NEW.body->>'status'='predicted', COALESCE((
        SELECT id FROM events WHERE topic = NEW.topic
          AND effective_at BETWEEN NEW.effective_at - 600 AND NEW.effective_at + 600
          AND (source <> NEW.source OR effective_at = NEW.effective_at)
        ORDER BY abs(effective_at - NEW.effective_at), seq LIMIT 1
    ), NEW.report_id));

    UPDATE reports SET active=1 WHERE report_id=NEW.report_id AND active=0;

    INSERT OR IGNORE INTO events(id, source, topic, effective_at, body)
    SELECT NEW.report_id, NEW.source, NEW.topic, NEW.effective_at, NEW.body
    WHERE (SELECT event_id FROM reports WHERE report_id = NEW.report_id) = NEW.report_id;

    -- A first import may have won the race to insert this tick's event.
    INSERT OR IGNORE INTO outbox(event_id, due_at)
    SELECT event_id, NEW.now FROM reports JOIN events ON events.id = reports.event_id
    WHERE report_id = NEW.report_id AND NEW.notify AND body->>'status' <> 'predicted'
      AND unixepoch(body->>'observed_at') / 300 = CAST(NEW.now AS INTEGER) / 300;

    INSERT OR IGNORE INTO evidence(event_id, url)
    SELECT event_id, value FROM reports, json_each(NEW.urls)
    WHERE report_id = NEW.report_id;
END;
