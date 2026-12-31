-- Before 0003 every report shared its event's topic. Retain the actual
-- topic from now on, even if the first report is later withdrawn.
ALTER TABLE reports ADD COLUMN topic TEXT;
UPDATE reports SET topic=(SELECT topic FROM events WHERE id=reports.event_id);
CREATE INDEX active_report_times ON reports(effective_at) WHERE active=1;

CREATE VIEW active_reports AS
SELECT r.series, r.event_id, r.source, r.topic,
       r.effective_at, e.effective_at AS event_time, e.seq
FROM reports r JOIN events e ON e.id=r.event_id WHERE r.active=1;

-- Only the Index lacks a scope. Tracker can corroborate an exact weekly time.
CREATE VIEW weekly_sources(source, tolerance) AS VALUES ('codex', 600), ('tracker', 0);

CREATE VIEW report_match_topics AS
SELECT *, topic AS match_topic, NULL AS match_source, 600 AS tolerance FROM active_reports
UNION ALL
SELECT r.*, '["codex","weekly","reset","announced"]', w.source, w.tolerance
FROM active_reports r CROSS JOIN weekly_sources w
WHERE r.source='index' AND r.topic='["codex","all","reset","announced"]'
UNION ALL
SELECT r.*, '["codex","all","reset","announced"]', 'index', w.tolerance
FROM active_reports r JOIN weekly_sources w ON w.source=r.source
WHERE r.topic='["codex","weekly","reset","announced"]';

DROP TRIGGER merge_report;

CREATE TRIGGER merge_report INSTEAD OF INSERT ON incoming BEGIN
    INSERT INTO reports(series, source, topic, effective_at, predicted, event_id)
    VALUES (NEW.series, NEW.source, NEW.topic, NEW.effective_at, NEW.body->>'status'='predicted', COALESCE((
        SELECT event_id FROM report_match_topics AS candidate
        WHERE series<>NEW.series AND match_topic=NEW.topic
          AND (match_source IS NULL OR match_source=NEW.source)
          AND effective_at BETWEEN NEW.effective_at - 600 AND NEW.effective_at + 600
          AND abs(effective_at - NEW.effective_at) <= tolerance
          -- Don't chain approximate matches or bridge distinct times from
          -- one source or incompatible scopes through the Index.
          AND NOT EXISTS (
              SELECT 1 FROM active_reports AS peer
              WHERE peer.event_id=candidate.event_id AND peer.series<>NEW.series AND (
                  abs(peer.effective_at - NEW.effective_at)>600
                  OR (peer.source=NEW.source AND peer.effective_at<>NEW.effective_at)
                  OR (peer.source<>'index' AND NEW.source<>'index' AND peer.topic<>NEW.topic)
              )
          )
          -- A revision must leave its previous schedule. An unchanged, withdrawn
          -- Index report can rejoin it while another report remains active.
          AND (event_time=NEW.effective_at OR NOT EXISTS (
              SELECT 1 FROM reports WHERE series=NEW.series AND event_id=candidate.event_id
                AND (NEW.source<>'index' OR active=1 OR effective_at<>NEW.effective_at)
          ))
        ORDER BY abs(effective_at - NEW.effective_at), match_source IS NOT NULL, seq LIMIT 1
    ), NEW.report_id))
    ON CONFLICT(series) DO UPDATE SET active=1, effective_at=excluded.effective_at, event_id=excluded.event_id
    WHERE active=0 OR (NEW.body->>'status'<>'confirmed' AND effective_at<>NEW.effective_at);

    INSERT OR IGNORE INTO events(id, source, topic, effective_at, body)
    SELECT NEW.report_id, NEW.source, NEW.topic, NEW.effective_at, NEW.body
    WHERE (SELECT event_id FROM reports WHERE series = NEW.series) = NEW.report_id;

    -- A previously approximate match can now support the exact schedule.
    UPDATE reports SET event_id=NEW.report_id
    WHERE NEW.body->>'status'='announced' AND active=1 AND effective_at=NEW.effective_at
      AND EXISTS (
          SELECT 1 FROM report_match_topics AS candidate
          WHERE candidate.series=reports.series AND match_topic=NEW.topic
            AND (match_source IS NULL OR match_source=NEW.source)
            AND event_time<>NEW.effective_at
      )
      AND EXISTS (SELECT 1 FROM reports WHERE series=NEW.series AND event_id=NEW.report_id);

    -- A first import may have won the race to insert this tick's event.
    INSERT OR IGNORE INTO outbox(event_id, due_at)
    SELECT event_id, NEW.now FROM reports JOIN events ON events.id = reports.event_id
    WHERE series = NEW.series AND NEW.notify AND body->>'status' <> 'predicted'
      AND unixepoch(body->>'observed_at') / 300 = CAST(NEW.now AS INTEGER) / 300;

    INSERT OR IGNORE INTO evidence(event_id, url)
    SELECT event_id, value FROM reports, json_each(NEW.urls)
    WHERE series = NEW.series;
END;
