-- The Index has no scope field. Its Codex promise can corroborate a Codex
-- weekly announcement in either direction without changing either report's ID.
CREATE VIEW report_match_topics AS
SELECT id, source, topic, effective_at, seq, NULL AS match_source FROM events
UNION ALL
SELECT id, source, '["codex","weekly","reset","announced"]', effective_at, seq, 'codex'
FROM events WHERE source='index' AND topic='["codex","all","reset","announced"]'
UNION ALL
SELECT id, source, '["codex","all","reset","announced"]', effective_at, seq, 'index'
FROM events WHERE source='codex' AND topic='["codex","weekly","reset","announced"]';

DROP TRIGGER merge_report;

CREATE TRIGGER merge_report INSTEAD OF INSERT ON incoming BEGIN
    INSERT INTO reports(series, source, effective_at, predicted, event_id)
    VALUES (NEW.series, NEW.source, NEW.effective_at, NEW.body->>'status'='predicted', COALESCE((
        SELECT id FROM report_match_topics AS candidate
        WHERE topic = NEW.topic AND (match_source IS NULL OR match_source = NEW.source)
          AND effective_at BETWEEN NEW.effective_at - 600 AND NEW.effective_at + 600
          AND (effective_at = NEW.effective_at OR (
              source <> NEW.source AND NOT EXISTS (
                  -- An unchanged withdrawn Index promise can rejoin a still-supported event.
                  SELECT 1 FROM reports WHERE series=NEW.series AND event_id=candidate.id
                    AND (NEW.source<>'index' OR active=1 OR effective_at<>NEW.effective_at)
              )
          ))
          AND EXISTS (
              SELECT 1 FROM reports WHERE event_id=candidate.id AND active=1 AND series<>NEW.series
                AND (match_source IS NULL OR reports.source=candidate.source)
          )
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
          WHERE id=reports.event_id AND topic=NEW.topic
            AND (match_source IS NULL OR (match_source=NEW.source AND source=reports.source))
            AND effective_at<>NEW.effective_at
            AND effective_at BETWEEN NEW.effective_at - 600 AND NEW.effective_at + 600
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
