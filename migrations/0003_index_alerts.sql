DROP TRIGGER merge_report;

CREATE INDEX events_by_time ON events(effective_at);

ALTER TABLE reports ADD COLUMN post_url TEXT;
ALTER TABLE outbox ADD COLUMN post_url TEXT;

CREATE VIEW source_urls AS
SELECT column1 AS url FROM (VALUES
    ('https://theresetcompany.ai'), ('https://theresetcompany.ai/api/v1/resets.json'),
    ('https://codex-reset.com/api/feed'), ('https://reset-tracker.com/feed.xml'),
    ('https://www.clauderesets.com/feed.xml'), ('https://musecode-resets.com/rss/resets.xml')
);

-- Legacy evidence is per event. Recover a delivery post only when one link
-- remains after removing Index attribution. Reports gain posts on their next poll.
UPDATE outbox SET post_url=(
    SELECT min(url) FROM evidence JOIN events ON events.id=evidence.event_id
    WHERE evidence.event_id=outbox.event_id
      AND (events.source<>'index' OR url<>'https://theresetcompany.ai')
    HAVING count(*)=1 AND min(url) NOT IN (SELECT url FROM source_urls)
)
WHERE event_id IN (
    SELECT id FROM events WHERE body->>'kind'='reset' AND body->>'status'='announced'
);

-- A scoped report can support an Index alert for the same provider, time, and post.
CREATE VIEW cross_scope_support AS
SELECT event.id AS event_id, other.id AS counterpart_id, counterpart.post_url AS url
FROM events AS event
JOIN events AS other ON other.effective_at=event.effective_at
  AND other.body->>'provider'=event.body->>'provider'
JOIN reports AS counterpart ON counterpart.event_id=other.id AND counterpart.active=1
  AND counterpart.effective_at=event.effective_at
WHERE event.body->>'kind'='reset' AND event.body->>'status'='announced'
  AND other.body->>'kind'='reset' AND other.body->>'status'='announced'
  AND counterpart.post_url NOT IN (SELECT url FROM source_urls)
  AND (
      (event.body->>'scope'='all' AND other.body->>'scope'<>'all' AND counterpart.source<>'index'
       AND (event.source='index' OR EXISTS (
           SELECT 1 FROM reports WHERE event_id=event.id AND source='index'
             AND effective_at=event.effective_at
       )))
      OR (event.body->>'scope'<>'all' AND other.body->>'scope'='all' AND counterpart.source='index')
  );

CREATE TRIGGER merge_report INSTEAD OF INSERT ON incoming BEGIN
    INSERT INTO reports(series, source, effective_at, predicted, event_id)
    VALUES (NEW.series, NEW.source, NEW.effective_at, NEW.body->>'status'='predicted', COALESCE((
        SELECT id FROM events WHERE topic = NEW.topic
          AND effective_at BETWEEN NEW.effective_at - 600 AND NEW.effective_at + 600
          AND (effective_at = NEW.effective_at OR (
              source <> NEW.source AND NOT EXISTS (
                  SELECT 1 FROM reports WHERE series=NEW.series AND event_id=events.id
                    -- A returning Index time can rejoin a promise another report still supports.
                    AND (NEW.source<>'index' OR active=1)
              )
          ))
          AND EXISTS (SELECT 1 FROM reports WHERE event_id=events.id AND active=1 AND series<>NEW.series)
        ORDER BY abs(effective_at - NEW.effective_at), seq LIMIT 1
    ), NEW.report_id))
    ON CONFLICT(series) DO UPDATE SET active=1, effective_at=excluded.effective_at, event_id=excluded.event_id
    WHERE active=0 OR (NEW.body->>'status'<>'confirmed' AND effective_at<>NEW.effective_at);

    UPDATE reports SET post_url=NEW.urls->>0
    WHERE series=NEW.series AND post_url IS NOT (NEW.urls->>0)
      AND NEW.body->>'kind'='reset' AND NEW.body->>'status'='announced';

    INSERT OR IGNORE INTO events(id, source, topic, effective_at, body)
    SELECT NEW.report_id, NEW.source, NEW.topic, NEW.effective_at, NEW.body
    WHERE (SELECT event_id FROM reports WHERE series = NEW.series) = NEW.report_id;

    -- A previously approximate match can now support the exact schedule.
    UPDATE reports SET event_id=NEW.report_id
    WHERE NEW.body->>'status'='announced' AND active=1 AND effective_at=NEW.effective_at
      AND event_id IN (
          SELECT id FROM events WHERE topic=NEW.topic AND effective_at<>NEW.effective_at
            AND effective_at BETWEEN NEW.effective_at - 600 AND NEW.effective_at + 600
      )
      AND EXISTS (SELECT 1 FROM reports WHERE series=NEW.series AND event_id=NEW.report_id);

    -- A first import may have won the race to insert this tick's event.
    INSERT OR IGNORE INTO outbox(event_id, due_at, post_url)
    SELECT reports.event_id, NEW.now, reports.post_url
    FROM reports JOIN events ON events.id = reports.event_id
    WHERE series = NEW.series AND NEW.notify AND body->>'status' <> 'predicted'
      AND unixepoch(body->>'observed_at') / 300 = CAST(NEW.now AS INTEGER) / 300
      AND NOT EXISTS (
          SELECT 1 FROM cross_scope_support AS support
          WHERE support.event_id=reports.event_id AND events.effective_at=NEW.effective_at
            AND support.url=NEW.urls->>0
            AND (
                EXISTS (SELECT 1 FROM outbox WHERE event_id=support.counterpart_id AND post_url=support.url)
                -- A scoped report may still support a delivery owned by an earlier Index event.
                OR (NEW.source='index' AND EXISTS (
                    SELECT 1 FROM events AS earlier
                    JOIN outbox ON outbox.event_id=earlier.id AND outbox.post_url=support.url
                    WHERE earlier.topic=NEW.topic AND earlier.effective_at=NEW.effective_at
                ))
            )
      );

    INSERT OR IGNORE INTO evidence(event_id, url)
    SELECT event_id, value FROM reports, json_each(NEW.urls)
    WHERE series = NEW.series;
END;
