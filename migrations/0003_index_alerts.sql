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

-- Legacy evidence is per event. Use it only when one link remains after
-- removing Index attribution, so a conditional poll can retain the post.
CREATE VIEW legacy_announcement_posts AS
SELECT evidence.event_id, min(url) AS url
FROM events JOIN evidence ON evidence.event_id=events.id
WHERE body->>'kind'='reset' AND body->>'status'='announced'
  AND url<>'https://theresetcompany.ai'
GROUP BY evidence.event_id
HAVING count(*)=1 AND min(url) NOT IN (SELECT url FROM source_urls);

UPDATE outbox SET post_url=(
    SELECT url FROM legacy_announcement_posts WHERE event_id=outbox.event_id
)
WHERE event_id IN (SELECT event_id FROM legacy_announcement_posts);
UPDATE reports SET post_url=(
    SELECT url FROM legacy_announcement_posts WHERE event_id=reports.event_id
)
WHERE active=1;
DROP VIEW legacy_announcement_posts;

-- Ask for a full response when the legacy evidence cannot identify the post.
UPDATE sources SET etag=NULL
WHERE EXISTS (
    SELECT 1 FROM reports
    JOIN events ON events.id=reports.event_id
    WHERE reports.source=sources.name AND reports.active=1 AND reports.post_url IS NULL
      AND events.body->>'kind'='reset' AND events.body->>'status'='announced'
);

-- A scoped report can support an Index alert for the same provider, time, and post.
-- Both reports can be up to ten minutes from their respective event times.
-- Use that window only to find candidates, then require an exact promise.
CREATE VIEW cross_scope_support AS
SELECT event.id AS event_id, other.id AS counterpart_id, counterpart.post_url AS url,
       counterpart.effective_at, counterpart.source AS counterpart_source,
       counterpart.series AS counterpart_series
FROM events AS event
JOIN events AS other ON other.effective_at BETWEEN event.effective_at - 1200 AND event.effective_at + 1200
  AND other.body->>'provider'=event.body->>'provider'
JOIN reports AS counterpart ON counterpart.event_id=other.id AND counterpart.active=1
WHERE event.body->>'kind'='reset' AND event.body->>'status'='announced'
  AND other.body->>'kind'='reset' AND other.body->>'status'='announced'
  AND counterpart.post_url NOT IN (SELECT url FROM source_urls)
  AND (
      (event.body->>'scope'='all' AND other.body->>'scope'<>'all' AND counterpart.source<>'index'
       AND ((event.source='index' AND event.effective_at=counterpart.effective_at) OR EXISTS (
           SELECT 1 FROM reports WHERE event_id=event.id AND source='index'
             AND effective_at=counterpart.effective_at AND post_url=counterpart.post_url
       )))
      OR (event.body->>'scope'<>'all' AND other.body->>'scope'='all' AND counterpart.source='index'
          AND (event.effective_at=counterpart.effective_at OR EXISTS (
              SELECT 1 FROM reports WHERE event_id=event.id AND active=1
                AND effective_at=counterpart.effective_at AND post_url=counterpart.post_url
          )))
  );

-- A returning Index report can support an earlier delivery for the exact promise.
CREATE VIEW delivery_support AS
SELECT delivery.event_id, delivery.outcome, report.series AS counterpart_series,
       report.source AS counterpart_source
FROM reports AS report
JOIN events AS current ON current.id=report.event_id
JOIN events AS earlier ON earlier.topic=current.topic AND earlier.effective_at=report.effective_at
JOIN outbox AS delivery ON delivery.event_id=earlier.id AND delivery.post_url=report.post_url
WHERE report.source='index' AND report.active=1
  AND report.post_url NOT IN (SELECT url FROM source_urls)
UNION ALL
-- Look from the delivery toward its live support even when the report that
-- queued it has withdrawn. A completed delivery still covers the exact promise.
SELECT delivery.event_id, delivery.outcome, support.counterpart_series, support.counterpart_source
FROM outbox AS delivery
JOIN cross_scope_support AS support
  ON support.event_id=delivery.event_id AND support.url=delivery.post_url
WHERE delivery.outcome IS NULL OR delivery.outcome='delivered';

-- The previous Worker expires jobs without checking cross-scope support.
-- Expiration leaves due_at intact, while a terminal POST response clears it.
-- Keep the attempt limit in sync with store::MAX_ATTEMPTS.
CREATE TRIGGER preserve_supported_retry BEFORE UPDATE OF outcome ON outbox
WHEN OLD.outcome IS NULL AND NEW.outcome='failed'
  AND NEW.due_at=OLD.due_at AND OLD.attempts<5
  AND EXISTS (SELECT 1 FROM delivery_support WHERE event_id=OLD.event_id)
BEGIN
    SELECT RAISE(IGNORE);
END;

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
          SELECT 1 FROM delivery_support AS prior
          WHERE prior.counterpart_series=NEW.series
            AND (prior.outcome IS NULL OR (NEW.source<>'index' AND prior.outcome='delivered'))
      )
      AND NOT EXISTS (
          SELECT 1 FROM cross_scope_support AS support
          WHERE support.event_id=reports.event_id AND support.effective_at=NEW.effective_at
            AND support.url=NEW.urls->>0
            AND (
                EXISTS (SELECT 1 FROM outbox WHERE event_id=support.counterpart_id AND post_url=support.url)
                OR EXISTS (
                    SELECT 1 FROM delivery_support AS prior
                    WHERE prior.counterpart_source='index' AND prior.counterpart_series=CASE
                        WHEN NEW.source='index' THEN NEW.series ELSE support.counterpart_series
                    END
                )
            )
      );

    -- Codex can commit both scoped candidates before Index establishes their
    -- shared promise. Keep the oldest delivery, preferring any already attempted
    -- or queued in an earlier tick. Only coalesce untouched jobs from this tick.
    DELETE FROM outbox
    WHERE NEW.source='index' AND outcome IS NULL AND attempts=0
      AND due_at / 300=CAST(NEW.now AS INTEGER) / 300
      AND event_id IN (
          SELECT DISTINCT delivery.event_id
          FROM cross_scope_support AS support
          JOIN outbox AS delivery ON delivery.event_id=support.counterpart_id
            AND delivery.post_url=support.url
          JOIN events AS counterpart ON counterpart.id=delivery.event_id
          WHERE support.event_id=(SELECT event_id FROM reports WHERE series=NEW.series)
            AND support.effective_at=NEW.effective_at AND support.url=NEW.urls->>0
            AND (delivery.outcome IS NULL OR delivery.outcome='delivered')
          ORDER BY (delivery.outcome IS NULL AND delivery.attempts=0
                    AND delivery.due_at / 300=CAST(NEW.now AS INTEGER) / 300),
                   counterpart.seq
          LIMIT -1 OFFSET 1
      );

    INSERT OR IGNORE INTO evidence(event_id, url)
    SELECT event_id, value FROM reports, json_each(NEW.urls)
    WHERE series = NEW.series;
END;
