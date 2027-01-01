DROP TRIGGER merge_report;

CREATE TRIGGER merge_report INSTEAD OF INSERT ON incoming BEGIN
    INSERT INTO reports(series, source, effective_at, predicted, event_id)
    VALUES (NEW.series, NEW.source, NEW.effective_at, NEW.body->>'status'='predicted', COALESCE((
        SELECT id FROM events WHERE topic = NEW.topic
          AND effective_at BETWEEN NEW.effective_at - 600 AND NEW.effective_at + 600
          AND (effective_at = NEW.effective_at OR (
              source <> NEW.source AND NOT EXISTS (
                  SELECT 1 FROM reports WHERE series=NEW.series AND event_id=events.id
                    -- A returning Index time can rejoin a promise another report still supports.
                    AND (NEW.source<>'index' OR active=1 OR effective_at<>NEW.effective_at)
              )
          ))
          AND EXISTS (SELECT 1 FROM reports WHERE event_id=events.id AND active=1 AND series<>NEW.series)
        ORDER BY abs(effective_at - NEW.effective_at), seq LIMIT 1
    ), NEW.report_id))
    ON CONFLICT(series) DO UPDATE SET active=1, effective_at=excluded.effective_at, event_id=excluded.event_id
    WHERE active=0 OR (NEW.body->>'status'<>'confirmed' AND effective_at<>NEW.effective_at);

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
    INSERT OR IGNORE INTO outbox(event_id, due_at)
    SELECT event_id, NEW.now FROM reports JOIN events ON events.id = reports.event_id
    WHERE series = NEW.series AND NEW.notify AND body->>'status' <> 'predicted'
      AND unixepoch(body->>'observed_at') / 300 = CAST(NEW.now AS INTEGER) / 300
      -- The Index has no weekly label. A shared post and exact time can still identify one alert.
      AND NOT EXISTS (
          SELECT 1 FROM events AS other
          JOIN reports AS counterpart ON counterpart.event_id=other.id AND counterpart.active=1
          JOIN evidence AS shared ON shared.event_id=other.id
          WHERE other.topic=CASE
                WHEN NEW.source='index' AND NEW.topic='["codex","all","reset","announced"]'
                THEN '["codex","weekly","reset","announced"]'
                WHEN NEW.source='codex' AND NEW.topic='["codex","weekly","reset","announced"]'
                THEN '["codex","all","reset","announced"]'
            END
            AND counterpart.source=CASE NEW.source WHEN 'index' THEN 'codex' ELSE 'index' END
            AND other.effective_at=NEW.effective_at AND counterpart.effective_at=NEW.effective_at
            AND shared.url=NEW.urls->>0
            AND shared.url NOT IN ('https://theresetcompany.ai', 'https://codex-reset.com/api/feed')
            AND (
                unixepoch(other.body->>'observed_at') / 300 < CAST(NEW.now AS INTEGER) / 300
                OR EXISTS (SELECT 1 FROM outbox WHERE event_id=other.id)
            )
      );

    INSERT OR IGNORE INTO evidence(event_id, url)
    SELECT event_id, value FROM reports, json_each(NEW.urls)
    WHERE series = NEW.series;
END;
