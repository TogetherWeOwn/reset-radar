DROP TRIGGER move_announcement;

CREATE TRIGGER move_announcement AFTER UPDATE OF event_id ON reports
WHEN OLD.event_id<>NEW.event_id AND NEW.topic->>'$[3]'='announced' BEGIN
    -- A pre-upgrade report may already have returned to a departed event.
    -- The outer reports UPSERT can override INSERT OR IGNORE here.
    INSERT INTO superseded_reports(series, event_id)
    SELECT OLD.series, OLD.event_id WHERE OLD.effective_at<>NEW.effective_at
    ON CONFLICT(series, event_id) DO NOTHING;

    INSERT OR IGNORE INTO evidence(event_id, url)
    SELECT NEW.event_id, value FROM json_each(OLD.urls)
    WHERE OLD.active=1 AND OLD.effective_at=NEW.effective_at;
END;

DROP TRIGGER merge_report;

CREATE TRIGGER merge_report INSTEAD OF INSERT ON incoming BEGIN
    INSERT INTO reports(series, source, topic, effective_at, predicted, event_id)
    VALUES (NEW.series, NEW.source, NEW.topic, NEW.effective_at, NEW.body->>'status'='predicted', COALESCE((
        SELECT candidate.event_id FROM report_match_topics AS candidate
        LEFT JOIN reports prior ON prior.series=NEW.series
        WHERE candidate.series<>NEW.series AND match_topic=NEW.topic
          AND (match_source IS NULL OR match_source=NEW.source)
          AND candidate.effective_at BETWEEN NEW.effective_at - 600 AND NEW.effective_at + 600
          -- Restore an unchanged Index report to its previous event while
          -- a compatible report is still in range. A more distant peer
          -- that joined during withdrawal cannot undo that match.
          AND ((
              NEW.source='index' AND prior.active=0 AND prior.effective_at=NEW.effective_at
              AND prior.event_id=candidate.event_id
          ) OR (
              -- New matches must fit the whole group, not just one report.
              abs(candidate.effective_at - NEW.effective_at) <= tolerance
              AND NOT EXISTS (
                  SELECT 1 FROM active_reports AS peer
                  WHERE peer.event_id=candidate.event_id AND peer.series<>NEW.series AND (
                      abs(peer.effective_at - NEW.effective_at)>600
                      OR (peer.source=NEW.source AND peer.effective_at<>NEW.effective_at)
                      OR (peer.source<>'index' AND NEW.source<>'index' AND peer.topic<>NEW.topic)
                  )
              )
              AND (event_time=NEW.effective_at OR prior.series IS NULL
                   OR prior.event_id<>candidate.event_id)
          ))
          -- Even an unchanged return must not fall back to a schedule
          -- this announcement previously left.
          AND NOT EXISTS (
              SELECT 1 FROM superseded_reports
              WHERE series=NEW.series AND event_id=candidate.event_id
          )
          AND (NEW.body->>'status'<>'announced' OR prior.series IS NULL
               OR prior.effective_at=NEW.effective_at OR candidate.effective_at=NEW.effective_at)
        ORDER BY (NEW.source='index' AND prior.event_id=candidate.event_id) DESC,
                 abs(candidate.effective_at - NEW.effective_at), match_source IS NOT NULL, seq LIMIT 1
    ), NEW.report_id))
    ON CONFLICT(series) DO UPDATE SET active=1, effective_at=excluded.effective_at, event_id=excluded.event_id
    WHERE active=0 OR (NEW.body->>'status'<>'confirmed' AND effective_at<>NEW.effective_at);

    INSERT OR IGNORE INTO events(id, source, topic, effective_at, body)
    SELECT NEW.report_id, NEW.source, NEW.topic, NEW.effective_at, NEW.body
    WHERE (SELECT event_id FROM reports WHERE series = NEW.series) = NEW.report_id;

    UPDATE reports SET urls=NEW.urls
    WHERE series=NEW.series AND NEW.body->>'status'='announced' AND urls IS NOT NEW.urls;

    -- Reassign active exact support for a correction, including a return
    -- to an old time. The old event and its evidence remain in history.
    UPDATE reports SET event_id=NEW.report_id
    WHERE NEW.body->>'status'='announced' AND active=1 AND effective_at=NEW.effective_at
      AND EXISTS (
          SELECT 1 FROM report_match_topics AS candidate
          WHERE candidate.series=reports.series AND match_topic=NEW.topic
            AND (match_source IS NULL OR match_source=NEW.source)
            -- An Index correction can take exact all or weekly support,
            -- never both. Prefer the same scope as in candidate selection.
            AND (NEW.source<>'index' OR candidate.topic=NEW.topic OR NOT EXISTS (
                SELECT 1 FROM active_reports AS exact
                WHERE exact.source<>'index' AND exact.topic=NEW.topic
                  AND exact.effective_at=NEW.effective_at
            ))
            AND (event_time<>NEW.effective_at OR EXISTS (
                SELECT 1 FROM superseded_reports
                WHERE series=NEW.series AND event_id=candidate.event_id
            ))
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
