-- Index may share the weekly event even though an independent all-scope
-- report supports the same schedule. Remember that other key before either
-- report moves, including when Index is temporarily withdrawn.
CREATE TABLE index_all_matches (
    series TEXT NOT NULL REFERENCES reports(series),
    effective_at INTEGER NOT NULL,
    event_id TEXT NOT NULL REFERENCES events(id),
    PRIMARY KEY (series, effective_at, event_id)
);

-- Before 0004, departures weren't recorded. Index has one series per
-- provider, so its own events identify past schedules even on upgrade.
-- A peer's event time or cumulative evidence cannot establish that.
INSERT INTO superseded_reports(series, event_id)
SELECT i.series, e.id FROM reports i JOIN events e ON e.topic=i.topic AND e.source=i.source
WHERE i.source='index' AND i.topic='["codex","all","reset","announced"]'
  AND i.event_id<>e.id AND i.effective_at<>e.effective_at
ON CONFLICT DO NOTHING;

-- Before 0007 the two reports could leave separate keys for the same
-- schedule and converge on one revision. Recover the all-scope key so an
-- Index-first return doesn't take the weekly report with it.
INSERT INTO index_all_matches(series, effective_at, event_id)
SELECT DISTINCT i.series, prior.effective_at, prior.id
FROM reports i JOIN reports a ON a.event_id=i.event_id AND a.effective_at=i.effective_at
JOIN superseded_reports departed ON departed.series=a.series
JOIN events prior ON prior.id=departed.event_id AND prior.source=a.source AND prior.topic=a.topic
WHERE i.source='index' AND a.source='codex' AND a.topic=i.topic
  AND i.topic='["codex","all","reset","announced"]'
  AND prior.effective_at<>i.effective_at
  AND EXISTS (
      SELECT 1 FROM superseded_reports s JOIN events e ON e.id=s.event_id
      WHERE s.series=i.series AND e.source=i.source AND e.topic=i.topic
        AND e.effective_at=prior.effective_at
  );

CREATE TRIGGER leave_index_match BEFORE UPDATE OF effective_at ON reports
WHEN OLD.effective_at<>NEW.effective_at
 AND OLD.topic='["codex","all","reset","announced"]' BEGIN
    INSERT INTO index_all_matches(series, effective_at, event_id)
    SELECT i.series, i.effective_at, a.event_id
    FROM reports i JOIN active_reports a ON a.effective_at=i.effective_at AND a.topic=i.topic
    WHERE i.source='index' AND a.source='codex' AND i.effective_at=OLD.effective_at
      AND (i.series=OLD.series OR a.series=OLD.series)
    ON CONFLICT DO NOTHING;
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
              UNION ALL
              -- A Codex departure alone doesn't invalidate an unchanged Index.
              SELECT 1 FROM index_all_matches
              WHERE prior.effective_at<>NEW.effective_at AND series=NEW.series
                AND effective_at=NEW.effective_at AND event_id=candidate.event_id
          )
          -- If the exact all-scope match is a return, skipping it in favor
          -- of a weekly sibling would swallow the Index correction.
          AND NOT (NEW.source='index' AND prior.effective_at<>NEW.effective_at
                   AND candidate.topic<>NEW.topic AND EXISTS (
              SELECT 1 FROM index_all_matches
              WHERE series=NEW.series AND effective_at=NEW.effective_at
              UNION ALL
              SELECT 1 FROM active_reports AS exact
              JOIN superseded_reports AS departed ON departed.event_id=exact.event_id
              WHERE departed.series=NEW.series AND exact.topic=NEW.topic
                AND exact.effective_at=NEW.effective_at
          ))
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
                SELECT 1 FROM index_all_matches
                WHERE series=NEW.series AND effective_at=NEW.effective_at
                UNION ALL
                SELECT 1 FROM active_reports AS exact
                WHERE exact.source<>'index' AND exact.topic=NEW.topic
                  AND exact.effective_at=NEW.effective_at
            ))
            AND (event_time<>NEW.effective_at OR EXISTS (
                SELECT 1 FROM index_all_matches
                WHERE series=NEW.series AND effective_at=NEW.effective_at AND event_id=candidate.event_id
                UNION ALL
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
