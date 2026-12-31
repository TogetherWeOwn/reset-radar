DROP TRIGGER leave_index_match;

-- Remember the Index schedule even when Codex gives a slightly different
-- time. Only a shared event establishes that an offset report belongs to
-- this match. An exact all-scope sibling can still have its own key.
CREATE TRIGGER leave_index_match BEFORE UPDATE OF effective_at ON reports
WHEN OLD.effective_at<>NEW.effective_at
 AND OLD.topic='["codex","all","reset","announced"]' BEGIN
    INSERT INTO index_all_matches(series, effective_at, event_id)
    SELECT i.series, i.effective_at, a.event_id
    FROM reports i JOIN active_reports a ON a.topic=i.topic
    WHERE i.source='index' AND a.source='codex'
      AND a.effective_at BETWEEN OLD.effective_at - 600 AND OLD.effective_at + 600
      AND i.effective_at BETWEEN OLD.effective_at - 600 AND OLD.effective_at + 600
      AND (i.series=OLD.series OR a.series=OLD.series)
      AND (a.effective_at=i.effective_at OR a.event_id=i.event_id)
    ON CONFLICT DO NOTHING;
END;
