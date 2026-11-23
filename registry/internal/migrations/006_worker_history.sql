UPDATE messages SET markdown = '# ' || (envelope->>'type') || E'\n\n' ||
 jsonb_pretty(envelope->'payload') WHERE markdown IS NULL;

CREATE OR REPLACE FUNCTION task_transition() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF OLD.status<>NEW.status AND NOT (
  (OLD.status='created' AND NEW.status IN ('pending','cancelled','failed')) OR
  (OLD.status='pending' AND NEW.status IN ('running','cancelled','failed')) OR
  (OLD.status='running' AND NEW.status IN ('pending','waiting_for_recheck','completed','failed','cancelled')) OR
  (OLD.status='waiting_for_recheck' AND NEW.status IN ('pending','cancelled','failed'))) THEN
  RAISE EXCEPTION 'invalid task transition' USING ERRCODE='23514';
 END IF;
 NEW.updated_at=now(); RETURN NEW;
END $$;
