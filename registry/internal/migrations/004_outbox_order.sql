CREATE INDEX outbox_pending_subject ON outbox(subject,created_at,event_id) WHERE status='pending';
