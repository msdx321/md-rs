ALTER TABLE telegram_history ADD COLUMN media_key TEXT;
CREATE INDEX telegram_history_media ON telegram_history(media_key, completed_at);
