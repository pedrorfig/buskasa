-- Email alerts for saved searches (src/alerts.py, after the weekly listings
-- run). Each email carries a link that stops the user's alerts without
-- signing in: this token, random per user, is what the link names.
ALTER TABLE app_users
    ADD COLUMN IF NOT EXISTS alerts_token uuid NOT NULL DEFAULT gen_random_uuid();
CREATE UNIQUE INDEX IF NOT EXISTS app_users_alerts_token_idx ON app_users (alerts_token);

-- New searches send alerts unless the user turns them off
ALTER TABLE user_saved_searches ALTER COLUMN notify SET DEFAULT true;
