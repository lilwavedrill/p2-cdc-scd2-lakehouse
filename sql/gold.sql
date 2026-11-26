CREATE SCHEMA IF NOT EXISTS scd.gold;

CREATE OR REPLACE VIEW scd.gold.accounts_current AS
SELECT account_id, owner_name, status, valid_from
FROM scd.dim.accounts
WHERE is_current = true;

CREATE OR REPLACE VIEW scd.gold.account_versions AS
SELECT account_id, owner_name, status, valid_from, valid_to, is_current, event_id
FROM scd.dim.accounts;
