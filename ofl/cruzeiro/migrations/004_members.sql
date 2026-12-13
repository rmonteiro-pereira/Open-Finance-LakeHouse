-- The table lock prevents writes while the deleted-account guard is temporarily disabled.
LOCK TABLE users IN ACCESS EXCLUSIVE MODE;
ALTER TABLE users DISABLE TRIGGER account_integrity;
UPDATE users SET role = 'member' WHERE role = 'reader';
ALTER TABLE users ENABLE TRIGGER account_integrity;
ALTER TABLE users DROP CONSTRAINT users_role_check;
ALTER TABLE users ADD CONSTRAINT users_role_check CHECK (role IN ('member', 'owner'));
ALTER TABLE invites DROP COLUMN role;
