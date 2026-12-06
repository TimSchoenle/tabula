-- Deferrals of a task whose source was not ready yet (`FailureKind::NotReady`). A deferral spends
-- no attempt; the count is kept for operators and metrics.
ALTER TABLE tabula.tasks ADD COLUMN deferrals INTEGER NOT NULL DEFAULT 0 CHECK (deferrals >= 0);
