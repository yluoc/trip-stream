-- Data-quality checks (spark-jobs DataQuality) share dq_results with parity_check's per-category
-- counts. A check writes one row, category 'result': the measured value (null when it can't be
-- evaluated, e.g. too little history), the bound it was held to and whether it passed.
ALTER TABLE dq_results ALTER COLUMN count DROP NOT NULL;
ALTER TABLE dq_results ADD COLUMN IF NOT EXISTS severity text;
ALTER TABLE dq_results ADD COLUMN IF NOT EXISTS value double precision;
ALTER TABLE dq_results ADD COLUMN IF NOT EXISTS threshold double precision;
ALTER TABLE dq_results ADD COLUMN IF NOT EXISTS passed boolean;
