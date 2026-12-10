-- Idempotent access setup for databases created before app_analyst was added.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'app_analyst') THEN
        CREATE ROLE app_analyst LOGIN;
    END IF;
END $$;

-- dbt applies SELECT grants when it builds the selected analytics models.
GRANT USAGE ON SCHEMA analytics TO app_analyst;
REVOKE ALL ON public.answer_key FROM app_analyst;
