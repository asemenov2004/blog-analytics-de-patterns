-- Лаба 3 (идемпотентность): роли и служебные таблицы в базе dwh. Скрипт идемпотентный.
-- dwh_loader — загрузчик без прав суперпользователя: может только создавать таблицы в схеме dwh.
-- dwh_archive — владелец «замороженных» версий (Proxy), войти под ней нельзя.
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'dwh_loader') THEN
        CREATE ROLE dwh_loader LOGIN PASSWORD 'dwh_loader';  -- учебный стенд, как blog/blog
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'dwh_archive') THEN
        CREATE ROLE dwh_archive NOLOGIN;
    END IF;
END $$;

\connect dwh
CREATE SCHEMA IF NOT EXISTS dwh;
GRANT USAGE, CREATE ON SCHEMA dwh TO dwh_loader;

-- Transactional Writer: журнал загрузок пишется в той же транзакции, что и данные часа
CREATE TABLE IF NOT EXISTS dwh.load_audit (
    run_id     text        NOT NULL,
    day_table  text        NOT NULL,
    hour       smallint    NOT NULL,
    rows       integer     NOT NULL,
    loaded_at  timestamptz NOT NULL DEFAULT now()
);

-- Keyed Idempotency: ключ строки — сама сущность (статья, начало окна)
CREATE TABLE IF NOT EXISTS dwh.article_windows (
    article_id   integer     NOT NULL,
    window_start timestamptz NOT NULL,
    visits       bigint      NOT NULL,
    batch_id     bigint      NOT NULL,
    PRIMARY KEY (article_id, window_start)
);
-- то же без идемпотентного ключа: суррогатный uuid на каждую выдачу строки
CREATE TABLE IF NOT EXISTS dwh.article_windows_uuid (
    row_id       uuid        PRIMARY KEY,
    article_id   integer     NOT NULL,
    window_start timestamptz NOT NULL,
    visits       bigint      NOT NULL,
    batch_id     bigint      NOT NULL
);
