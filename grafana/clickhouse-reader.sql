CREATE SETTINGS PROFILE IF NOT EXISTS grafana_reader_profile
SETTINGS
    readonly = 1,
    max_execution_time CHANGEABLE_IN_READONLY;

CREATE USER IF NOT EXISTS grafana_reader
IDENTIFIED WITH sha256_password BY 'grafana_demo'
SETTINGS PROFILE grafana_reader_profile;

GRANT SELECT ON metrics.* TO grafana_reader;
