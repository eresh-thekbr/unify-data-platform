-- Schema and checkpoint Volume for one DCA environment. ${env} is dev, qa or prod.
CREATE SCHEMA IF NOT EXISTS workspace.dca_${env}
COMMENT 'Device Compute Analytics, medallion layers on Iceberg';

CREATE VOLUME IF NOT EXISTS workspace.dca_${env}.checkpoints
COMMENT 'Structured Streaming checkpoints for the bronze and silver streams';
