-- Catálogo maestro: empresas, cuentas, servicios, canales y configuración.
-- Las columnas active y enabled son interruptores: se cambian con un UPDATE y el simulador los respeta.

CREATE SCHEMA IF NOT EXISTS service_catalog;

CREATE TABLE IF NOT EXISTS service_catalog.t01_company (
  company_id INT,
  ruc STRING COMMENT '11 dígitos',
  legal_name STRING,
  trade_name STRING,
  industry STRING,
  active BOOLEAN,
  updated_at TIMESTAMP
) COMMENT 'Empresas afiliadas a la recaudación';

CREATE TABLE IF NOT EXISTS service_catalog.t02_account (
  account_id INT,
  company_id INT,
  account_number_hash STRING COMMENT 'HMAC-SHA256 en hexadecimal, sal y clave fuera de la tabla',
  account_last4 STRING COMMENT 'Últimos 4 dígitos, para identificar la cuenta sin exponerla',
  account_type STRING COMMENT 'CORRIENTE o AHORROS',
  currency STRING COMMENT 'PEN o USD',
  holder_name STRING,
  active BOOLEAN,
  updated_at TIMESTAMP
) COMMENT 'Cuentas donde se abona a las empresas';

CREATE TABLE IF NOT EXISTS service_catalog.t03_service (
  service_id INT,
  company_id INT,
  service_code STRING,
  service_name STRING,
  category STRING COMMENT 'LUZ, AGUA, GAS, TELEFONIA, INTERNET, EDUCACION, SEGUROS, MUNICIPALIDAD',
  currency STRING,
  active BOOLEAN,
  updated_at TIMESTAMP
) COMMENT 'Servicios que cada empresa cobra';

CREATE TABLE IF NOT EXISTS service_catalog.t04_channel (
  channel_id INT,
  channel_code STRING,
  channel_name STRING,
  channel_type STRING COMMENT 'DIGITAL o PRESENCIAL',
  active BOOLEAN,
  updated_at TIMESTAMP
) COMMENT 'Canales de pago';

CREATE TABLE IF NOT EXISTS service_catalog.t05_service_channel (
  service_id INT,
  channel_id INT,
  enabled BOOLEAN COMMENT 'Interruptor: si el servicio se puede pagar por este canal',
  updated_at TIMESTAMP
) COMMENT 'Canales habilitados por servicio';

CREATE TABLE IF NOT EXISTS service_catalog.t06_service_config (
  service_id INT,
  account_id INT COMMENT 'Cuenta que recibe el abono',
  credit_mode STRING COMMENT 'ONLINE, BACKGROUND o BATCH',
  credit_interval_minutes INT COMMENT 'Solo BACKGROUND: cada cuánto se abona',
  credit_cutoff_time STRING COMMENT 'Solo BATCH: hora de corte HH:mm',
  commission_type STRING COMMENT 'FIXED (monto por transacción) o PERCENT (porcentaje del monto)',
  commission_value DECIMAL(9,4),
  updated_at TIMESTAMP
) COMMENT 'Cómo se abona a la empresa y qué comisión se le cobra';
