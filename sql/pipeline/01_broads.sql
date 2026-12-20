-- Tablas propias del pipeline. No dependen de cómo llegan los pagos ni de las tablas de origen.

CREATE SCHEMA IF NOT EXISTS broads;

CREATE TABLE IF NOT EXISTS broads.t11_transaction_event (
  transaction_id STRING,
  payment_id STRING,
  transaction_number INT,
  transaction_count INT,
  payment_date DATE,
  payment_time STRING,
  paid_at TIMESTAMP,
  company_ruc STRING,
  company_name STRING,
  account_number_hash STRING,
  account_last4 STRING,
  service_code STRING,
  service_name STRING,
  service_category STRING,
  channel_code STRING,
  channel_name STRING,
  customer_code STRING,
  document_number STRING,
  debt_period STRING,
  due_date DATE,
  currency STRING,
  transaction_amount DECIMAL(15,2),
  commission_amount DECIMAL(15,2),
  net_amount DECIMAL(15,2),
  payment_amount DECIMAL(15,2),
  credit_mode STRING,
  credit_date DATE,
  credit_time STRING,
  rejected_value STRING COMMENT 'Registro original cuando no cumple el contrato, nulo si es válido',
  ingested_at TIMESTAMP
) COMMENT 'Transacciones recibidas por consulta o por el tópico, incluidas repetidas y rechazadas';

-- t12 es de la versión que regenera el archivo completo, y esta usa su propia tabla para que
-- ambas puedan convivir en el mismo catálogo.
CREATE TABLE IF NOT EXISTS broads.t13_broad_append (
  definition STRING COMMENT 'Nombre del archivo en definitions/, sin extensión',
  payment_date DATE,
  ingested_until BIGINT COMMENT 'Mayor ingestion_order incluido en el archivo',
  location STRING,
  records BIGINT COMMENT 'Transacciones agregadas en esta pasada',
  file_size BIGINT COMMENT 'Bytes del archivo después de esta pasada',
  file_records BIGINT COMMENT 'Transacciones del archivo después de esta pasada',
  appended_at TIMESTAMP
) COMMENT 'Pasadas que agregaron transacciones a un archivo. La última fila de cada día manda';

-- Tabla ancha de la que salen los broads: una fila por transacción, sin repetidos ni rechazados.
-- payment_date va en PARTITION BY para que el filtro por fecha no recorra toda la tabla.
CREATE OR REPLACE VIEW broads.broad_transaction AS
-- ingestion_order son microsegundos: ordena las llegadas sin depender de la zona horaria.
SELECT
  * EXCEPT (rejected_value, ingested_at, event_order),
  unix_micros(ingested_at) AS ingestion_order
FROM (
  SELECT
    *,
    row_number() OVER (PARTITION BY transaction_id, payment_date ORDER BY ingested_at) AS event_order
  FROM broads.t11_transaction_event
  WHERE rejected_value IS NULL
) AS events
WHERE event_order = 1;
