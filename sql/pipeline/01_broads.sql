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
) CLUSTER BY (payment_date) COMMENT 'Transacciones recibidas por consulta o por el tópico, incluidas repetidas y rechazadas';

-- t12 es de la versión de master. Esta usa sus propias tablas para que ambas puedan convivir.
CREATE TABLE IF NOT EXISTS broads.t13_file_delivery (
  definition STRING COMMENT 'Nombre del archivo en definitions/, sin extensión',
  file_mode STRING COMMENT 'incremental o new_only: cada modo lleva su propia cuenta',
  payment_date DATE,
  file_sequence INT COMMENT 'Número del archivo dentro del día, 0 en el modo incremental',
  ingested_after BIGINT COMMENT 'La entrega tiene lo recibido después de este ingestion_order',
  ingested_until BIGINT COMMENT 'y hasta este',
  location STRING,
  records BIGINT COMMENT 'Transacciones de esta entrega',
  day_records BIGINT COMMENT 'Transacciones del día entregadas hasta aquí',
  file_size BIGINT COMMENT 'Bytes del archivo después de esta entrega',
  delivered_at TIMESTAMP
) COMMENT 'Entregas de cada archivo. La última fila de cada día manda';

-- Tabla pequeña que evita recorrer t11: dice desde dónde hay que volver a mirar.
CREATE TABLE IF NOT EXISTS broads.t14_review_mark (
  process STRING,
  reviewed_until BIGINT COMMENT 'Microsegundos. Lo anterior ya se revisó',
  marked_at TIMESTAMP
) COMMENT 'Hasta dónde revisó cada proceso. La última fila de cada uno manda';

-- Tabla ancha de la que salen los broads: una fila por transacción, la primera que llegó.
-- Se filtra por payment_date e ingestion_order: así solo se leen completas las filas de la pasada,
-- y del resto del día nada más los identificadores. Por eso no usa un único row_number, que
-- obligaría a ordenar el día entero en cada pasada.
CREATE OR REPLACE VIEW broads.broad_transaction AS
-- ingestion_order son microsegundos: ordena las llegadas sin depender de la zona horaria.
SELECT
  * EXCEPT (rejected_value, ingested_at, copy_number),
  unix_micros(ingested_at) AS ingestion_order
FROM (
  SELECT
    *,
    row_number() OVER (
      PARTITION BY transaction_id, payment_date, ingested_at ORDER BY payment_id
    ) AS copy_number
  FROM broads.t11_transaction_event
  WHERE rejected_value IS NULL
) AS event
WHERE copy_number = 1
  AND NOT EXISTS (
    -- MERGE: sin él, Spark puede cargar en memoria los identificadores de todo el día.
    SELECT /*+ MERGE(earlier) */ 1
    FROM broads.t11_transaction_event AS earlier
    WHERE earlier.rejected_value IS NULL
      AND earlier.payment_date = event.payment_date
      AND earlier.transaction_id = event.transaction_id
      AND earlier.ingested_at < event.ingested_at
  );
