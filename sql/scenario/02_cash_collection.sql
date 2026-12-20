-- Recaudación: deudas, pagos, transacciones, abonos y eventos recibidos del tópico.
-- Un pago cancela una o varias deudas del mismo cliente y servicio, con una transacción por deuda.

CREATE SCHEMA IF NOT EXISTS cash_collection;

CREATE TABLE IF NOT EXISTS cash_collection.t07_debt (
  debt_id STRING,
  service_id INT,
  customer_code STRING COMMENT 'Código del cliente en la empresa, como el número de suministro',
  document_number STRING COMMENT 'Número de recibo',
  period STRING COMMENT 'AAAAMM',
  due_date DATE,
  currency STRING,
  amount DECIMAL(15,2),
  status STRING COMMENT 'PENDING o PAID',
  payment_id STRING COMMENT 'Pago que la canceló',
  issued_date DATE COMMENT 'Fecha de proceso en que se registró'
) COMMENT 'Documentos de deuda de los clientes';

CREATE TABLE IF NOT EXISTS cash_collection.t08_payment (
  payment_id STRING,
  service_id INT,
  channel_id INT,
  customer_code STRING,
  payment_date DATE COMMENT 'Fecha en Lima',
  payment_time STRING COMMENT 'HHmmss en Lima',
  paid_at TIMESTAMP,
  currency STRING,
  total_amount DECIMAL(15,2),
  transaction_count INT
) COMMENT 'Pagos: lo que el cliente hace una sola vez';

CREATE TABLE IF NOT EXISTS cash_collection.t09_payment_transaction (
  transaction_id STRING,
  payment_id STRING,
  transaction_number INT COMMENT 'Posición dentro del pago, desde 1',
  debt_id STRING,
  payment_date DATE,
  amount DECIMAL(15,2),
  commission_amount DECIMAL(15,2),
  net_amount DECIMAL(15,2) COMMENT 'Monto menos comisión: lo que recibe la empresa',
  credit_id STRING COMMENT 'Abono en el que se liquida'
) COMMENT 'Transacciones: una por cada deuda cancelada en un pago';

CREATE TABLE IF NOT EXISTS cash_collection.t10_company_credit (
  credit_id STRING,
  service_id INT,
  account_id INT,
  credit_mode STRING,
  credit_date DATE,
  credit_time STRING COMMENT 'HHmmss en Lima',
  currency STRING,
  gross_amount DECIMAL(15,2),
  commission_amount DECIMAL(15,2),
  net_amount DECIMAL(15,2),
  transaction_count INT,
  status STRING COMMENT 'CREDITED si es ONLINE, SCHEDULED en los demás modos'
) COMMENT 'Abonos a las empresas según el modo configurado';

CREATE TABLE IF NOT EXISTS cash_collection.t11_transaction_event (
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
  rejected_value STRING COMMENT 'Mensaje original cuando no cumple el contrato, nulo si es válido',
  ingested_at TIMESTAMP
) COMMENT 'Eventos del tópico tal como llegaron, incluidos repetidos y rechazados';

-- Tabla ancha de la que salen los broads: una fila por transacción, sin repetidos ni rechazados.
-- payment_date va en PARTITION BY para que el filtro por fecha no recorra toda la tabla.
CREATE OR REPLACE VIEW cash_collection.broad_transaction AS
SELECT * EXCEPT (rejected_value, ingested_at, event_order)
FROM (
  SELECT
    *,
    row_number() OVER (PARTITION BY transaction_id, payment_date ORDER BY ingested_at) AS event_order
  FROM cash_collection.t11_transaction_event
  WHERE rejected_value IS NULL
) AS events
WHERE event_order = 1;
