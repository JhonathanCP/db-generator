-- Recaudación: deudas, pagos, transacciones y abonos. Son tablas del sistema de origen: el pipeline
-- solo las lee, y solo cuando source = "select".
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
