-- Transacciones del origen desde :since_date, con todo lo que llevan los broads.
-- Si las tablas reales son otras, cambia solo esta consulta: debe devolver estas mismas columnas.
-- Son LEFT JOIN para que una transacción sin su empresa o su abono se registre como rechazada
-- en lugar de desaparecer.
SELECT
  t.transaction_id,
  t.payment_id,
  t.transaction_number,
  p.transaction_count,
  p.payment_date,
  p.payment_time,
  p.paid_at,
  c.ruc AS company_ruc,
  c.legal_name AS company_name,
  a.account_number_hash,
  a.account_last4,
  s.service_code,
  s.service_name,
  s.category AS service_category,
  ch.channel_code,
  ch.channel_name,
  p.customer_code,
  d.document_number,
  d.period AS debt_period,
  d.due_date,
  p.currency,
  t.amount AS transaction_amount,
  t.commission_amount,
  t.net_amount,
  p.total_amount AS payment_amount,
  cr.credit_mode,
  cr.credit_date,
  cr.credit_time
FROM cash_collection.t09_payment_transaction AS t
LEFT JOIN cash_collection.t08_payment AS p ON p.payment_id = t.payment_id
LEFT JOIN cash_collection.t07_debt AS d ON d.debt_id = t.debt_id
LEFT JOIN cash_collection.t10_company_credit AS cr ON cr.credit_id = t.credit_id
LEFT JOIN service_catalog.t03_service AS s ON s.service_id = p.service_id
LEFT JOIN service_catalog.t01_company AS c ON c.company_id = s.company_id
LEFT JOIN service_catalog.t02_account AS a ON a.account_id = cr.account_id
LEFT JOIN service_catalog.t04_channel AS ch ON ch.channel_id = p.channel_id
WHERE t.payment_date >= :since_date
