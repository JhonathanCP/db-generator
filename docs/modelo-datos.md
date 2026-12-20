# Modelo de datos del escenario de recaudación

Un banco cobra los servicios de muchas empresas (luz, agua, colegios) por sus canales y después les abona lo recaudado, menos una comisión. Todos los datos son ficticios.

## Relaciones

```mermaid
erDiagram
  t01_company ||--o{ t02_account : "recibe abonos en"
  t01_company ||--o{ t03_service : ofrece
  t03_service ||--o{ t05_service_channel : "se paga por"
  t04_channel ||--o{ t05_service_channel : habilita
  t03_service ||--|| t06_service_config : "se abona según"
  t02_account ||--o{ t06_service_config : "cuenta de abono"
  t03_service ||--o{ t07_debt : genera
  t08_payment ||--|{ t09_payment_transaction : contiene
  t07_debt ||--o| t09_payment_transaction : "se cancela con"
  t04_channel ||--o{ t08_payment : recibe
  t10_company_credit ||--|{ t09_payment_transaction : liquida
```

## Tablas

| Esquema | Tabla | Contenido |
|---|---|---|
| `service_catalog` | `t01_company` | Empresa: RUC, razón social, rubro |
| `service_catalog` | `t02_account` | Cuentas de la empresa: hash, últimos 4 dígitos, moneda, titular |
| `service_catalog` | `t03_service` | Servicios que cobra cada empresa |
| `service_catalog` | `t04_channel` | Yape, Banca Móvil, Banca por Internet, Ventanilla, Agente, Cajero |
| `service_catalog` | `t05_service_channel` | Interruptor de cada canal por servicio |
| `service_catalog` | `t06_service_config` | Modo de abono, cuenta de abono y comisión |
| `cash_collection` | `t07_debt` | Recibos de los clientes, pendientes o pagados |
| `cash_collection` | `t08_payment` | Pagos |
| `cash_collection` | `t09_payment_transaction` | Transacciones de cada pago |
| `cash_collection` | `t10_company_credit` | Abonos a las empresas |
| `cash_collection` | `t11_transaction_event` | Eventos recibidos del tópico |
| `cash_collection` | `broad_transaction` (vista) | Tabla ancha de la que salen los broads |

## Pago y transacción

Un **pago** es lo que el cliente hace una vez: un canal, una hora, un total. Una **transacción** es cada deuda que ese pago cancela.

Quien debe octubre, noviembre y diciembre y paga todo junto genera 1 pago y 3 transacciones. Los broads llevan una línea por transacción y repiten en cada una el total del pago (`payment_amount`), así que para sumar lo recaudado se usa `transaction_amount`.

La comisión está en la configuración del servicio y no en la empresa, porque una empresa puede tener varios servicios con tarifas distintas.

## Modos de abono

| Modo | Cuándo se abona | Abonos que genera |
|---|---|---|
| `ONLINE` | En el momento del pago | Uno por pago |
| `BACKGROUND` | Al cierre de cada ciclo, por defecto cada hora | Uno por servicio y ciclo |
| `BATCH` | A la hora de corte, por defecto 22:00; lo posterior pasa al día siguiente | Uno por servicio y día |

## Interruptores

Para apagar Yape en un servicio:

```sql
UPDATE service_catalog.t05_service_channel
SET enabled = false, updated_at = current_timestamp()
WHERE service_id = 1
  AND channel_id = (SELECT channel_id FROM service_catalog.t04_channel WHERE channel_code = 'YAPE');
```

La siguiente simulación ya no genera pagos por ahí. Funciona igual con `active` en empresas, cuentas, servicios y canales.

## Números de cuenta

Se guardan como HMAC-SHA256 con la sal y la clave de `config/account_hash.toml`, que son de prueba. En un entorno real van en un secret scope de Databricks.

Un hash no se puede revertir: sirve para cruzar cuentas, no para recuperar el número. Si algún archivo necesita el número real, esa columna debe cifrarse en lugar de hashearse.

## Evento del tópico

Tópico `cash-collection.payment-transactions.v1`, un mensaje JSON por transacción. La clave es `payment_id`, de modo que las transacciones de un pago llegan en orden. El mensaje lleva todas las columnas de `t11_transaction_event` salvo las dos últimas, así que el consumidor no necesita consultar otras tablas. Los importes viajan como texto para no perder precisión.

Si un mensaje llega repetido, la vista lo cuenta una sola vez. Si llega incompleto o ilegible, se guarda en `rejected_value` y la ingesta termina con error.
