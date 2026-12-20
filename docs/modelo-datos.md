# Modelo de datos

Un banco cobra los servicios de muchas empresas (luz, agua, colegios) por sus canales y después les abona lo recaudado, menos una comisión. Todos los datos de este repositorio son ficticios.

Hay dos grupos de tablas con dueños distintos:

- **Origen** (`service_catalog` y `cash_collection`, en `sql/source/`): el sistema de pagos. El pipeline solo las lee, y solo con `source = "select"`. Donde no hay un sistema real, las llena el simulador.
- **Pipeline** (`broads`, en `sql/pipeline/`): las crea y las llena el pipeline.

## Tablas de origen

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

Si tus tablas reales son otras, no hace falta copiar este modelo: basta con cambiar `config/select_new_transactions.sql` para que devuelva las mismas columnas.

## Tablas del pipeline

| Tabla | Contenido |
|---|---|
| `broads.t11_transaction_event` | Transacciones recibidas, por consulta o por el tópico |
| `broads.t13_file_delivery` | Cada entrega: qué archivo, qué transacciones incluye y cuántas van del día |
| `broads.t14_review_mark` | Hasta dónde revisó cada proceso, para no recorrer la historia |
| `broads.broad_transaction` (vista) | Tabla ancha de la que salen los broads, sin repetidas ni rechazadas |

Un día está pendiente cuando recibió transacciones que todavía no se entregaron. Por eso un pago que llega tarde se entrega con la fecha de su día, y una pasada sin novedades no escribe nada. `t12` es de la versión de `master`; aquí no se usa.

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

## Números de cuenta

Se guardan como HMAC-SHA256. La sal y la clave del simulador están en `simulator/config/account_hash.toml` y son de prueba. En un entorno real van en un secret scope de Databricks.

Un hash no se puede revertir: sirve para cruzar cuentas, no para recuperar el número. Si algún archivo necesita el número real, esa columna debe cifrarse en lugar de hashearse.

## Contrato de una transacción

Las columnas de `t11_transaction_event`, salvo las dos últimas, son el contrato. Se cumplen igual en los dos modos:

- **Consulta:** `config/select_new_transactions.sql` devuelve esas columnas.
- **Tópico:** `cash-collection.payment-transactions.v1` trae un mensaje JSON por transacción con esos campos. La clave es `payment_id`, de modo que las transacciones de un pago llegan en orden. Los importes viajan como texto para no perder precisión.

Todos los campos son obligatorios. Una transacción incompleta o ilegible se guarda en `rejected_value`, y el pipeline termina con error hasta que llegue corregida o se borre la fila:

```sql
SELECT transaction_id, rejected_value, ingested_at
FROM broads.t11_transaction_event
WHERE rejected_value IS NOT NULL;
```

Una transacción repetida se cuenta una sola vez.
