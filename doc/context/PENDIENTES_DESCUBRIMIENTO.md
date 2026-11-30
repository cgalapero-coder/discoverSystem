# Pendientes y bloqueos para descubrimiento autónomo

Este archivo enumera lo que falta para pasar de los puertos internos existentes
a un flujo autónomo real. No contiene secretos. La evidencia procede del código
local de `discoverSystem` y, donde se indica, de los repositorios vecinos
`engineBroker` y `manageDatabase` disponibles en el workspace.

## Estado implementado

- `DiscoveryScheduler` invoca `AutonomousDiscoveryUseCase` con mercado,
  instrumento y objetivo configurados. No invoca `engineBroker`.
- `AutonomousDiscoveryService` define el pipeline interno:
  `DiscoveryProvider` → `DiscoveryEvaluator` → `DiscoveryFindingRepository`.
- No se añadió ningún proveedor, regla de evaluación ni adaptador de persistencia
  ficticio. Si falta una de esas piezas, la ejecución no se declara exitosa; el
  scheduler registra la ejecución como omitida o fallida.
- El producer Kafka personalizado se crea desde `KafkaProperties`, para heredar
  `spring.kafka.properties` junto con las propiedades del producer. Así, la
  configuración SASL de `application.yml` llega también al productor, no solo a
  consumidores configurados por Spring Boot.
- Las pruebas unitarias verifican que el scheduler usa el caso de uso autónomo,
  que las ejecuciones sin configuración se registran como omitidas y los errores
  como fallidos (nunca como completados), y que el producer hereda las
  propiedades SASL de `KafkaProperties`.
- El flujo separado de solicitudes Kafka existentes se conserva por ahora:
  `DiscoveryRequestListener` → `DiscoveryWorkflow` → REST `engineBroker` →
  `manageDatabase.discoveryResults`. No lo invoca el scheduler.

## Información que falta para proveedores

No existe una implementación `DiscoveryProvider` en `discoverSystem`. El
adaptador de fuentes encontrado en `engineBroker` se llama
`NoExternalResearchSourceAdapter` y devuelve una lista vacía. Para añadir un
proveedor real hay que decidir y documentar:

1. Proveedor(es) aprobados, endpoint/base URL, versión y operación de consulta.
2. Esquema de request/response, identificador estable de fuente y paginación.
3. Autenticación, ubicación/rotación de credenciales y permisos de red.
4. Cuotas, rate limit, timeouts, reintentos, caché y tratamiento de errores.
5. Requisitos de procedencia, licencia, retención y datos personales.
6. Cómo mapear cada respuesta al modelo interno de `DiscoveredSource` y
   `DiscoveryFinding`.

No se deben reutilizar fuentes de `engineBroker` como proveedores de
`discoverSystem` sin un contrato de integración que lo autorice. El adaptador
actual de `engineBroker` tampoco obtiene evidencia externa.

## Reglas de evaluación pendientes

`DiscoveryEvaluator` es solamente un puerto. Faltan las reglas para distinguir
hechos, inferencias y hallazgos; criterios de aceptación/rechazo, confianza o
prioridad; fuentes de evidencia suficientes; y el procedimiento para actualizar
o retirar hallazgos obsoletos. No hay comportamiento de evaluación productivo
implementado.

## Persistencia e idempotencia pendientes

El contrato vecino de `manageDatabase` confirma una colección específica
`discoveryResults`, cuyo documento almacena resultados de ejecución:
`id`, `instanceId`, `taskId`, `correlationId`, `profile`, `contractVersion`,
`configVersion`, `status`, errores, `result` y `occurredAt`. La operación `CREATE`
requiere firma HMAC por instancia y trata como idempotente la repetición del
mismo `id`/instancia/tarea/correlación.

Ese contrato **no es un contrato de fuentes descubiertas o hallazgos**. No se
debe reutilizar `discoveryResults` para enviar documentos con otra semántica. El
puerto `DiscoveryFindingRepository` no tiene implementación. Antes de conectarlo
a `manageDatabase` hace falta:

1. Nombre de colección soportado y esquema/versionado de fuente y hallazgo.
2. Operaciones de creación, consulta y actualización, con sus sobres Kafka y
   respuestas de éxito/error.
3. Clave de negocio única y alcance de deduplicación, confirmados por el dueño
   del contrato.
4. Semántica de actualización/retirada de hallazgos existentes.
5. Regla de firma/autorización para esa colección y configuración de la clave.

Hasta recibir esos datos, el scheduler no envía mensajes de fuentes/hallazgos a
`manageDatabase`; tampoco se afirma deduplicación ni exactly-once para el nuevo
flujo.

## Flujo BI → engineBroker y listener Kafka existente

En `engineBroker` sí se encontró `POST /api/v1/research`. Su request local
requiere `market` (máximo 100 caracteres), `instrument` (200), `objective`
(2000) y `simulation=true`; admite `userId` (200) y `userRole` (100) opcionales.
La respuesta `ResearchResult` incluye `executionId`, `status`, `summary`,
`conclusions`, `evidence`, `uncertainties`, `simulation`, flags de persistencia
y `persistedDataCount`.

Sin embargo:

- No se encontró código fuente de BI en el repositorio `automaticBroker`
  disponible; allí solo hay documentación de contexto. No se puede verificar
  que BI llame directamente a esa ruta.
- No se encontró una configuración de autenticación/autorización de esa ruta en
  el controller ni en las dependencias del servicio. Hay que confirmar el
  mecanismo de seguridad requerido antes de publicar o consumir la API.
- `DiscoveryRequestListener` sigue aceptando un envelope Kafka explícito y
  `DiscoveryWorkflow` llama a `engineBroker` por REST para esas solicitudes. Esa
  ruta no es autónoma, pero tampoco demuestra el requisito de que la investigación
  la inicie BI directamente por REST.

Hace falta confirmar quién produce en el topic de `DiscoveryRequestListener`,
qué clientes lo usan y si el listener debe retirarse. Hasta entonces se conserva
para no eliminar silenciosamente el contrato Kafka existente; el scheduler ya
está desacoplado de él.

## Kafka SASL

`application.yml` define protocolo, mecanismo JAAS y credenciales mediante
variables de entorno. Antes, `KafkaConfiguration` construía manualmente el
producer solo con broker y serializers, omitiendo esas propiedades. Ahora usa
`KafkaProperties.buildProducerProperties()`, que hereda también la configuración
de seguridad. `mac.env` es local e ignorado por Git; las credenciales se deben
mantener fuera de archivos versionados y logs.

## Topología y operación

El scheduler se ejecuta en cada proceso. Antes de desplegar más de una réplica,
hay que decidir si habrá elección de líder o coordinación distribuida para evitar
ejecuciones duplicadas. El intervalo se configura en
`DISCOVER_SCHEDULE_FIXED_DELAY_MS`.

El listener de respuestas de `manageDatabase` es parte del intercambio Kafka
request/response usado por el flujo explícito actual; no es un proveedor de
descubrimiento. El listener de solicitudes de `discoverSystem` es una entrada
separada, no la entrada REST de BI.

## Pruebas necesarias cuando lleguen los contratos

- Pruebas de mapeo y errores por proveedor, incluyendo rate limits/timeouts.
- Pruebas de evaluación con criterios y ejemplos aceptados/rechazados aprobados.
- Pruebas de persistencia con el contrato real de `manageDatabase`, firma y
  deduplicación concurrente.
- Prueba de integración del caller BI con `engineBroker`, autenticación,
  correlación y respuesta reales.
- Prueba de configuración Kafka con SASL y broker de integración; por ahora solo
  se verifica unitariamente que el producer hereda las propiedades configuradas.
