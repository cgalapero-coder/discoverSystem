# Pendientes y bloqueos para descubrimiento autónomo

Este archivo enumera lo que falta para pasar de los puertos internos existentes
a un flujo autónomo real. No contiene secretos. La evidencia procede del código
local de `discoverSystem` y, donde se indica, de los repositorios vecinos
`engineBroker` y `manageDatabase` disponibles en el workspace.

## Estado implementado

- `DiscoveryScheduler` consulta por REST síncrono a `webSearch` tres búsquedas
  generales declaradas en `DiscoveryQueries`. No invoca Tavily ni
  `engineBroker`.
- El pipeline anterior `AutonomousDiscoveryService` y los puertos
  `DiscoveryProvider` → `DiscoveryEvaluator` → `DiscoveryFindingRepository`
  siguen separados; el scheduler de esta prueba de concepto no los utiliza.
- Los resultados `webSearch` se agrupan por URL y se clasifican en
  `discoverSystem` a partir de palabras clave observadas en título/fragmento.
  Una página puede tener múltiples categorías. El JSON provisional se imprime
  de forma legible, no se persiste.
- Cada clasificación se marca no verificada; los extractos y query sirven como
  evidencia textual. No se asigna confianza ni se afirma fiabilidad.
- El producer Kafka personalizado se crea desde `KafkaProperties`, para heredar
  `spring.kafka.properties` junto con las propiedades del producer. Así, la
  configuración SASL de `application.yml` llega también al productor, no solo a
  consumidores configurados por Spring Boot.
- Las pruebas unitarias verifican el logging del scheduler, el contrato HTTP de
  `webSearch` contra un servidor local y que el producer hereda las
  propiedades SASL de `KafkaProperties`.
- El flujo separado de solicitudes Kafka existentes se conserva por ahora:
  `DiscoveryRequestListener` → `DiscoveryWorkflow` → REST `engineBroker` →
  `manageDatabase.discoveryResults`. No lo invoca el scheduler.

## Contrato de búsqueda integrado

Se inspeccionó el `SearchController` real de `webSearch`. Su contrato es
`GET /api/v1/search?q=<texto>&limit=<opcional>` y devuelve
`{"results":[{"site":"...","reason":"...","details":"...","risks":[]}]}`.
`reason` contiene el título disponible en texto descriptivo y `details` el
extracto indexado. `WebSearchRestClient` espera sincrónicamente el HTTP, usa el
límite configurado y falla explícitamente ante códigos HTTP no 2xx, timeout o
respuesta inválida.

Las consultas genéricas están en `DiscoveryQueries`:

1. Instrumentos financieros: acciones, bonos, fondos y ETF.
2. Recomendaciones de inversión publicadas.
3. Noticias económicas.

Los términos son editables en ese archivo; no incluyen mercado, ticker o región
fija. Por cada query se solicitan hasta `DISCOVER_SEARCH_RESULTS_PER_QUERY`
(1–20, default 5). El índice local solo puede devolver páginas previamente
indexadas/crawleadas: la cobertura depende de las fuentes y configuración de
Nutch/OpenSearch de `webSearch`, no equivale a una búsqueda web en vivo.

`ProvisionalPageClassifier` combina resultados repetidos por URL y registra:
URL, dominio, título extraído del `reason`, hora observada, categoría(s),
subtipos detectados (incluido `OTHER` cuando se detectan instrumentos sin un
subtipo conocido), extractos y queries. `publishedAt` es `null` porque el
contrato no devuelve esa fecha. La extracción de entidades/identificadores
reconoce solo etiquetas explícitas como `company:`, `ticker:`, `ISIN:` y `LEI:`;
no valida sus valores. Mercado, región y periodo requieren etiquetas explícitas.
Las categorías y preguntas sugeridas son provisionales/no verificadas; una
coincidencia léxica no comprueba veracidad, vigencia ni credibilidad editorial.

`DISCOVER_WEBSEARCH_BASE_URL` (default de YAML
`http://127.0.0.1:8093`) debe apuntar a `webSearch`;
`DISCOVER_WEBSEARCH_TIMEOUT` define el timeout HTTP (default `10s`) y
`DISCOVER_SEARCH_RESULTS_PER_QUERY` el tope por query (default `5`). En Docker,
`127.0.0.1` señala el propio contenedor: configura una URL alcanzable desde
discoverSystem y haz que webSearch escuche en una interfaz accesible. En el
workspace consultado, webSearch se vincula por defecto a `127.0.0.1:8093`,
adecuado solo cuando ambos procesos comparten host.

Las pruebas HTTP usan un servidor local; no verifican que webSearch/OpenSearch
estén levantados ni que el índice tenga documentos. Para ver resultados reales
del índice hay que arrancar ambos servicios y contar con páginas indexadas.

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

Ese contrato **no es un contrato de fuentes descubiertas o hallazgos**. Aunque
`discoveryResults` admite CRUD firmado, solo representa resultados de
ejecuciones; no acepta la semántica ni el esquema de páginas candidatas. No se
debe reutilizar para enviar documentos distintos. El puerto
`DiscoveryFindingRepository` no tiene implementación. Antes de conectarlo a
`manageDatabase` hace falta:

1. Nombre de colección soportado y esquema/versionado de fuente y hallazgo.
2. Operaciones de creación, consulta y actualización, con sus sobres Kafka y
   respuestas de éxito/error.
3. Clave de negocio única y alcance de deduplicación, confirmados por el dueño
   del contrato.
4. Semántica de actualización/retirada de hallazgos existentes.
5. Regla de firma/autorización para esa colección y configuración de la clave.
6. Cambios en `manageDatabase` para registrar la nueva colección/esquema,
   validarlo por operación y exponer el contrato acordado.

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

## Pruebas y siguientes pasos

- Ejecutar contra `webSearch` y un índice real; ajustar queries y categorías
  según la relevancia observada.
- Añadir pruebas de integración para servicio no disponible, timeout, índice
  vacío y disponibilidad/calidad de datos del entorno de prueba.
- Pruebas de evaluación con criterios y ejemplos aceptados/rechazados aprobados.
- Pruebas de persistencia con el contrato real de `manageDatabase`, firma y
  deduplicación concurrente.
- Prueba de integración del caller BI con `engineBroker`, autenticación,
  correlación y respuesta reales.
- Prueba de configuración Kafka con SASL y broker de integración; por ahora solo
  se verifica unitariamente que el producer hereda las propiedades configuradas.
