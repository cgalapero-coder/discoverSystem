# Contexto del proyecto `discoverSystem`

Documento de referencia autocontenido sobre la arquitectura y el comportamiento
implementado en el repositorio. Describe el código actual, no una arquitectura
futura. Si este documento difiere del código, prevalece la implementación. No se
incluyen valores reales de credenciales, claves, direcciones privadas ni el
contenido de ficheros locales de entorno.

Actualizado: 2026-12-18 (rama `feature/MARKET_SOURCES`). Contexto global del
sistema: `automaticBroker/docs/context/PROJECT_CONTEXT.md`.

## 1. Propósito y límites

`discoverSystem` es un microservicio Java con Spring Boot que reúne dos flujos
distintos:

1. **Descubrimiento periódico de fuentes:** consulta por HTTP el índice OpenSearch
   publicado por `webSearch`, clasifica páginas con reglas léxicas provisionales
   y registra/actualiza cada fuente en `manageDatabase.discoveredSources`.
2. **Investigación explícita heredada:** consume tareas Kafka, valida su contexto,
   llama a `engineBroker` en modo simulación y persiste el resultado de esa
   ejecución en `manageDatabase.discoveryResults`.

El servicio no accede directamente a MongoDB, no contiene la interfaz de BI y no
expone una API HTTP propia. No llama a Tavily. El flujo autónomo no llama a
`engineBroker`; el flujo de investigación explícita sí lo hace.

La clasificación de páginas solo identifica señales textuales y de URL. No
confirma la veracidad, vigencia o fiabilidad de una página, no es una
recomendación financiera y no equivale a una evaluación de inversión.

## 2. Plataforma y estructura

| Aspecto | Implementación |
|---|---|
| Artifact | `com.gtech.automaticbroker:discover-system:0.1.0-SNAPSHOT` |
| Java | Compilación con `java.version=21` |
| Framework | Spring Boot 4.1.2 |
| Aplicación | `com.gtech.automaticbroker.discoversystem.Application` |
| Transporte | Spring Kafka; HTTP saliente con `java.net.http.HttpClient` |
| Configuración | `application.yml`, perfil local `application-local.yml` y variables de entorno |
| Scheduling | Spring Scheduling (`@EnableScheduling`) |
| Serialización | JSON mediante Jackson |
| Persistencia | No hay acceso MongoDB directo: se delega a `manageDatabase` por Kafka |

Paquetes principales:

```text
src/main/java/com/gtech/automaticbroker/discoversystem/
├── Application.java
├── application/     # scheduler, casos de uso y lógica de descubrimiento
├── config/          # propiedades, validación y Kafka
├── domain/          # tareas, resultados y datos de búsqueda
├── integration/     # clientes webSearch/engineBroker/manageDatabase y firma
└── messaging/       # listener Kafka, envelopes y respuesta
```

## 3. Arquitectura y flujos

```text
Flujo periódico:
DiscoveryScheduler
  -> ocho consultas parametrizadas a webSearch
  -> agrupa por URL canónica
  -> ProvisionalPageClassifier genera un snapshot JSON
  -> ManageDatabaseClient firma y publica UPSERT
  -> manageDatabase.discoveredSources

Flujo de tarea explícita:
Kafka discoverSystem.requests
  -> DiscoveryRequestListener
  -> DiscoveryWorkflow
     -> DiscoveryService valida instancia/perfil/payload
     -> EngineBrokerResearchClient POST /api/v1/research (simulation=true)
     -> ManageDatabaseClient CREATE discoveryResults
  -> Kafka discoverSystem.responses (solo si responseRequired=true)

Canal de persistencia compartido:
ManageDatabaseClient
  -> Kafka manageDatabase.requests
  -> ManageDatabaseResponseListener correlaciona manageDatabase.responses
```

### 3.1 Descubrimiento periódico

`Application` habilita la planificación. `DiscoveryScheduler` se ejecuta con el
intervalo `DISCOVER_SCHEDULE_FIXED_DELAY_MS` e inicia a los 100 ms. La búsqueda
secuencial ejecuta las ocho entradas declaradas en `DiscoveryQueries`:

| Categoría | Propósito de consulta |
|---|---|
| `FINANCIAL_INSTRUMENTS` | Búsqueda general de precios/datos de acciones, fondos, ETF, bonos, derivados y materias primas. |
| `FINANCIAL_INSTRUMENTS` | Listados estructurados que contengan columnas/señales como ISIN, Symbol y Last Price, además de rutas típicas de catálogos. |
| `INVESTMENT_RECOMMENDATIONS` | Ratings, recomendaciones, cambios de rating y objetivos de precio, con contexto de activos o emisores. |
| `ECONOMIC_DATA` | Indicadores y series macroeconómicas junto con contexto de dataset/portal/estadísticas. |
| `ECONOMIC_NEWS` | Noticias económicas con términos del tema y rutas editoriales/de prensa. |
| `INDEX_CONSTITUENTS` | Tablas de composición de índices bursátiles que nombran cada miembro con su ticker. |
| `EXCHANGE_LISTINGS` | Listados oficiales de bolsas (columna `Symbol`, rutas de descarga); BI los lee sin IA. |
| `COMPANY_NEWS` | Notas de prensa de empresas que identifican al emisor como `(NYSE: XXX)` o `(NASDAQ: XXX)`. |

`DiscoveryQuery` proporciona el texto `q`, categoría e indicadores, además de
grupos opcionales de filtros. Cada grupo se envía como parámetro repetido a
`webSearch`. En un grupo se admite cualquiera de sus alternativas; los grupos
distintos deben cumplirse todos. Los filtros pueden aplicarse solo al título
(`requiredTitleAny`), al título o contenido (`requiredAny`), o a la URL
(`requiredUrlAny`). Cuando hay filtros, `q` aporta ranking adicional; sin
filtros, la búsqueda textual determina los resultados. Las reglas detalladas se
mantienen en el código `DiscoveryQueries`, que es la fuente de verdad.

El máximo de resultados por búsqueda se configura con
`DISCOVER_SEARCH_RESULTS_PER_QUERY` (1–20; default 5; en local `mac.env` usa 20). Los resultados se agrupan
por URL canónica, de modo que una página recuperada por varias consultas genera
un candidato con varias observaciones de evidencia.

Las búsquedas y el procesamiento son síncronos y secuenciales. Un error durante
una búsqueda aborta el resto de ese ciclo y queda registrado; el scheduler
volverá a intentarlo en el siguiente ciclo. Los errores al persistir una página
se registran individualmente y no impiden procesar las demás páginas del ciclo.
No existe una cola durable de reintentos.

### 3.2 Investigación explícita

`DiscoveryRequestListener` deserializa un mensaje del topic de solicitudes,
valida la estructura, crea un `DiscoveryTask`, añade el `correlationId` al MDC
durante la ejecución y llama a `DiscoveryWorkflow`.

`DiscoveryWorkflow` usa `DiscoveryService` como validación local inicial:

- `instanceId` debe coincidir con `DISCOVER_INSTANCE_ID`.
- `profile` debe coincidir con `DISCOVER_PROFILE`.
- `payload` no puede faltar ni ser JSON `null`.

Si la tarea pasa esas comprobaciones, el workflow exige los campos de texto no
vacíos `market`, `instrument` y `objective`. Si faltan, devuelve
`UNSUPPORTED_RESEARCH_REQUEST` y persiste el resultado rechazado en
`discoveryResults`. Si están presentes, llama a `engineBroker`. Los campos
opcionales `userId` y `userRole` se reenvían si son texto no vacío.

Las validaciones iniciales de instancia, perfil o payload que rechaza
`DiscoveryService` retornan antes de la llamada al broker y antes de persistir;
por tanto no generan un documento en `discoveryResults`. En cambio, un payload
estructuralmente aceptado pero sin los tres campos de investigación sí se
persiste como rechazo funcional. Un envelope inválido falla en el listener
antes de invocar el caso de uso.

La llamada siempre establece `simulation: true`, incluye los headers
`X-Instance-ID` y `X-Correlation-ID`, y espera hasta `ENGINEBROKER_TIMEOUT`.
Un estado de respuesta distinto de `COMPLETED` produce resultado `FAILED`;
fallos HTTP/transporte producen `ENGINEBROKER_FAILED`. En esos casos el workflow
intenta persistir también el resultado de fallo.

## 4. Integración con `webSearch`

`WebSearchRestClient` implementa `PublicSearchProvider` y hace una petición:

```http
GET {DISCOVER_WEBSEARCH_BASE_URL}/api/v1/search
    ?q=<texto>
    &limit=<máximo>
    &requiredTitleAny=<grupo codificado>
    &requiredAny=<grupo codificado>
    &requiredUrlAny=<grupo codificado>
```

Los parámetros de filtro se repiten según los grupos configurados. La API
devuelve un objeto con `results[]`; cada resultado usa:

```json
{
  "site": "https://example.org/report",
  "reason": "Página indexada con el título: Example report",
  "details": "Extracto de la página indexada.",
  "risks": []
}
```

El cliente mapea `site` a URL, `reason` a título, `details` a descripción y
`risks` a lista de riesgos. Requiere URL absoluta HTTP(S), limita localmente la
cantidad devuelta y falla explícitamente ante códigos HTTP no 2xx, timeouts,
interrupción, JSON inválido o campos requeridos ausentes. El timeout aplica a
conexión y petición.

`webSearch` consulta el índice local OpenSearch, alimentado aparte por Nutch; no
es una búsqueda web en vivo. Que la petición sea correcta no implica que haya
documentos en el índice. La URL local por defecto usa loopback
(`127.0.0.1:8093`); en contenedores u hosts diferentes debe apuntarse a una
dirección alcanzable desde `discoverSystem` y el servicio webSearch debe escuchar
en una interfaz accesible.

## 5. Clasificación provisional y formatos de datos

`ProvisionalPageClassifier` produce un objeto JSON por URL. Su salida incluye:

- `url`, `domain`, `title`, `pageType`, `pageTypeStatus` y `pageTypeEvidence`.
- `observedAt` y `publishedAt`. El segundo es `null`: `webSearch` no devuelve
  fecha de publicación.
- `summary` y `summarySource`; el resumen es el extracto de webSearch, no un
  resumen generado.
- `classificationStatus`, `confidence` (`null`) y `categories`.
- `observedAssetSubtypes`, `observedInstruments`, `instrumentDetectionStatus`.
- `evidence` y `searches`, incluyendo consultas, fecha observada, extractos y
  riesgos devueltos.
- `observedData`: entidades, tickers, ISIN, LEI, mercados, regiones, temas y
  periodo cubierto.
- `suggestedResearchQuestions` y `suggestionsAreUnverified: true`.

Estados importantes:

- `PROVISIONAL_KEYWORD_MATCH_UNVERIFIED`: hay señales léxicas para una categoría.
- `UNCLASSIFIED_NO_KEYWORD_MATCH`: no hay coincidencias para clasificar.
- `URL_TITLE_PATTERN_MATCH_UNVERIFIED`: tipo de página inferido por ruta/título.
- `NO_PAGE_TYPE_PATTERN_MATCH`: no se reconoció un patrón de tipo de página.
- `NO_INDIVIDUAL_INSTRUMENT_IDENTIFIERS_FOUND`: no se detectaron identificadores
  explícitos etiquetados.

La categoría financiera y sus subtipos se basan en el título y ruta URL para
reducir falsos positivos por menús globales de los sitios. Otras categorías
pueden usar título y extracto. La página puede tener más de una categoría. Los
identificadores de entidad/instrumento se extraen solo cuando aparecen con
etiquetas explícitas (por ejemplo, `company:`, `ticker:`, `ISIN:` o `LEI:`); el
código no valida su existencia ni autenticidad. `OTHER` puede indicarse si hay
clasificación financiera pero no un subtipo reconocido.

`pageType`, `observedAssetSubtypes` y la clasificación son heurísticas. Una
coincidencia de patrón no prueba que una página contenga datos de activos
individuales. `confidence` no se calcula. Los campos conservan la evidencia
original para revisión posterior.

## 6. Persistencia de fuentes en `manageDatabase`

El flujo periódico usa la colección `discoveredSources` y la operación Kafka
`UPSERT`; no utiliza `discoveryResults` para fuentes. El flujo explícito utiliza
`discoveryResults` para resultados de investigación.

### 6.1 Canonicalización y clave

`SourceUrlCanonicalizer` acepta URL absolutas HTTP(S), sin user-info ni
fragmentos. Normaliza esquema y host a minúsculas, segmentos `.`/`..`, puerto
por defecto y barra final redundante. Ordena los parámetros de query y elimina
parámetros de tracking conocidos (`utm_*`, `gclid`, `fbclid`, `msclkid`, `_ga`).
El resultado es `canonicalUrl`, que también es `sourceKey`.

`manageDatabase` calcula `_id` como `source_` + SHA-256 de `sourceKey` y hace un
upsert atómico. La repetición de la misma URL canónica actualiza la observación,
no crea otro documento.

### 6.2 Payload persistido

El documento enviado por `discoverSystem` tiene esta forma general:

```json
{
  "contractVersion": "1",
  "sourceKey": "https://example.org/report",
  "canonicalUrl": "https://example.org/report",
  "domain": "example.org",
  "title": "Example report",
  "discovery": {
    "url": "https://example.org/report",
    "observedAt": "2026-12-01T10:00:00Z",
    "classificationStatus": "PROVISIONAL_KEYWORD_MATCH_UNVERIFIED",
    "categories": [],
    "evidence": []
  }
}
```

El documento no contiene `bi`: ese bloque pertenece a BI y manageDatabase
rechaza que `discoverSystem` lo escriba. Al insertar por primera vez,
manageDatabase establece `bi.reviewStatus` como `PENDING`; en upserts siguientes
actualiza el bloque `discovery`, `lastSeenAt`, `lastDiscoveredBy` y `updatedAt`,
preservando `firstDiscoveredAt` y el bloque `bi`.

Actualmente se conserva el snapshot de descubrimiento más reciente, no un
historial de snapshots. El código de discoverSystem espera ACK y valida que el
resultado devuelto corresponda al mismo `sourceKey`/`canonicalUrl`.

## 7. Contrato Kafka

### 7.1 Kafka de tareas/respuestas de discoverSystem

Topic de entrada: `DISCOVER_KAFKA_REQUEST_TOPIC`. Topic de respuesta:
`DISCOVER_KAFKA_RESPONSE_TOPIC`. El listener de entrada consume JSON como
cadena. La clave de la respuesta es el `correlationId`.

Envelope de entrada:

```json
{
  "messageId": "message-uuid",
  "correlationId": "correlation-uuid",
  "taskId": "task-123",
  "instanceId": "discover-A",
  "profile": "controlled-local",
  "payload": {
    "market": "mercado",
    "instrument": "instrumento",
    "objective": "objetivo de investigación"
  },
  "responseRequired": true
}
```

`messageId`, `correlationId`, `taskId`, `instanceId`, `profile` y
`responseRequired` son obligatorios; las cadenas deben ser no vacías.
`payload` debe existir y no ser JSON `null`. El listener no aplica un esquema
JSON general a sus campos; el workflow valida los campos de investigación
descritos antes.

Si `responseRequired` es `false`, la tarea se procesa, pero no se publica
respuesta en el topic de discoverSystem. Cuando se solicita, el envelope de
respuesta tiene la forma:

```json
{
  "messageId": "uuid-de-respuesta",
  "requestId": "message-uuid",
  "correlationId": "correlation-uuid",
  "taskId": "task-123",
  "instanceId": "discover-A",
  "profile": "controlled-local",
  "status": "SUCCESS",
  "result": {
    "taskId": "task-123",
    "instanceId": "discover-A",
    "profile": "controlled-local",
    "status": "SUCCESS",
    "configVersion": "v1",
    "evidence": [],
    "result": {},
    "errorCode": null,
    "errorMessage": null,
    "occurredAt": "2026-12-01T10:00:00Z"
  },
  "error": null,
  "occurredAt": "2026-12-01T10:00:00Z"
}
```

Los estados de resultado observados son `SUCCESS`, `REJECTED` y `FAILED`.
Cuando el resultado sea `REJECTED`, `error` tiene `category: FUNCTIONAL`,
código y mensaje. Errores de envelope/deserialización se lanzan al contenedor
Kafka como fallos técnicos.

### 7.2 Kafka de manageDatabase

El cliente usa `KAFKA_REQUEST_TOPIC` y espera respuestas en
`KAFKA_RESPONSE_TOPIC`. Publica un envelope con esta estructura:

```json
{
  "messageId": "uuid",
  "correlationId": "uuid",
  "operation": "UPSERT",
  "payload": {
    "collection": "discoveredSources",
    "instanceId": "discover-A",
    "document": {},
    "signature": "firma-HMAC"
  },
  "responseRequired": true
}
```

Para fuentes, la operación es `UPSERT` sobre `discoveredSources`. Para
investigaciones explícitas, la operación es `CREATE` sobre `discoveryResults`.
El cliente espera confirmación de publicación y ACK de aplicación; valida
`requestId`, `correlationId`, `operation`, `status: SUCCESS` y forma del
resultado. El listener de respuestas entrega el JSON al futuro pendiente que
corresponde a `correlationId`.

### 7.3 Firma HMAC

Las operaciones dedicadas requieren HMAC-SHA256. `discoverSystem` firma la
representación JSON canónica del payload junto con:

```text
operation + "\n" + messageId + "\n" + correlationId + "\n" + canonicalPayload
```

Los objetos JSON se canonicalizan con claves ordenadas recursivamente; el orden
de arrays se conserva. La firma se codifica Base64 URL-safe sin padding. En
`discoveredSources`, manageDatabase excluye el campo `signature` antes de
verificar el payload. La misma clave secreta debe configurarse como
`DISCOVER_INSTANCE_SIGNING_KEY` y en `MANAGEDATABASE_INSTANCE_KEYS` bajo el
mismo `instanceId`. En discoverSystem la clave debe tener al menos 32 bytes.
Nunca se debe registrar ni incluir el valor real en documentación versionada.

### 7.4 Reintentos y entrega

Kafka se configura con `enable-auto-commit=false` y `ack-mode=record`. El error
handler aplica backoff fijo y publica el registro fallido en un topic con sufijo
`.DLT` por defecto, conservando la partición. `DISCOVER_KAFKA_MAX_RETRIES` es el
número de reintentos tras el intento inicial; el intervalo se configura en
milisegundos. La creación/disponibilidad del topic DLT no se valida en el
arranque.

La entrega es al menos una vez, no exactly-once. En el flujo explícito, el ID
persistido es estable por `instanceId` y `taskId`, pero una repetición puede
volver a llamar a engineBroker antes de confirmar la persistencia. Para fuentes,
el upsert evita documentos duplicados por URL canónica, pero no hay historial ni
cola durable de reintentos.

## 8. Configuración de entorno

`application.yml` contiene las propiedades Spring y valores por defecto.
`application-local.yml` selecciona el bootstrap Kafka mediante la misma variable
de entorno. `RequiredConfigurationValidator` falla al arrancar e indica los
nombres de variables requeridas que falten, sin imprimir sus valores.

| Variable(s) | Obligatoria | Default / validación | Uso |
|---|---:|---|---|
| `DISCOVER_INSTANCE_ID` | Sí | Sin default | Identidad autorizada; debe coincidir con manageDatabase. |
| `DISCOVER_PROFILE` | Sí | Sin default | Perfil de tarea que esta instancia acepta. |
| `DISCOVER_CONFIG_VERSION` | Sí | Sin default | Versión incluida en resultados de investigación. |
| `DISCOVER_KAFKA_BOOTSTRAP_SERVERS` | Sí | Sin default | Brokers para Kafka de discoverSystem y manageDatabase. |
| `DISCOVER_KAFKA_SECURITY_PROTOCOL`, `DISCOVER_KAFKA_SASL_MECHANISM` | Sí | Sin default | Protocolo y mecanismo SASL. |
| `DISCOVER_KAFKA_USERNAME`, `DISCOVER_KAFKA_PASSWORD` | Sí | Sin default | Credenciales SASL; proporcionar desde un gestor seguro. |
| `DISCOVER_KAFKA_CONSUMER_GROUP` | Sí | Sin default | Grupo consumidor de tareas. |
| `DISCOVER_KAFKA_REQUEST_TOPIC`, `DISCOVER_KAFKA_RESPONSE_TOPIC` | Sí | Sin default | Topics de tareas y respuestas explícitas. |
| `KAFKA_REQUEST_TOPIC`, `KAFKA_RESPONSE_TOPIC` | Sí | Sin default | Topics de solicitudes/respuestas de manageDatabase. |
| `ENGINEBROKER_BASE_URL` | Sí | HTTP(S), sin user-info | Base URL de engineBroker; se resuelve `/api/v1/research`. |
| `ENGINEBROKER_TIMEOUT` | Sí | Duración positiva | Timeout HTTP de conexión/llamada. |
| `MANAGEDATABASE_SEND_TIMEOUT` | Sí | Duración positiva | Espera de confirmación de envío Kafka. |
| `MANAGEDATABASE_RESPONSE_TIMEOUT` | Sí | Duración positiva | Espera de ACK de manageDatabase. |
| `DISCOVER_INSTANCE_SIGNING_KEY` | Sí | Al menos 32 bytes | Clave HMAC de esta instancia. |
| `DISCOVER_WEBSEARCH_BASE_URL` | No | `http://127.0.0.1:8093`; URL HTTP(S) absoluta | Base URL del servicio de búsqueda. |
| `DISCOVER_WEBSEARCH_TIMEOUT` | No | `10s`; positivo | Timeout de búsqueda. |
| `DISCOVER_SEARCH_RESULTS_PER_QUERY` | No | `5`; rango 1–20 | Límite por consulta. |
| `DISCOVER_SCHEDULE_FIXED_DELAY_MS` | Sí | Sin default; propiedad exige ≥1000 ms | Retardo fijo entre ciclos del scheduler. |
| `DISCOVER_SOURCE_CAPABILITY` | No | `controlled` | Metadato de evidencia del caso de uso local. |
| `DISCOVER_MAX_EVIDENCE_ITEMS` | No | `100` | Propiedad validada; no limita actualmente las listas del pipeline autónomo. |
| `DISCOVER_KAFKA_DLT_SUFFIX` | No | `.DLT` | Sufijo de dead-letter. |
| `DISCOVER_KAFKA_MAX_RETRIES` | No | `2` | Reintentos tras el intento inicial. |
| `DISCOVER_KAFKA_RETRY_INTERVAL_MS` | No | `1000` | Backoff fijo en milisegundos. |
| `DISCOVER_KAFKA_RESPONSE_DELIVERY_TIMEOUT` | No | `5s` | Timeout al publicar respuesta de tarea. |

Las variables de URL/timeout de webSearch tienen default en YAML y por eso no
forman parte de las variables obligatorias del validador. Las duraciones usan el
formato Spring, por ejemplo `10s` o `2m`. `DISCOVER_INSTANCE_SIGNING_KEY` es
material secreto en texto; no confundirse con el JSON de mapa que
manageDatabase carga mediante `MANAGEDATABASE_INSTANCE_KEYS`.

Para macOS/Linux se puede cargar un fichero local no versionado con
`set -a; source <fichero>; set +a`. En IntelliJ, indicar las variables en la
Run/Debug Configuration. No pegar contraseñas ni claves en logs, commits,
capturas o documentación.

## 9. Seguridad, privacidad y registro

- Kafka SASL se configura con variables de entorno en
  `spring.kafka.properties`. El productor personalizado se crea desde
  `KafkaProperties.buildProducerProperties()` para heredar las propiedades de
  seguridad, serializers y broker.
- Las operaciones dedicadas de manageDatabase requieren firma HMAC por
  instancia; conocer un `instanceId` no autentica por sí solo.
- `EngineBrokerResearchClient` envía los campos de investigación y headers de
  correlación. No añade autenticación HTTP propia.
- Los errores HTTP registran códigos/tipos y evitan imprimir el cuerpo de
  respuesta; el scheduler limita y sanea el mensaje de excepción antes de
  loguearlo.
- Los documentos candidatos y extractos se registran como JSON provisional en
  logs y también se envían a la colección de fuentes.
- No guardar secretos reales en `.env.example`, este documento ni en otros
  archivos versionados. Un fichero local solo es privado si está explícitamente
  excluido del control de versiones; comprobar `git check-ignore <fichero>` y
  `git status` antes de almacenar secretos.

## 10. Decisiones de diseño vigentes

1. **Separación de los dos casos de uso:** la exploración autónoma no se acopla al
   workflow de investigación solicitado por Kafka.
2. **Búsqueda local existente:** se integra con webSearch/OpenSearch; el servicio
   no inicia crawling ni requiere proveedor SaaS.
3. **Clasificación conservadora:** toda clasificación por palabras clave o ruta
   se marca como provisional/no verificada; no se fabrica confianza ni fecha de
   publicación.
4. **Contrato específico de fuentes:** fuentes candidatas se guardan en
   `discoveredSources`; resultados de ejecución se guardan en
   `discoveryResults`. No mezclar sus semánticas.
5. **Propiedad de campos:** discoverSystem actualiza `discovery`; BI mantiene
   `bi`, que comienza como `PENDING`.
6. **Identidad estable por URL:** canonicalización más hash permite upsert
   idempotente por fuente.
7. **Autorización por instancia:** HMAC-SHA256 protege operaciones dedicadas de
   persistencia.
8. **Simulación obligatoria en engineBroker:** las tareas explícitas nunca
   solicitan una ejecución financiera real.
9. **Compatibilidad antes que retirada:** el listener Kafka explícito se
   conserva; no se ha demostrado desde este repositorio qué cliente lo produce
   ni que BI haya migrado a una llamada REST directa.
10. **Sin exactly-once:** Kafka, HTTP y MongoDB no forman una transacción
    distribuida; se documenta entrega al menos una vez.

Existe además `AutonomousDiscoveryService`, con interfaces
`DiscoveryProvider`, `DiscoveryEvaluator` y `DiscoveryFindingRepository`. Es un
pipeline separado que exige al menos un proveedor y exactamente un evaluador y
repositorio. El scheduler actual usa `PublicSearchProvider`,
`ProvisionalPageClassifier` y `ManageDatabaseClient`; no invoca ese pipeline
genérico.

## 11. Pruebas y ejecución local

Pruebas relevantes en `src/test/java`:

- `DiscoverySchedulerTest`: ciclo, combinación/persistencia y errores.
- `ProvisionalPageClassifierTest`: formato de clasificación provisional.
- `WebSearchRestClientTest`: contrato HTTP con servidor local simulado.
- `DiscoveryWorkflowTest`, `DiscoveryServiceTest`: validación y flujo explícito.
- `DiscoveryRequestListenerTest`: envelope Kafka y respuesta.
- `EngineBrokerResearchClientTest`: contrato HTTP de investigación.
- `InstanceRequestSignerTest`: firma/canonicalización.
- `KafkaConfigurationTest`: configuración del productor/error handler.

Comandos:

```bash
./mvnw test
./mvnw spring-boot:run
```

Las pruebas unitarias no demuestran disponibilidad del broker, índice OpenSearch,
engineBroker o manageDatabase reales. Una verificación de extremo a extremo
requiere esos servicios activos, las variables configuradas y datos previamente
indexados en webSearch.

## 12. Límites y trabajo no resuelto

- Las categorías y tipos de página son reglas léxicas, sin evaluación de calidad
  editorial ni validación financiera.
- `webSearch` no proporciona `publishedAt`; no se infiere.
- discoverSystem solo escribe `discoveredSources` con `UPSERT`. BI lee y procesa
  esas fuentes con operaciones de dominio propias de manageDatabase
  (`FIND_SOURCES_TO_ANALYZE`, `CLAIM_SOURCE`…) y guarda su estado en el bloque
  `bi`, que el `UPSERT` de discoverSystem no modifica.
- `discovery` mantiene la última observación, no el historial de cambios.
- No hay reintento durable para una fuente que no reaparezca en búsquedas futuras.
- Una réplica por instancia es la opción segura actual para el scheduler: cada
  réplica ejecuta su propio ciclo y no existe elección distribuida de líder.
- El canal Kafka de solicitudes de investigación es heredado y el caller BI no
  está presente en este repositorio.
- El servicio tiene Actuator y define exposición de `health`, `info` y `metrics`,
  pero no incluye un starter de servidor web; esos endpoints no están disponibles
  por HTTP en la configuración actual.
- Validado en local con el índice real (460 documentos a 2026-12-18): 66
  fuentes registradas, de las que BI extrajo unos 3.700 instrumentos. La
  calidad depende de las semillas que rastrea webSearch; hay pocas noticias.

## 13. Archivos de referencia

| Área | Archivos |
|---|---|
| Arranque | `src/main/java/.../Application.java` |
| Scheduler y consultas | `application/DiscoveryScheduler.java`, `DiscoveryQueries.java`, `DiscoveryQuery.java` |
| Clasificación | `application/ProvisionalPageClassifier.java` |
| Búsqueda | `integration/WebSearchRestClient.java`, `domain/PublicSearchResult.java` |
| Persistencia y firma | `integration/ManageDatabaseClient.java`, `InstanceRequestSigner.java`, `SourceUrlCanonicalizer.java` |
| Flujo explícito | `messaging/DiscoveryRequestListener.java`, `application/DiscoveryWorkflow.java`, `DiscoveryService.java` |
| EngineBroker | `integration/EngineBrokerResearchClient.java` |
| Contratos Kafka | `messaging/DiscoveryTaskEnvelope.java`, `DiscoveryResponseEnvelope.java`, `DiscoveryResponsePublisher.java` |
| Configuración | `src/main/resources/application.yml`, `application-local.yml`, `config/*Properties.java` |
| Contrato vecino de fuentes | `manageDatabase/.../service/DiscoveredSourceOperations.java`, `domain/entity/DiscoveredSourceDocument.java` |
| Resumen del servicio | `README.md`, `doc/context/README.md` |
| Pendientes operativos | `doc/context/PENDIENTES_DESCUBRIMIENTO.md` |
