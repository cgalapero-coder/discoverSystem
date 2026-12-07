# Contexto del microservicio `discoverSystem`

Este documento describe el microservicio a partir del código actual. Está pensado
para poder exportarse por separado y dar a otra persona o herramienta el contexto
necesario para entender su propósito, operación, integración y límites.

## Resumen

`discoverSystem` es un microservicio Java/Spring Boot con dos flujos separados:
un scheduler de descubrimiento y un listener Kafka para tareas explícitas. El
scheduler consulta por REST el índice local de `webSearch`, clasifica candidatos
en este servicio y persiste fuentes provisionales por Kafka en
`manageDatabase.discoveredSources`; no llama a Tavily ni a `engineBroker` ni
realiza evaluación financiera. El listener Kafka conserva el flujo explícito preexistente hacia
`engineBroker`, que registra sus resultados en `discoveryResults` de
`manageDatabase`. No contiene lógica financiera ni acceso directo a MongoDB.

| Propiedad | Valor |
|---|---|
| Nombre de aplicación | `discoverSystem` |
| Artifact Maven | `com.gtech.automaticbroker:discover-system:0.1.0-SNAPSHOT` |
| Lenguaje/runtime objetivo | Java 21 o superior compatible; Maven compila para Java 21 |
| Framework | Spring Boot 4.1.2 |
| Transporte | Apache Kafka mediante Spring Kafka |
| Estilo | Microservicio de proceso en segundo plano, sin API HTTP propia configurada |

## Responsabilidad y límites

**Hace actualmente:**

- Ejecuta cuatro consultas generales por REST contra `webSearch` y combina por URL
  las respuestas que pertenecen a varias categorías.
- Emite y persiste un JSON provisional por página, con evidencia y estado de
  clasificación no verificado; el límite por consulta es configurable.
- Mantiene un listener Kafka explícito separado, que valida tareas y conserva
  el flujo de investigación REST y persistencia de resultados ya existente.
- Publica una respuesta correlacionada para tareas Kafka cuando
  `responseRequired=true`.
- Configura reintentos técnicos y dead-letter en Kafka.

**No hace actualmente:**

- No verifica que los candidatos encontrados sean hallazgos financieros.
- El flujo autónomo no evalúa la fiabilidad ni la calidad financiera de la
  fuente; conserva cada URL canónica con un upsert idempotente.
- El flujo explícito sí persiste resultados de investigación mediante el
  contrato `discoveryResults` de `manageDatabase`; no es persistencia de fuentes.
- BI todavía no cuenta con una consulta/listado de `discoveredSources`; `GET_MANY`
  no está implementado.
- No garantiza procesamiento exactly-once ni evita duplicados de negocio.
- No expone una API HTTP. Aunque incluye Actuator y configura sus endpoints, el
  proyecto no incluye un starter web para servirlos por HTTP.
- No define los topics como contrato definitivo entre productor y consumidor.

## Flujos de procesamiento

```text
DISCOVER_SCHEDULE_FIXED_DELAY_MS -> DiscoveryScheduler
    -> GET webSearch /api/v1/search?q=...&limit=...&requiredTitleAny=...&requiredAny=...
    -> agrupa URL canónica -> clasificación local -> Kafka UPSERT discoveredSources

Kafka topic -> DiscoveryRequestListener -> DiscoveryWorkflow
    -> engineBroker POST /api/v1/research
    -> manageDatabase Kafka CREATE discoveryResults
    -> DiscoveryResponsePublisher (si responseRequired=true)
```

Las consultas se mantienen en `DiscoveryQueries`. Cada búsqueda automática añade
parámetros `requiredTitleAny` y `requiredAny` repetidos. El primero exige una
alternativa en el título; el segundo una alternativa en título o contenido. Todos
los grupos deben coincidir; `q` aporta relevancia adicional.
El contrato de `webSearch` mantiene
`GET /api/v1/search?q=<texto>&limit=<opcional>` como búsqueda normal, respuesta
`{"results":[{"site":"...","reason":"...","details":"...","risks":[]}]}`.
El servidor busca en el índice OpenSearch existente; el scheduler espera cada
respuesta antes de procesarla. No llama a Tavily ni a `engineBroker`. Persiste
el snapshot más reciente en `manageDatabase.discoveredSources` con `UPSERT`
firmado, conservando el bloque reservado a BI.

La clasificación compara palabras clave con `reason` y `details`. La categoría
y los subtipos solo representan términos observados en esos campos; no acreditan
la naturaleza ni fiabilidad de la fuente. `webSearch` no devuelve fecha de
publicación, por lo que `publishedAt` queda `null`; `observedAt` es la hora local
de consulta. La extracción de tickers/ISIN/LEI requiere etiquetas explícitas y
no valida los identificadores.

El listener explícito Kafka conserva su flujo existente: recibe y valida
`DiscoveryTaskEnvelope`, mapea la tarea a `engineBroker`, persiste el resultado
firmado en `discoveryResults` y publica respuesta si se solicitó. Este canal no
es la ruta REST BI→`engineBroker`; en el workspace no se encontró el código BI
para confirmar su caller. Véase
[`PENDIENTES_DESCUBRIMIENTO.md`](PENDIENTES_DESCUBRIMIENTO.md).

El listener recibe topic, partición y offset como headers, pero no los usa para
persistencia ni deduplicación. `enable-auto-commit=false` y `ack-mode=record`
configuran el commit a nivel de registro administrado por el contenedor Kafka.
Esto no equivale a exactly-once.

## Componentes principales

| Componente | Responsabilidad |
|---|---|
| `Application` | Arranque Spring Boot y escaneo de `@ConfigurationProperties`. |
| `DiscoveryRequestListener` | Entrada Kafka, deserialización y validación estructural. |
| `DiscoveryTaskEnvelope` | Contrato JSON de entrada. |
| `DiscoveryUseCase` | Interfaz de aplicación neutral respecto al transporte. |
| `DiscoveryService` | Validación funcional y resultado controlado actual. |
| `DiscoveryTask` | Modelo de tarea para la capa de aplicación. |
| `DiscoveryResult` | Resultado, estado, evidencias y errores funcionales. |
| `DiscoveryEvidence` | Evidencia individual incluida en el resultado. |
| `DiscoveryResponsePublisher` | Publicación síncrona de la respuesta con timeout. |
| `DiscoveryResponseEnvelope` | Contrato JSON de salida, incluida la forma del error. |
| `KafkaConfiguration` | Productor, `KafkaTemplate` y política de reintento/dead letter. |
| `DiscoverProperties` | Configuración de instancia y capacidad (`app.discover`). |
| `MessagingProperties` | Topics y política de entrega (`app.kafka`). |
| `RequiredConfigurationValidator` | Falla al arrancar si falta una variable obligatoria. |

## Contrato Kafka actual

Los nombres reales de los topics se proporcionan en el entorno. Los siguientes
valores son ejemplos, no nombres de topics garantizados.

### Mensaje de entrada

```json
{
  "messageId": "message-1",
  "correlationId": "correlation-1",
  "taskId": "task-1",
  "instanceId": "discover-A",
  "profile": "controlled-local",
  "payload": {
    "control": "check"
  },
  "responseRequired": true
}
```

`messageId`, `correlationId`, `taskId`, `instanceId`, `profile` y
`responseRequired` deben estar presentes; las cadenas no pueden estar vacías.
`payload` debe existir y no ser JSON `null` para que el servicio acepte la tarea.
El código no valida actualmente el esquema interno de `payload`.

### Respuesta de éxito

La respuesta se publica solo cuando `responseRequired=true`. Su forma corresponde
a `DiscoveryResponseEnvelope`:

```json
{
  "messageId": "id-generado-para-la-respuesta",
  "requestId": "message-1",
  "correlationId": "correlation-1",
  "taskId": "task-1",
  "instanceId": "discover-A",
  "profile": "controlled-local",
  "status": "SUCCESS",
  "result": {
    "taskId": "task-1",
    "instanceId": "discover-A",
    "profile": "controlled-local",
    "status": "SUCCESS",
    "configVersion": "v1",
    "evidence": [
      {
        "source": "controlled-capability",
        "type": "control",
        "value": "NO_EXTERNAL_SOURCE",
        "observedAt": "2026-01-01T12:00:00Z",
        "metadata": {
          "capability": "controlled"
        }
      }
    ],
    "result": {
      "processed": true,
      "externalSourceUsed": false
    },
    "errorCode": null,
    "errorMessage": null,
    "occurredAt": "2026-01-01T12:00:00Z"
  },
  "error": null,
  "occurredAt": "2026-01-01T12:00:00Z"
}
```

Los timestamps y UUID del ejemplo son ilustrativos. Un rechazo funcional usa
`status: "REJECTED"` y rellena `error` con `category: "FUNCTIONAL"`, código y
mensaje. Los códigos de rechazo implementados son:

- `INSTANCE_MISMATCH`: el `instanceId` de la tarea no coincide con la instancia.
- `PROFILE_MISMATCH`: el `profile` de la tarea no coincide con el perfil.
- `INVALID_TASK`: falta `payload` o es JSON `null`.

Una tarea con `responseRequired=false` se procesa, pero no produce respuesta.
Los errores de deserialización, envelope inválido o envío de respuesta son
fallos técnicos: se lanzan al contenedor Kafka en lugar de crear una respuesta
de éxito.

### Topics y dead letter

- Entrada: `DISCOVER_KAFKA_REQUEST_TOPIC`.
- Salida: `DISCOVER_KAFKA_RESPONSE_TOPIC`.
- Dead letter: nombre del topic de entrada más `DISCOVER_KAFKA_DLT_SUFFIX`
  (por defecto `.DLT`), conservando el número de partición del registro.
- Reintentos: `DISCOVER_KAFKA_MAX_RETRIES` después del primer intento, con
  intervalo fijo `DISCOVER_KAFKA_RETRY_INTERVAL_MS`.

El topic dead-letter debe estar disponible en el broker o la creación automática
de topics debe estar habilitada. La configuración actual no declara topics Kafka
ni comprueba esta precondición al arrancar.

## Configuración

Las variables se interpolan desde `src/main/resources/application.yml`. Las
requeridas también se comprueban explícitamente por
`RequiredConfigurationValidator`.

| Variable | Requerida | Valor por defecto | Uso |
|---|---:|---|---|
| `DISCOVER_INSTANCE_ID` | Sí | — | Identificador de esta instancia. |
| `DISCOVER_PROFILE` | Sí | — | Perfil aceptado por esta instancia. |
| `DISCOVER_CONFIG_VERSION` | Sí | — | Versión incluida en resultados. |
| `DISCOVER_KAFKA_BOOTSTRAP_SERVERS` | Sí | — | Dirección(es) del broker Kafka. |
| `DISCOVER_KAFKA_CONSUMER_GROUP` | Sí | — | Grupo consumidor Kafka. |
| `DISCOVER_KAFKA_REQUEST_TOPIC` | Sí | — | Topic de entrada. |
| `DISCOVER_KAFKA_RESPONSE_TOPIC` | Sí | — | Topic de salida. |
| `DISCOVER_SOURCE_CAPABILITY` | No | `controlled` | Metadato de capacidad en la evidencia actual. |
| `DISCOVER_MAX_EVIDENCE_ITEMS` | No | `100` | Límite configurado; no se aplica todavía en el servicio actual. |
| `DISCOVER_KAFKA_DLT_SUFFIX` | No | `.DLT` | Sufijo del topic dead-letter. |
| `DISCOVER_KAFKA_MAX_RETRIES` | No | `2` | Reintentos después del intento inicial. |
| `DISCOVER_KAFKA_RETRY_INTERVAL_MS` | No | `1000` | Intervalo de backoff fijo en milisegundos. |
| `DISCOVER_KAFKA_RESPONSE_DELIVERY_TIMEOUT` | No | `5s` | Tiempo máximo de espera al publicar una respuesta. |

No se deben guardar credenciales ni secretos en el repositorio. La configuración
actual no define propiedades de autenticación TLS/SASL; deben añadirse si el
entorno Kafka las requiere.

## Arranque y pruebas

Requisitos: JDK compatible (el proyecto compila con `--release 21`) y Kafka
accesible con las variables configuradas. En macOS/Linux, desde la raíz:

```bash
export DISCOVER_INSTANCE_ID=discover-A
export DISCOVER_PROFILE=controlled-local
export DISCOVER_CONFIG_VERSION=v1
export DISCOVER_KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export DISCOVER_KAFKA_CONSUMER_GROUP=discoverSystem-discover-A
export DISCOVER_KAFKA_REQUEST_TOPIC=discoverSystem.requests
export DISCOVER_KAFKA_RESPONSE_TOPIC=discoverSystem.responses

./mvnw test
./mvnw spring-boot:run
```

Las pruebas unitarias (`./mvnw test`) no requieren un broker Kafka. Para operar
el consumidor se necesita que el broker esté activo y que el topic configurado
sea accesible. La aplicación puede completar el arranque incluso cuando Kafka
no está disponible; el consumidor seguirá intentando reconectar y se verán
avisos de conexión en los logs.

## Observabilidad y operación

- Logger con nombre de aplicación `discoverSystem`.
- Durante una tarea válida se añade `correlationId` al MDC y se elimina al
  terminar el procesamiento.
- No se registra el payload del mensaje en el listener.
- Actuator declara `health`, `info` y `metrics`, pero no hay servidor web
  incluido actualmente; esos endpoints no están disponibles por HTTP hasta
  añadir/configurar una capa web o un servidor de management.
- Los fallos de conexión con Kafka no implican por sí solos que el contexto
  Spring haya fallado: revisar que aparezca la suscripción al topic y que el
  consumidor pueda conectar con el broker.

## Estructura del repositorio

```text
src/main/java/com/gtech/automaticbroker/discoversystem/
├── Application.java
├── application/     # caso de uso y servicio
├── config/          # propiedades, validación y Kafka
├── domain/          # tarea, evidencia y resultado
└── messaging/       # listener, envelopes y publicador
src/main/resources/
├── application.yml
└── application-local.yml
src/test/java/       # pruebas unitarias
doc/context/         # documentación de contexto exportable
```

## Decisiones pendientes y evolución

Consulta [`PENDIENTES_DESCUBRIMIENTO.md`](PENDIENTES_DESCUBRIMIENTO.md) para los
límites actuales y el trabajo pendiente para lectura desde BI, mejor evaluación
de fuentes y evolución del canal de solicitudes explícitas.

## Integración actual

La búsqueda periódica usa `DISCOVER_WEBSEARCH_BASE_URL`,
`DISCOVER_WEBSEARCH_TIMEOUT`, `DISCOVER_SEARCH_RESULTS_PER_QUERY` y el intervalo
`DISCOVER_SCHEDULE_FIXED_DELAY_MS`. La URL por defecto apunta a
`http://127.0.0.1:8093`; si los servicios corren en contenedores o hosts
distintos, debe configurarse una dirección alcanzable desde discoverSystem.
Las consultas se definen en `DiscoveryQueries`; los JSON provisionales se
imprimen en logs y se guardan como snapshot en `discoveredSources` mediante el
tópico de entrada y la operación `UPSERT` de `manageDatabase`.

El listener Kafka de tareas explícitas conserva el flujo heredado:
`DiscoveryWorkflow` invoca el contrato existente `POST /api/v1/research` y
persiste el `DiscoveryResult` completo mediante `CREATE` firmado en
`discoveryResults` de `manageDatabase`. No es la ruta REST BI→`engineBroker`;
falta confirmar el caller y decidir si este listener Kafka debe mantenerse.

La versión 1 del registro contiene la identidad, correlación, perfil, versión
de configuración, estado, errores y resultado. manageDatabase verifica la
identidad mediante HMAC por instancia y filtra también por `instanceId` en las
consultas Mongo. Los topics de persistencia son los ya configurados por
`KAFKA_REQUEST_TOPIC` y `KAFKA_RESPONSE_TOPIC`; no reemplazan los topics de
tareas/respuestas de discoverSystem.

Para el flujo explícito, la entrega sigue siendo al menos una vez: el registro
tiene ID estable por instancia/tarea, pero una reentrega puede repetir la llamada
HTTP antes de confirmar la persistencia. No se afirma exactly-once. El
planificador corre por proceso; despliega una sola réplica planificadora por
`instanceId` hasta contar con un mecanismo de liderazgo distribuido. El upsert
evita duplicados de fuente; no guarda una cola durable de reintentos.

## Referencias en el código

- Configuración y dependencias: `pom.xml`,
  `src/main/resources/application.yml`.
- Arranque: `src/main/java/com/gtech/automaticbroker/discoversystem/Application.java`.
- Consumo: `.../messaging/DiscoveryRequestListener.java`.
- Publicación: `.../messaging/DiscoveryResponsePublisher.java`.
- Contratos: `.../messaging/DiscoveryTaskEnvelope.java` y
  `.../messaging/DiscoveryResponseEnvelope.java`.
- Lógica funcional: `.../application/DiscoveryService.java`.
- Configuración Kafka: `.../config/KafkaConfiguration.java`.
- Resumen general: `README.md`.
