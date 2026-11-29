# Contexto del microservicio `discoverSystem`

Este documento describe el microservicio a partir del código actual. Está pensado
para poder exportarse por separado y dar a otra persona o herramienta el contexto
necesario para entender su propósito, operación, integración y límites.

## Resumen

`discoverSystem` es un consumidor de tareas Kafka desarrollado con Java y Spring
Boot. Recibe una tarea JSON, verifica que esté destinada a la instancia y al
perfil configurados, ejecuta una capacidad controlada y, si el mensaje lo pide,
publica una respuesta correlacionada.

La implementación actual es un esqueleto funcional: **no consulta fuentes
externas ni realiza descubrimiento de datos real**. Emite una evidencia de
control explícitamente marcada `NO_EXTERNAL_SOURCE`. No contiene lógica
financiera, acceso directo a MongoDB ni integración ya confirmada con
`manageDatabase`.

| Propiedad | Valor |
|---|---|
| Nombre de aplicación | `discoverSystem` |
| Artifact Maven | `com.gtech.automaticbroker:discover-system:0.1.0-SNAPSHOT` |
| Lenguaje/runtime objetivo | Java 21 o superior compatible; Maven compila para Java 21 |
| Framework | Spring Boot 4.1.2 |
| Transporte | Apache Kafka mediante Spring Kafka |
| Estilo | Microservicio de proceso en segundo plano, sin API HTTP propia configurada |

## Responsabilidad y límites

**Hace:**

- Consume mensajes de un topic Kafka de entrada.
- Valida campos obligatorios del envelope y comprueba la instancia y el perfil.
- Devuelve resultados de éxito controlado o rechazos funcionales.
- Publica una respuesta en el topic configurado si `responseRequired` es `true`.
- Reintenta fallos técnicos y deriva mensajes agotados a un topic de dead-letter.

**No hace actualmente:**

- No busca ni verifica información en sistemas o fuentes externas.
- No guarda tareas, resultados ni estado de idempotencia en una base de datos.
- No garantiza procesamiento exactly-once ni evita duplicados de negocio.
- No expone una API HTTP. Aunque incluye Actuator y configura sus endpoints, el
  proyecto no incluye un starter web para servirlos por HTTP.
- No define los topics como contrato definitivo entre productor y consumidor.

## Flujo de procesamiento

```text
Topic de entrada
    │
    ▼
DiscoveryRequestListener
    ├── deserializa y valida el envelope
    ├── asigna correlationId al MDC durante el procesamiento
    ▼
DiscoveryUseCase → DiscoveryService
    ├── valida instanceId y profile
    ├── valida que payload exista
    └── genera resultado controlado sin fuente externa
    │
    ├── responseRequired=false → no publica respuesta
    ▼
DiscoveryResponsePublisher
    └── publica en el topic de salida con correlationId como key
```

1. `DiscoveryRequestListener` recibe el valor del mensaje como texto JSON.
2. Deserializa a `DiscoveryTaskEnvelope`. Un JSON ilegible o campos requeridos
   ausentes producen una excepción; no se trata como éxito.
3. Convierte el envelope en `DiscoveryTask` y llama al caso de uso.
4. `DiscoveryService` devuelve `REJECTED` si `instanceId`, `profile` o
   `payload` no son válidos para esta instancia. Si pasan las verificaciones,
   devuelve `SUCCESS` con una evidencia de control, `processed=true` y
   `externalSourceUsed=false`.
5. Si se requiere respuesta, `DiscoveryResponsePublisher` la envía al topic
   configurado, usando el `correlationId` como clave Kafka y esperando hasta el
   timeout configurado.
6. La excepción de procesamiento/publicación se propaga al error handler Kafka.
   Tras los reintentos, el recoverer publica el registro en el topic de dead
   letter.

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

1. Acordar topics y esquema/versionado del contrato con los productores y
   consumidores.
2. Definir qué capacidad real implementa el servicio, las fuentes autorizadas y
   cómo se verifica la calidad/procedencia de la evidencia.
3. Acordar el flujo con `manageDatabase`; actualmente no existe integración
   directa ni persistencia durable.
4. Definir idempotencia, retención y garantías de entrega antes de asumir
   re-procesamiento seguro.
5. Confirmar creación/gestión del topic dead-letter y configuración de seguridad
   Kafka para cada entorno.
6. Decidir si se necesitan endpoints HTTP de salud/operación y añadir un
   servidor web/management de forma explícita.

## Integración actual

La planificación autónoma usa `DISCOVER_RESEARCH_MARKET`,
`DISCOVER_RESEARCH_INSTRUMENT`, `DISCOVER_RESEARCH_OBJECTIVE` y
`DISCOVER_SCHEDULE_FIXED_DELAY_MS`. Las tareas Kafka explícitas usan los mismos
campos de entrada si se deben mapear a `engineBroker`; las tareas incompatibles
se registran como rechazo funcional. `DiscoveryWorkflow` invoca el contrato
existente `POST /api/v1/research` y persiste el `DiscoveryResult` completo
mediante `CREATE` en `discoveryResults` de manageDatabase.

La versión 1 del registro contiene la identidad, correlación, perfil, versión
de configuración, estado, errores y resultado. manageDatabase verifica la
identidad mediante HMAC por instancia y filtra también por `instanceId` en las
consultas Mongo. Los topics de persistencia son los ya configurados por
`KAFKA_REQUEST_TOPIC` y `KAFKA_RESPONSE_TOPIC`; no reemplazan los topics de
tareas/respuestas de discoverSystem.

La entrega sigue siendo al menos una vez: el registro tiene ID estable por
instancia/tarea, pero una reentrega puede repetir la llamada HTTP antes de que
se confirme la persistencia. No se afirma exactly-once. El planificador corre
por proceso; despliega una sola réplica planificadora por `instanceId` hasta
contar con un mecanismo de liderazgo distribuido.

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
