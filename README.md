# discoverSystem

`discoverSystem` es el microservicio genérico de descubrimiento de AutomaticBroker.
Un mismo artefacto admite varias instancias mediante `DISCOVER_INSTANCE_ID` y
`DISCOVER_PROFILE`; no contiene reglas de inversión ni integración financiera.

## Estado del primer corte

- Recibe tareas JSON desde Kafka.
- Valida `messageId`, `correlationId`, `taskId`, `instanceId`, `profile`,
  `payload` y `responseRequired`.
- Rechaza una tarea si `instanceId` o `profile` no coinciden con la instancia.
- Ejecuta una capacidad controlada que no usa fuentes externas ni presenta datos
  simulados como hechos reales.
- Publica una respuesta correlacionada solo si `responseRequired=true`.
- Entrega al menos una vez; no declara exactly-once.
- No tiene persistencia MongoDB directa. La integración con `manageDatabase`
  queda pendiente de confirmar el topic/consumo definitivo en el código vecino.

## Arquitectura

```text
DISCOVER_KAFKA_REQUEST_TOPIC
  -> DiscoveryRequestListener
  -> DiscoveryTaskEnvelope
  -> DiscoveryUseCase / DiscoveryService
  -> DiscoveryResult
  -> DiscoveryResponsePublisher
  -> DISCOVER_KAFKA_RESPONSE_TOPIC
```

Paquetes:

- `config`: propiedades externas y Kafka.
- `domain`: tareas, evidencias y resultados sin dependencias de transporte.
- `application`: caso de uso neutral respecto al dominio.
- `messaging`: envelope, listener y publicador Kafka.
- `observability`: exponemos Actuator; no se registran payloads ni secretos.

La persistencia futura debe usar `manageDatabase` mediante Kafka. No se usa
Spring Data MongoDB desde este proyecto.

## Contrato técnico provisional

`discoverSystem.requests` es el nombre de ejemplo de `.env.example`; no es un
contrato confirmado hasta que se acuerde entre productores y consumidores.

```json
{
  "messageId": "message-1",
  "correlationId": "correlation-1",
  "taskId": "task-1",
  "instanceId": "discover-A",
  "profile": "profile-A",
  "payload": {
    "control": "check"
  },
  "responseRequired": true
}
```

La respuesta mantiene `correlationId`, identifica `taskId`/`instanceId` y contiene
`status`, `result`, `error` y `occurredAt`.

Los códigos funcionales iniciales son `INSTANCE_MISMATCH`, `PROFILE_MISMATCH`
e `INVALID_TASK`. Los fallos técnicos no se convierten en respuestas exitosas:
se propagan al error handler y pueden llegar a
`<request-topic><DISCOVER_KAFKA_DLT_SUFFIX>`.

## Variables

| Variable | Requerida | Uso |
|---|---:|---|
| `DISCOVER_INSTANCE_ID` | Sí | Identidad obligatoria de esta instancia |
| `DISCOVER_PROFILE` | Sí | Perfil funcional autorizado |
| `DISCOVER_CONFIG_VERSION` | Sí | Versión registrada en cada resultado |
| `DISCOVER_KAFKA_BOOTSTRAP_SERVERS` | Sí | Brokers Kafka |
| `DISCOVER_KAFKA_CONSUMER_GROUP` | Sí | Grupo consumidor de esta instancia |
| `DISCOVER_KAFKA_REQUEST_TOPIC` | Sí | Topic provisional de entrada |
| `DISCOVER_KAFKA_RESPONSE_TOPIC` | Sí | Topic provisional de salida |
| `DISCOVER_SOURCE_CAPABILITY` | No | Identificador de capacidad/control, default `controlled` |
| `DISCOVER_MAX_EVIDENCE_ITEMS` | No | Límite provisional de evidencias, default `100` |
| `DISCOVER_KAFKA_DLT_SUFFIX` | No | Sufijo DLT, default `.DLT` |
| `DISCOVER_KAFKA_MAX_RETRIES` | No | Reintentos después del intento inicial, default `2` |
| `DISCOVER_KAFKA_RETRY_INTERVAL_MS` | No | Backoff fijo, default `1000` |
| `DISCOVER_KAFKA_RESPONSE_DELIVERY_TIMEOUT` | No | Timeout de publicación, default `5s` |

La ausencia de una variable requerida provoca un fallo claro de arranque.
No se incluyen credenciales ni valores secretos en Git.

## macOS/Linux

```bash
cd discoverSystem
cp .env.example .env
set -a; source .env; set +a
bash ./mvnw test
bash ./mvnw spring-boot:run
```

## Windows PowerShell

```powershell
cd discoverSystem
Copy-Item .env.example .env
Get-Content .env | ForEach-Object {
  if ($_ -and $_ -notmatch '^#') {
    $name, $value = $_.Split('=', 2)
    [Environment]::SetEnvironmentVariable($name, $value, 'Process')
  }
}
.\mvnw.cmd test
.\mvnw.cmd spring-boot:run
```

## Pruebas

Las pruebas unitarias no requieren Kafka ni Docker:

```bash
bash ./mvnw test
```

Cobertura inicial:

- selección correcta entre perfiles e instancias;
- rechazo de mezcla entre instancias;
- rechazo de perfiles incompatibles;
- validación de sobres;
- publicación condicionada por `responseRequired`;
- límite básico de configuración.

## Salud

Actuator expone solo `health`, `info` y `metrics`. Los detalles de salud no se
publican. Spring/Kafka aporta comprobaciones compatibles con el arranque.

## Decisiones pendientes

1. Confirmar los topics definitivos y el contrato/proveedor de tareas.
2. Confirmar si `manageDatabase` recibe el resultado y en qué colección.
3. Añadir idempotencia durable antes de declarar procesamiento repetible.
4. Añadir una implementación real de fuente después de aprobar una capacidad
   concreta, límites de red y políticas de contenido.
