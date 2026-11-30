# discoverSystem

`discoverSystem` separa dos flujos: un scheduler autónomo y un listener Kafka
para solicitudes explícitas. El scheduler usa un caso de uso propio y **no llama
a `engineBroker`**; no hay proveedores concretos configurados todavía, por lo que
cada ejecución se registra como omitida hasta que se definan. El listener Kafka
conserva el flujo explícito existente hacia `engineBroker` y la persistencia del
resultado de investigación en `discoveryResults`. Ese listener es una interfaz
heredada, no el flujo REST BI→`engineBroker`; este workspace no contiene el
código BI que permitiría confirmar o migrar su caller.

## Flujo y contratos

```text
Configuración de agenda -> DiscoveryScheduler
  -> AutonomousDiscoveryService
  -> DiscoveryProvider -> DiscoveryEvaluator -> DiscoveryFindingRepository
     (puertos internos; no hay adaptadores configurados)

Kafka task topic -> DiscoveryRequestListener -> DiscoveryWorkflow
  -> engineBroker POST /api/v1/research
  -> manageDatabase Kafka CREATE discoveryResults
  -> respuesta al topic de discoverSystem (si responseRequired=true)
```

La ejecución autónoma actualmente se omite con un aviso claro porque no existe
ningún proveedor, evaluador ni repositorio concreto de hallazgos. No consulta
fuentes ni guarda resultados inventados.

La API de `engineBroker` requiere `market`, `instrument`, `objective` y
`simulation=true`; admite `userId` y `userRole` opcionales. En tareas Kafka,
`payload` debe contener los tres campos requeridos con valores no vacíos. Las
tareas incompatibles se registran como `REJECTED` con
`UNSUPPORTED_RESEARCH_REQUEST`, sin inventar datos.

La planificación se repite con el intervalo configurado y entrega mercado,
instrumento y objetivo al caso de uso autónomo. El listener explícito usa
separadamente el flujo anterior. Las solicitudes explícitas llevan `instanceId`,
`profile`, `configVersion`, `taskId` y `correlationId`. Se espera la respuesta de `engineBroker` y de
`manageDatabase` hasta sus timeouts configurados. No se reintenta HTTP
automáticamente: una tarea Kafka puede reintentarse según la configuración del
listener. La entrega global es al menos una vez, no exactly-once; la persistencia
usa un identificador estable por instancia/tarea para evitar duplicar el
documento, aunque una reentrega puede repetir la investigación en `engineBroker`.

La persistencia del flujo explícito usa el contrato de resultados existente:
`manageDatabase` valida una firma HMAC-SHA256 del request de persistencia usando
una clave distinta por `instanceId`. El campo de identidad por sí solo no se
considera autenticación. La clave debe ser exactamente la misma en ambos
servicios y suministrarse mediante el gestor de secretos del entorno.

## Variables de entorno

Copiar `.env.example` a `.env` y sustituir los valores de ejemplo. Los secretos
se generan y almacenan fuera del repositorio. `MANAGEDATABASE_INSTANCE_KEYS`
debe contener el mapa JSON de claves de las instancias autorizadas, incluyendo
la misma clave que `DISCOVER_INSTANCE_SIGNING_KEY`.

| Variable | Obligatoria | Uso |
|---|---:|---|
| `DISCOVER_INSTANCE_ID` | Sí | Identidad autorizada; debe coincidir con una clave configurada en `manageDatabase`. |
| `DISCOVER_PROFILE`, `DISCOVER_CONFIG_VERSION` | Sí | Perfil funcional y versión guardados con los resultados. |
| `DISCOVER_KAFKA_BOOTSTRAP_SERVERS` | Sí | Broker para solicitudes y respuestas de discoverSystem. |
| `DISCOVER_KAFKA_SECURITY_PROTOCOL`, `DISCOVER_KAFKA_SASL_MECHANISM` | Sí | Protocolo y mecanismo SASL del cliente Kafka. |
| `DISCOVER_KAFKA_USERNAME`, `DISCOVER_KAFKA_PASSWORD` | Sí | Credenciales SASL; suministrar externamente, no usar valores de ejemplo en despliegues. |
| `DISCOVER_KAFKA_CONSUMER_GROUP` | Sí | Grupo de esta instancia; mantener distinto entre instancias funcionales. |
| `DISCOVER_KAFKA_REQUEST_TOPIC`, `DISCOVER_KAFKA_RESPONSE_TOPIC` | Sí | Topics de tareas y respuestas explícitas de discoverSystem. |
| `KAFKA_REQUEST_TOPIC`, `KAFKA_RESPONSE_TOPIC` | Sí | Topics existentes de solicitud/respuesta de manageDatabase. |
| `ENGINEBROKER_BASE_URL` | Sí | URL base de engineBroker, sin credenciales; se añade `/api/v1/research`. |
| `ENGINEBROKER_TIMEOUT` | Sí | Timeout de conexión/llamada HTTP. |
| `MANAGEDATABASE_SEND_TIMEOUT`, `MANAGEDATABASE_RESPONSE_TIMEOUT` | Sí | Timeouts de envío y respuesta Kafka a manageDatabase. |
| `DISCOVER_INSTANCE_SIGNING_KEY` | Sí | Clave HMAC secreta de esta instancia, mínimo 32 bytes. |
| `DISCOVER_RESEARCH_MARKET`, `DISCOVER_RESEARCH_INSTRUMENT`, `DISCOVER_RESEARCH_OBJECTIVE` | Sí | Criterios de la agenda autónoma; no se envían a engineBroker mientras no haya un proveedor configurado. |
| `DISCOVER_SCHEDULE_FIXED_DELAY_MS` | Sí | Intervalo entre ejecuciones periódicas, en milisegundos. |
| `DISCOVER_SOURCE_CAPABILITY` | No | Metadato de la capacidad controlada actual; default `controlled`. |
| `DISCOVER_MAX_EVIDENCE_ITEMS` | No | Límite configurado de evidencias; default `100` (el corte actual no lo consume). |
| `DISCOVER_KAFKA_DLT_SUFFIX`, `DISCOVER_KAFKA_MAX_RETRIES`, `DISCOVER_KAFKA_RETRY_INTERVAL_MS`, `DISCOVER_KAFKA_RESPONSE_DELIVERY_TIMEOUT` | No | Política de error y publicación; defaults `.DLT`, `2`, `1000` y `5s`. |

`manageDatabase` también requiere `MANAGEDATABASE_INSTANCE_KEYS`: JSON que mapea
cada `instanceId` a su clave HMAC. Las credenciales y claves se proporcionan
externamente y no se registran. Las variables Kafka/MongoDB ya existentes en
manageDatabase y las variables de servicio de engineBroker se mantienen según
sus respectivos READMEs.

## macOS/Linux

```bash
cp .env.example .env
# Sustituir los valores de ejemplo y cargar las variables:
set -a
source .env
set +a
bash ./mvnw test
bash ./mvnw spring-boot:run
```

## Windows PowerShell

```powershell
Copy-Item .env.example .env
Get-Content .env | ForEach-Object {
  if ($_ -and $_ -notmatch '^#') {
    $name, $value = $_.Split('=', 2)
    [Environment]::SetEnvironmentVariable($name, $value.Trim("'"), 'Process')
  }
}
.\mvnw.cmd test
.\mvnw.cmd spring-boot:run
```

Si falta una variable obligatoria, el servicio falla al arrancar e indica el
nombre faltante sin imprimir secretos. Para `manageDatabase`, arranca su
instancia con las mismas claves autorizadas configuradas en
`MANAGEDATABASE_INSTANCE_KEYS`.

## Pruebas y límites

```bash
bash ./mvnw test
```

Las pruebas unitarias no requieren Kafka, MongoDB, engineBroker ni Ollama. El
servicio autónomo no tiene proveedores configurados y no consulta fuentes
externas. El flujo explícito de investigación usa `engineBroker` en modo
simulación. El resultado persistido refleja esa respuesta, no una oportunidad
verificada ni una acción financiera. Para ver los bloqueos concretos de
proveedores, evaluación, persistencia de hallazgos y flujo BI, consulta
[`doc/context/PENDIENTES_DESCUBRIMIENTO.md`](doc/context/PENDIENTES_DESCUBRIMIENTO.md).
