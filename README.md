# discoverSystem

`discoverSystem` separa dos flujos: un scheduler de descubrimiento y un listener
Kafka para solicitudes explícitas. El scheduler consulta por REST el índice
OpenSearch local expuesto por `webSearch` y **no llama a Tavily ni a
`engineBroker`**; clasifica provisionalmente las páginas en `discoverSystem`,
imprime JSON legible en los logs y no persiste los candidatos. El listener Kafka conserva el flujo
explícito existente hacia `engineBroker` y la persistencia del resultado de
investigación en `discoveryResults`. Ese listener es una interfaz heredada, no
el flujo REST BI→`engineBroker`; este workspace no contiene el código BI que
permitiría confirmar o migrar su caller.

## Flujo y contratos

```text
DISCOVER_SCHEDULE_FIXED_DELAY_MS -> DiscoveryScheduler
  -> GET webSearch /api/v1/search?q=...&limit=...
  -> combina resultados por URL y clasifica evidencia localmente
  -> JSON provisional legible en logs (sin persistencia)

Kafka task topic -> DiscoveryRequestListener -> DiscoveryWorkflow
  -> engineBroker POST /api/v1/research
  -> manageDatabase Kafka CREATE discoveryResults
  -> respuesta al topic de discoverSystem (si responseRequired=true)
```

La búsqueda usa tres consultas generales editables en
`DiscoveryQueries`: instrumentos financieros, recomendaciones de inversión y
noticias económicas. No están limitadas a una región, empresa ni ticker. Cada
consulta solicita hasta `DISCOVER_SEARCH_RESULTS_PER_QUERY` (1–20; default 5)
resultados. `webSearch` consulta su índice local OpenSearch, alimentado aparte
por Nutch; no es una búsqueda web en vivo. Las clasificaciones son coincidencias
de palabras clave sobre título y extracto, siempre marcadas como provisionales y
no verificadas. No se ejecutan recomendaciones financieras ni crawling.

La API de `engineBroker` requiere `market`, `instrument`, `objective` y
`simulation=true`; admite `userId` y `userRole` opcionales. En tareas Kafka,
`payload` debe contener los tres campos requeridos con valores no vacíos. Las
tareas incompatibles se registran como `REJECTED` con
`UNSUPPORTED_RESEARCH_REQUEST`, sin inventar datos.

La búsqueda se repite con el intervalo configurado y registra un JSON
provisional por página, agrupado por URL. El listener explícito mantiene
separadamente el flujo anterior. Las solicitudes
explícitas llevan `instanceId`,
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
| `DISCOVER_WEBSEARCH_BASE_URL` | No | Base URL de `webSearch`; default `http://127.0.0.1:8093`. En contenedores debe ser una dirección alcanzable desde discoverSystem. |
| `DISCOVER_WEBSEARCH_TIMEOUT` | No | Timeout por consulta HTTP; default `10s`, formato de duración Spring. |
| `DISCOVER_SEARCH_RESULTS_PER_QUERY` | No | Límite por consulta (1–20; default 5), acorde al límite configurado en webSearch. |
| `DISCOVER_SCHEDULE_FIXED_DELAY_MS` | Sí | Intervalo entre ejecuciones periódicas, en milisegundos. |
| `DISCOVER_SOURCE_CAPABILITY` | No | Metadato de la capacidad controlada actual; default `controlled`. |
| `DISCOVER_MAX_EVIDENCE_ITEMS` | No | Límite configurado de evidencias; default `100` (el corte actual no lo consume). |
| `DISCOVER_KAFKA_DLT_SUFFIX`, `DISCOVER_KAFKA_MAX_RETRIES`, `DISCOVER_KAFKA_RETRY_INTERVAL_MS`, `DISCOVER_KAFKA_RESPONSE_DELIVERY_TIMEOUT` | No | Política de error y publicación; defaults `.DLT`, `2`, `1000` y `5s`. |

`manageDatabase` también requiere `MANAGEDATABASE_INSTANCE_KEYS`: JSON que mapea
cada `instanceId` a su clave HMAC. Las credenciales y claves se proporcionan
externamente y no se registran. Las variables Kafka/MongoDB ya existentes en
manageDatabase y las variables de servicio de engineBroker se mantienen según
sus respectivos READMEs.

Arranca `webSearch` y su índice OpenSearch/Nutch según su README. Su API actual
es `GET /api/v1/search?q=<texto>&limit=<opcional>` y responde con `results[]`
que contienen `site`, `reason`, `details` y `risks`. Confirma la URL en
**Run/Debug Configuration → Environment variables** de IntelliJ.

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

Las pruebas unitarias no requieren Kafka, MongoDB, engineBroker ni Tavily:
verifican el contrato REST de `webSearch` contra un servidor HTTP local. Para
observar los resultados del índice real, arranca `webSearch` y `discoverSystem`.
Los mensajes `Provisional discovery page` contienen JSON creado por
`discoverSystem` a partir de los campos que devuelve `webSearch`. Para los
bloqueos de persistencia e integración BI, consulta
[`doc/context/PENDIENTES_DESCUBRIMIENTO.md`](doc/context/PENDIENTES_DESCUBRIMIENTO.md).
