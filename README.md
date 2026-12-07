# discoverSystem

`discoverSystem` separa dos flujos: un scheduler autónomo y un listener Kafka
para solicitudes explícitas. El scheduler consulta por REST el índice local
OpenSearch expuesto por `webSearch`, agrupa páginas por URL canónica, las
clasifica provisionalmente y envía cada fuente a `manageDatabase` mediante un
`UPSERT` firmado por Kafka a `discoveredSources`. No llama a Tavily ni a
`engineBroker`. El listener Kafka conserva el flujo explícito hacia
`engineBroker` y la persistencia del resultado en `discoveryResults`. Ese
listener es una interfaz heredada, distinta del flujo previsto BI→`engineBroker`.

## Flujo y contratos

```text
DISCOVER_SCHEDULE_FIXED_DELAY_MS -> DiscoveryScheduler
  -> GET webSearch /api/v1/search?q=...&limit=...&requiredTitleAny=...&requiredAny=...&requiredUrlAny=...
  -> combina resultados por URL canónica y clasifica evidencia localmente
  -> Kafka UPSERT manageDatabase / discoveredSources (firma HMAC)
  -> log JSON provisional y confirmación de persistencia

Kafka task topic -> DiscoveryRequestListener -> DiscoveryWorkflow
  -> engineBroker POST /api/v1/research
  -> manageDatabase Kafka CREATE discoveryResults
  -> respuesta al topic de discoverSystem (si responseRequired=true)
```

La búsqueda usa cinco consultas editables en
`DiscoveryQueries`: búsqueda general de instrumentos financieros, catálogos
estructurados de instrumentos financieros, recomendaciones de inversión, datos
e indicadores económicos y noticias económicas. La consulta de catálogos exige
señales de URL propias de listados de instrumentos y coincidencias en las columnas
`ISIN`, `Symbol` y `Last Price`; no depende del título porque las descargas de datos
pueden no tenerlo. Las dos búsquedas económicas
comparten señales del tema en el título. La consulta de datos exige además un
contexto de datos. La de noticias exige una señal económica en el título y contexto informativo en
el título o contenido, con frases específicas como `press release`, `policy
decision` o `FOMC statement`; evita usar palabras sueltas como `statement` que
pueden aparecer en páginas de datos.
Basta con una alternativa dentro de cada grupo. `q` aporta relevancia
adicional. No están limitadas a una región, empresa ni ticker. Cada consulta solicita hasta `DISCOVER_SEARCH_RESULTS_PER_QUERY` (1–20; default 5)
resultados. `webSearch` consulta su índice local OpenSearch, alimentado aparte
por Nutch; no es una búsqueda web en vivo. La categoría se limita a la búsqueda
que encontró la página y se apoya en palabras clave del título y extracto. Las
clasificaciones siguen siendo provisionales y no verificadas. No se ejecutan recomendaciones financieras ni crawling.

Para `FINANCIAL_INSTRUMENTS`, las palabras que justifican la categoría y los
subtipos se comprueban solo contra el título y la ruta URL. Así el menú global
repetido en los extractos no convierte, por ejemplo, una página de ETF en una
página de acciones y bonos. El candidato incluye `pageType` (por ejemplo,
`ASSET_LISTING`) y `pageTypeEvidence`; ambos son coincidencias de patrones no
verificadas. `observedAssetSubtypes` representa tipos probables, no instrumentos
individuales. `instrumentDetectionStatus` indica cuando no se hallaron
identificadores etiquetados. El extracto y `evidence` conservan el contenido
original de `webSearch` para que BI pueda revisarlo.

La API de `engineBroker` requiere `market`, `instrument`, `objective` y
`simulation=true`; admite `userId` y `userRole` opcionales. En tareas Kafka,
`payload` debe contener los tres campos requeridos con valores no vacíos. Las
tareas incompatibles se registran como `REJECTED` con
`UNSUPPORTED_RESEARCH_REQUEST`, sin inventar datos.

La búsqueda se repite con el intervalo configurado, registra un JSON
provisional por página y confirma cada upsert de fuente. Si un upsert falla,
registra el error y continúa con las demás páginas. El listener explícito mantiene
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
es `GET /api/v1/search?q=<texto>&limit=<opcional>`; `discoverSystem` puede añadir
parámetros repetidos `requiredTitleAny`, `requiredAny` y `requiredUrlAny` para aplicar
grupos sobre el título, el contenido y la URL. Responde con
`results[]` que contienen `site`, `reason`, `details` y `risks`. Confirma la URL en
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
