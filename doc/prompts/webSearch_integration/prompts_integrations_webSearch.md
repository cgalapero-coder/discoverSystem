`webSearch` ya está implementado y devuelve resultados reales desde su índice OpenSearch local. Inspecciona su API y el estado actual de `discoverSystem`; usa los contratos que existan en el código, no los ejemplos de este prompt si difieren.

Quiero conectar `discoverSystem` con `webSearch` para que llame por REST síncrono, espere la respuesta y después procese los resultados. No llames a Tavily ni a `engineBroker` durante este flujo autónomo de descubrimiento.

## Alcance de esta fase

1. Sustituye la dependencia temporal de Tavily por un cliente REST de `webSearch`.
2. Elimina la dependencia del scheduler autónomo de un mercado, instrumento o ticker que yo tenga que conocer de antemano. Mantén únicamente configuración operativa, como URL de `webSearch`, timeout e intervalo.
3. Para el prototipo, genera consultas generales para estas categorías:
   - Instrumentos financieros: acciones, bonos, fondos y ETF.
   - Recomendaciones de inversión publicadas por fuentes externas.
   - Datos e indicadores económicos.
   - Noticias económicas, distinguiendo publicaciones informativas de páginas de datos.
   
   No restrinjas las consultas a Europa, Asia, una empresa o un instrumento concreto. Mantén las consultas generales en un lugar fácil de ajustar tras ver los resultados.
4. Clasifica los resultados en `discoverSystem`, no en `webSearch`. Permite que una misma página tenga varias categorías. Distingue claramente entre clasificación observada, evidencia y cosas aún no verificadas.
5. Genera un JSON provisional por página para que BI pueda entender qué podría investigar después. Como orientación, puede incluir:
   - URL, dominio, título y fecha de observación/publicación si está disponible.
   - Categoría o categorías; para valores, subtipo detectado (acción, bono, fondo, ETF u otro).
   - Resumen y extractos que sustenten la clasificación.
   - Entidades, instrumentos, ticker, ISIN, LEI, mercado, región, temas y periodo cubierto solo si aparecen en la evidencia.
   - Consulta que encontró la página, fecha de consulta y procedencia.
   - Preguntas u objetivo de investigación sugeridos para BI/`engineBroker`, claramente marcados como sugerencias.
   - Confianza o estado de verificación, sin presentar una coincidencia por palabras clave como prueba de fiabilidad.
6. Durante esta primera integración, escribe el JSON provisional en los logs de forma legible para que podamos evaluar qué está encontrando y cómo lo clasifica. No imprimas secretos ni el contenido completo de páginas.
7. Inspecciona el contrato vigente de `manageDatabase`. No inventes una colección o una operación para persistir este nuevo tipo de documento. Si no existe un contrato compatible, deja la persistencia pendiente, conserva el modelo JSON provisional y explica qué habría que cambiar en `manageDatabase`.
8. Conserva los flujos Kafka existentes salvo que el código demuestre que son parte del flujo autónomo que se está cambiando. No alteres su contrato como efecto colateral.

No cierres todavía el esquema final ni los campos de petición de `engineBroker`. Primero queremos observar resultados reales y ajustar interfaces, categorías y datos según lo que la tecnología encuentre y lo que BI necesite.

Al terminar, resume el flujo implementado, cómo ejecutarlo, un ejemplo redactado del JSON que produce y qué limitaciones observaste en la calidad de las búsquedas y clasificaciones.