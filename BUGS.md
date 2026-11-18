# BUGS — defectos que el universo destapa

Defectos reales encontrados al pasar de 5 países y 1 año a todos los países y
toda la serie. Cada uno: reproducción, efecto y arreglo (con el fichero donde
vive el arreglo).

## 1. Una respuesta HTTP 200 que no es un dato (indicador archivado)

- **Reproducción.** Pedir el indicador de CO2 de la tabla del enunciado:
  `https://api.worldbank.org/v2/country/all/indicator/EN.ATM.CO2E.PC?format=json`.
  La API responde **HTTP 200** con el cuerpo
  `[{"message":[{"id":"175","value":"The indicator was not found. It may have been deleted or archived."}]}]`.
- **Efecto.** El extract del starter solo mira el código HTTP: guardaba ese
  JSON en `data/raw/` como si fuera la serie, y el transform producía una
  fuente "vacía" sin ningún error visible.
- **Arreglo.** `src/extract.py` → `_parse_valid`: un 200 del World Bank sin
  metadatos de paginación, o con `message`, se marca `rejected` en el
  manifiesto y **no se escribe** en `raw/`. En `sources.yaml` se usa el
  sucesor vigente, `EN.GHG.CO2.PC.CE.AR5`.

## 2. Grupos de renta del World Bank sin código ISO3

- **Reproducción.** En cualquier indicador a escala universo hay 330 filas
  (5 entidades × 66 años) con `countryiso3code: ""`: *High income*, *Low
  income*, *Lower middle income*, *Upper middle income* y *Not classified*.
  No aparecen en el catálogo de países con `region = Aggregates`.
- **Efecto.** Filtrar agregados solo por el catálogo los deja pasar; con
  `iso3` vacío rompen la clave `(iso3, indicator_id, year, source_id)` y el
  join con `countries`.
- **Arreglo.** `src/transform.py` → `transform_worldbank_indicator`: un
  registro sin ISO3 se descarta y se anota en `excluded_entities.csv` con
  motivo `World Bank: grupo de renta sin código ISO3`.

## 3. Huérfanos que solo existían si el país no tenía *ningún* indicador

- **Reproducción.** Con los países de la Práctica 1 (ESP, FRA, BEL, CHE, MAR)
  y Eurostat activo, Marruecos no tiene población de Eurostat
  (`"value": {}`), pero `join_orphans.csv` del starter salía **vacío**.
- **Efecto.** El starter calculaba `países del perfil − países con algún
  indicador`; como MAR tiene PIB del World Bank, nunca contaba como
  huérfano. A escala universo esconde 146 huecos de Eurostat y los años
  todo-nulos (p. ej. PIB de Corea del Norte).
- **Arreglo.** `src/transform.py` → `_orphans`: un huérfano es
  `(iso3, source_id, indicator_id)` sin ninguna fila con valor, con motivo
  `sin filas` o `solo nulos`. Ahora salen 161.

## 4. La ficha comparaba al país consigo mismo y mezclaba años

- **Reproducción.** En la Práctica 1, `cards/MAR.md` decía *"Respecto a la
  media de Africa (4,672.47): este país está en 4,672.47"*: era el único
  africano del foco. Con la serie completa, el starter cogía la primera fila
  del país (cualquier año) y la comparaba con la media de todas las filas de
  la región (todos los años).
- **Efecto.** Comparativos sin sentido (autocomparación) y medias que mezclan
  décadas; la media además se dispara con Suiza o con agregados colados.
- **Arreglo.** `src/build_cards.py` → `RegionalIndex` y `_indicator_lines`:
  último año con dato del país y **mediana** de los demás países de su región
  en el mismo indicador, fuente y año; si no hay vecinos o el país no tiene
  dato, la ficha lo dice.

## 5. El manifiesto borraba la historia y cada ejecución volvía a descargar

- **Reproducción.** Ejecutar dos veces `python -m src.pipeline` con el
  starter: `manifest.csv` se abría en modo `"w"` y todo se descargaba de
  nuevo.
- **Efecto.** Sin auditoría de ejecuciones anteriores, y a escala universo
  (111 peticiones por ejecución) más tiempo y riesgo de HTTP 429.
- **Arreglo.** `src/extract.py` → `Manifest` (append fila a fila con
  `run_id`) y `_load_cached` (si `raw/` tiene el fichero válido, `reused`).
  Evidencia: la primera ejecución tiene `downloaded=110` y las siete
  siguientes `reused=111`. `--force` es la re-descarga explícita.

## 6. Spark no arranca en Windows sin `winutils.exe`

- **Reproducción.** `python spark/job_01.py` en Windows 11 con Java 21 y
  PySpark 4.3: `SparkContext` falla al iniciar el event log con
  `HADOOP_HOME and hadoop.home.dir are unset` en
  `RawLocalFileSystem.setPermission`.
- **Efecto.** El job termina con código 1 antes de leer ningún dato; no hay
  event log ni cobertura.
- **Arreglo.** Ejecutar el job en Linux (WSL Ubuntu, con OpenJDK 21), que es
  también el sistema de la integración continua. En Windows nativo haría
  falta `winutils.exe`/`hadoop.dll` en `HADOOP_HOME`.
