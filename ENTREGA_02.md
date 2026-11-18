# ENTREGA 02 — Del ejemplo al universo

Repositorio: `uag8076-web/BigData2026` (el mismo de la Práctica 1).
Fuentes: perfil mledoze, catálogo de países del World Bank, seis indicadores
WDI (serie completa) y Eurostat `demo_pjan` (todos los geo, toda la serie).

## 1. Predicción

> **Aviso de honestidad.** El repositorio git se creó después de la primera
> ejecución completa del pipeline (04/11/2026), así que no podemos demostrar
> con un commit que la predicción fuese anterior. El razonamiento se hizo
> antes de ejecutar el transform, a partir de los metadatos de la API; aquí
> está tal cual, junto con la cifra que salió después.

**A · Bruto (lo comprueba el extract).** Con `per_page=1`, el World Bank
declara `"total": 17556` para cada uno de los seis indicadores (266 entidades
× 66 años, de 1960 a 2025). Espero **17 556 registros por indicador**, es
decir 105 336 en total, en 18 páginas de 1000 por indicador. El catálogo de
países declara 296 entradas. No es "6 × 17 556 = limpio": eso incluye
agregados y nulos.

**B · Limpio (lo decide el transform).** El catálogo tiene 79 agregados, así
que quedan 217 entidades no agregadas. Primera estimación, sin aplicar aún
el criterio: 217 × 66 ≈ **14 300 filas por indicador**, guardando los nulos
explícitos. Con el criterio (estados `independent == true` del perfil), la
cifra baja a ~194 países × 66 años ≈ **12 800**.

## 2. Resultado y diferencia

| Medida | Predicción | Obtenido |
| --- | --- | --- |
| Registros brutos por indicador WB | 17 556 | **17 556** en los 6 (18 páginas, cuadra con `total`) |
| Países aceptados | ~194 | **195** (194 con World Bank + Vaticano) |
| Filas limpias por indicador WB | ~14 300 → ~12 800 | **12 804** = 194 × 66 |
| Filas Eurostat | — | **2 577** (49 países) |
| Total `clean/indicators` | — | **79 401**, de ellas 11 534 con valor nulo |
| Filas con valor (cobertura Spark) | — | **67 867** |

**Diferencia.** La primera estimación (14 300) contaba los 22 territorios no
independientes del catálogo WB (Puerto Rico, Hong Kong…) y Channel Islands,
que el criterio descarta. El Vaticano es país aceptado, pero el World Bank no
lo tiene, así que da 194 × 66 y no 195 × 66.

## 3. Decisiones

- **Criterio de país** (`sources.yaml` → `country_criteria`): se acepta una
  entrada del perfil mledoze con `independent == true`, y además Kosovo por
  configuración (`include_iso3: [XKX]`), porque mledoze lo marca
  `independent: null` y el World Bank lo trata como país. Todo lo demás va a
  `data/clean/excluded_entities.csv` con fuente, código, nombre y motivo:
  79 agregados WB, 5 grupos de renta sin ISO3, 22 territorios del catálogo
  WB, Channel Islands, territorios del perfil y 10 agregados o variantes de
  Eurostat (`EU27_2020`, `EA20`, `DE_TOT`, `FX`…).
- **Equivalencias de código** (`code_equivalences`): `UNK→XKX` (mledoze),
  `EL→GRC`, `UK→GBR` y `XK→XKX` (Eurostat). No hay ningún `if` suelto en el
  código.
- **Indicadores**: los dos fijos (`NY.GDP.PCAP.CD`, `SP.POP.TOTL`) y cuatro
  más, que cubren salud, medio ambiente, tecnología y urbanización:
  - `SP.DYN.LE00.IN`: esperanza de vida, el indicador clásico de salud.
  - `EN.GHG.CO2.PC.CE.AR5`: CO2 per cápita. Sustituye a `EN.ATM.CO2E.PC`,
    que la API ha archivado (véase `BUGS.md` n.º 1).
  - `IT.NET.USER.ZS`: uso de Internet, la serie con más nulos (6 938), que
    sirve para probar el tratamiento de huecos.
  - `SP.URB.TOTL.IN.ZS`: población urbana, una serie completa en 1960–2025.
- **Particionado**: `data/clean/indicators/` se parte por `indicator_id`
  (7 carpetas). El filtro habitual es "este indicador", tiene pocos valores
  distintos y cada carpeta agrupa 194 países × 66 años. Por `iso3` saldrían
  195 carpetas diminutas y la poda no serviría con ese filtro.
- **Nulos**: se guardan como nulos explícitos (nunca 0). El esquema es
  `year int64` y `value double`. Si se repite
  `(iso3, indicator_id, year, source_id)`, el transform aborta.

## 4. Evidencia (salidas de terminal)

Extract, primera ejecución y siguientes (resumen de `data/raw/manifest.csv`):

```
    110 20261104T162413Z-a87a5f,downloaded
      1 20261104T162413Z-a87a5f,reused
    111 20261104T162506Z-2af329,reused
    ... (6 ejecuciones más, todas reused=111)
    111 20261118T150732Z-34042e,reused
```

```
[extract]   worldbank_gdp: 18 páginas, 17556 registros = total 17556 OK
[transform] countries: 195 países aceptados → countries.parquet
[transform] indicators: 79401 filas (11534 con valor nulo) → indicators/
[transform] huérfanos (país × fuente × indicador sin dato): 161 → join_orphans.csv
[cards] 195 fichas → cards
```

Job Spark (`python spark/job_01.py`, WSL Ubuntu, Spark 4.3.0, exit=0; salida
completa en `evidencias/job_01_salida.txt`):

```
[job01] particiones al leer: 7
[job01] cobertura → data/serving/spark/cobertura_decada (45 filas indicador × década)
[job01] OK: RDD == DataFrame == SQL == SQLite (45 claves, 67867 filas con valor)
```

Event log citado: `evidencias/eventlog_v2_local-1795016502380/` (copiado
entero desde `logs/spark-events/`, comprimido con zstd).

## 5. Preguntas de teoría (con nuestros datos)

**1 · ¿Qué hay en el event log antes de la primera acción del job?**
El event log de `local-1795016502380` tiene 259 eventos y 20 jobs. El
**job 0** (`parquet at …`, 1 stage) aparece **antes** de nuestra primera
acción, que es el `collect()` del RDD (job 1). Lo lanza `spark.read.parquet`
al listar `indicators/`, leer los *footers* e inferir el esquema y la
columna de partición `indicator_id`. Leer no es una acción, pero Spark
necesita el esquema para construir el DataFrame. El resto de jobs son los
`collect()` de DataFrame y SQL, la escritura de `cobertura_decada/` y el
`show()`. Hay más jobs que acciones porque AQE (`AdaptiveSparkPlan`) lanza un
job por cada etapa de consulta separada por un shuffle.

**2 · Particiones y shuffle.**
Particiones al leer el Parquet: **1 con `local[1]`, 4 con `local[4]` y 7 con
`local[*]`** (`evidencias/job_01_particiones_local1_local4.txt`). En nuestro
caso **sí cambia**, al contrario de lo que suele pasar con ficheros grandes.
Nuestros 7 ficheros son pequeños (643 KB en total) y Spark calcula el tamaño
de partición como
`min(maxPartitionBytes, max(openCostInBytes, bytes / defaultParallelism))`.
Con `openCostInBytes = 4 MB` por fichero, el paralelismo decide cuántos
ficheros se agrupan: con 1 núcleo, todos en 1 partición; con `local[*]`, uno
por fichero, 7. Con ficheros mayores de 128 MB mandaría `maxPartitionBytes` y
no el número de núcleos. En el plan físico, el shuffle es el operador
**`Exchange hashpartitioning(indicator_id, decada, …, 200)`**. Aparece dos
veces por el `countDistinct` (primero por `indicator_id, decada, iso3`, luego
por `indicator_id, decada`) y una más, `rangepartitioning`, por el `orderBy`.
Delante de cada Exchange hay un `HashAggregate` parcial: Spark reduce antes
de mover datos, igual que un *combiner* de MapReduce.

**3 · Tamaño CSV frente a Parquet.**
La misma tabla `indicators` (79 401 filas) ocupa **8 271 793 bytes en CSV**
(`data/clean/indicators.csv`) y **643 640 bytes en Parquet** (las 7
particiones): **12,9 veces menos**. Parquet guarda cada columna junta: los
`unit`, `indicator_label` y `source_id` se repiten miles de veces y se
codifican con diccionario, y además `indicator_id` ya no está en las filas
porque viaja en el nombre de la carpeta. Con tablas pequeñas no siempre gana:
`languages` (330 filas) ocupa 5 749 bytes en CSV y 6 205 en Parquet, por el
coste fijo del footer y el esquema.

## 6. Pendientes

- `CONTRIBUTORS.md` con los nombres y correos `@…ucjc.edu` del equipo.
- Spark solo corre en Linux (WSL): en Windows nativo falta `winutils.exe`
  (`BUGS.md` n.º 6).
- Las fichas usan la región del perfil (`Europe`, `Asia`…); la región del
  World Bank (`wb_region`) ya está en `countries` y podría usarse como
  alternativa.
- Medir el coste de Spark frente a pandas con más volumen (práctica siguiente).
