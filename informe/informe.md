# Informe — Observatorio país (Práctica 1)

> BORRADOR: revisadlo y redactadlo con vuestras palabras antes de entregar.

**Países de trabajo:** España (ESP), Francia (FRA), Bélgica (BEL), Suiza (CHE), Marruecos (MAR).
**Fuentes:** perfil mledoze/countries, World Bank PIB per cápita (`NY.GDP.PCAP.CD`), Eurostat población a 1 de enero (`demo_pjan`, 2023).
**Datos consultados:** `data/serving/observatorio.sqlite`, generado con `python -m src.pipeline` el 2026-11-04.

---

## Hallazgo 1 · El francés es el único idioma oficial que comparten varios países

**Pregunta.** ¿Hay idiomas oficiales que compartan varios de nuestros países?

**Cómo.** Agrupando la tabla larga `languages` por código de idioma:

```sql
SELECT language_name, COUNT(*) AS n_paises, GROUP_CONCAT(iso3, ', ') AS paises
FROM languages
GROUP BY language_code
HAVING COUNT(*) > 1;
```

**Respuesta.** Solo el francés: aparece en **3 de los 5 países** (BEL, CHE, FRA). Los otros 8 idiomas de la tabla (11 filas en total) son exclusivos de un país.

**Límites.** El cruce depende del código de idioma del perfil: Bélgica tiene alemán (`deu`) y Suiza *Swiss German* (`gsw`), que la consulta trata como idiomas distintos. Además, mledoze no distingue idioma oficial de idioma regional ni da número de hablantes.

---

## Hallazgo 2 · Los dos países con más idiomas son los de mayor PIB per cápita

**Pregunta.** ¿Tener más idiomas oficiales va asociado a un PIB per cápita mayor o menor?

**Cómo.** Join `countries` – `languages` – `indicators` por `iso3`:

```sql
SELECT c.iso3, COUNT(DISTINCT l.language_code) AS n_idiomas,
       ROUND(i.value, 2) AS pib_pc, i.year
FROM countries c
LEFT JOIN languages l  ON l.iso3 = c.iso3
LEFT JOIN indicators i ON i.iso3 = c.iso3 AND i.indicator_id = 'NY.GDP.PCAP.CD'
GROUP BY c.iso3
ORDER BY pib_pc DESC;
```

| País | Idiomas | PIB pc 2025 (USD) |
| --- | --- | --- |
| CHE | 4 | 114,769.01 |
| BEL | 3 | 60,750.27 |
| FRA | 1 | 48,985.73 |
| ESP | 1 | 38,627.25 |
| MAR | 2 | 4,672.47 |

**Respuesta.** Suiza (4 idiomas) y Bélgica (3) encabezan el PIB per cápita; Suiza casi triplica a España (114,769 frente a 38,627 USD). Pero Marruecos, con 2 idiomas, tiene el PIB más bajo, así que no hay una relación simple.

**Límites.** Son 5 países elegidos por nosotros, no una muestra: no se puede afirmar correlación ni causalidad. El PIB es de un solo año (2025) y en USD corrientes (no ajusta por poder adquisitivo).

---

## Hallazgo 3 · Eurostat no cubre a uno de cada cinco países del estudio

**Pregunta.** ¿Todas las fuentes cubren todos nuestros países?

**Cómo.** Contando países con dato por fuente y revisando `join_orphans` (huérfanos por fuente, calculados en `src/transform.py`):

```sql
SELECT source_id, COUNT(DISTINCT iso3) AS paises_con_dato,
       (SELECT COUNT(*) FROM countries) AS total
FROM indicators
GROUP BY source_id;

SELECT * FROM join_orphans;
```

**Respuesta.** World Bank cubre **5/5** países; Eurostat **4/5**: falta Marruecos (`MAR, eurostat_pop`). La API de Eurostat respondió HTTP 200 para Marruecos, pero con `"value": {}` vacío. Sin calcular huérfanos por fuente, este hueco habría pasado desapercibido (Marruecos sí tiene PIB).

**Límites.** No podemos comparar la población de Marruecos con la del resto usando la misma fuente; habría que añadir otra (p. ej. World Bank `SP.POP.TOTL`). Además, las dos fuentes tienen años distintos (PIB 2025, población 2023), así que no conviene combinarlas en una sola cifra (p. ej. PIB total).
