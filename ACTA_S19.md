# ACTA S19 — temp-stream

Equipo: Unai Aguirre. Fecha del ensayo: 13/12/2026.

> **No se hizo en DataLab.** El ensayo se hizo en local, en WSL Ubuntu: Kafka
> 3.9.1 en `127.0.0.1:9092` con el topic `sensores.temp`, Spark 4.3.0 y el
> checkpoint en `~/checkpoints/temp-stream`. Por eso el conector es
> `spark-sql-kafka-0-10_2.13:4.3.0` en lugar de `_2.12:3.5.9`. Los números
> son los que salieron en ese ensayo.

## 1. ¿Qué hace `spark/job_01.py` y por qué termina?

Lee el Parquet de `data/clean/indicators`, cuenta las filas con valor por
indicador y década (RDD, DataFrame y SQL), lo compara con el SQLite y
escribe `cobertura_decada/`. Es **batch**: el dato de entrada ya está
cerrado en disco, así que cuando lo ha leído todo da el resultado y
termina con `exit=0`.

## 2. ¿Qué hace `temp-stream` y por qué no termina?

Lee de Kafka los mensajes de los termómetros (`sensor`, `valor`, `ts`) y,
cada 5 segundos (un micro-lote), cuenta cuántos manda cada sensor en cada
minuto. Es **streaming**: la cinta nunca se cierra, siempre puede llegar
otro mensaje, así que el query se queda esperando con
`awaitAnyTermination()` hasta que lo paramos con Ctrl+C.

## 3. ¿Qué guarda el checkpoint?

Dos cosas, en `~/checkpoints/temp-stream`:

- **Progreso** (`offsets/`): por dónde iba en la cinta. Tras el primer
  arranque, `offsets/2` decía `{"sensores.temp":{"0":3}}`: ya había leído
  los mensajes 0, 1 y 2.
- **Estado** (`state/`): la cuenta a medias de cada ventana de un minuto
  que aún no ha cerrado la watermark.

`temp-nulos` solo tiene `offsets/` y `commits/`, sin `state/`, porque filtra
y no cuenta.

## 4. ¿Qué pasó en la prueba de parar y arrancar?

1. Arranque con la cinta vacía y publicamos 3 mensajes de `s01`. En el
   micro-lote 1 salió `s01 = 3` en el minuto 16:24.
2. Ctrl+C: los dos queries pararon limpios en 3 s.
3. Con el programa parado, `publicar_control.sh s02 2`: la cinta pasó de
   3 a 5 mensajes.
4. Segundo arranque, mismo comando y misma carpeta: **mismo id de query**
   (`ecf8d08c…`), la numeración siguió por el micro-lote 3 y salió solo
   `s02 = 2`. **No volvió a contar los 3 de `s01`.** El checkpoint funciona.

## 5. Reto: los dos eventos trampa

Nuestra apuesta antes de lanzarlo: el tardío no lo cuenta nadie (la
watermark solo espera 10 minutos); el roto lo cuenta `temp-stream` y lo
enseña `temp-nulos`. Lo que salió coincidió:

- **Tardío** (`ts` 16:05:43, 20 minutos antes): `temp-stream` no lo contó.
  La watermark estaba en 16:14:54 (el último mensaje, 16:24:54, menos 10
  minutos), así que se descartó. `temp-nulos` tampoco, porque su `valor`
  era 30.0.
- **Roto** (`temp` en vez de `valor`): `from_json` no falla, deja `valor`
  a `NULL`. `temp-stream` **sí lo contó** (`s09 = 1` a las 16:25), porque
  `count()` cuenta mensajes, no temperaturas. `temp-nulos` lo mostró:
  `s09 | NULL | 16:25:43`.

`temp-nulos` necesita **su propio checkpoint** porque cada query apunta su
propio progreso: si compartieran carpeta, uno pisaría los `offsets` del
otro y, al reanudar, alguno se saltaría o repetiría mensajes. Sin ese
segundo query el mensaje roto habría pasado como uno bueno sin que nadie
se enterase.

## Salida del test

```
$ pytest -q tests/s19
...........                                                              [100%]
11 passed in 0.07s
```
