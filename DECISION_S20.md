# DECISION_S20 — ¿batch o streaming?

Mismas 12 aulas y mismos eventos de ocupación (~180 eventos/hora en día
lectivo). Lo que cambia entre los dos casos es **cuándo** necesita el
consumidor el resultado. Hechos: `decision/casos.yaml` del repo del profesor.

## Caso A · Informe de las ocho

```text
latencia_util: horas; basta con que el informe esté listo antes de la consulta de las 08:00
frescura_admitida: horas; valen los datos hasta la noche anterior
decision: un job nocturno en la ventana 02:00–06:00 que agrega los eventos del día anterior y deja el informe preparado para las 08:00
consumidor_continuo: no; se consulta una sola vez al día, a las 08:00
conclusion_arquitectura: batch
por_que_no_la_otra: Kafka + Streaming 24/7 tendría el cluster encendido las 24 horas para un resultado que nadie mira hasta las 08:00, y con ~180 eventos/hora un job de minutos por la noche lo resuelve igual
```

## Caso B · Alerta de aforo

```text
latencia_util: menos de 2 minutos desde que un aula supera su aforo
frescura_admitida: minutos
decision: un query continuo sobre los mismos eventos que cuenta la ocupación por aula en ventanas de 1 minuto (con watermark) y avisa al superar el aforo, encendido mientras el edificio está abierto
consumidor_continuo: sí; el aviso puede hacer falta en cualquier minuto de la jornada
conclusion_arquitectura: streaming
por_que_no_la_otra: un batch nocturno daría el aviso entre las 02:00 y las 06:00, horas después de que el aula estuviera llena, cuando ya no se puede actuar
```

## Tres frases del consumidor

### Informe de las ocho

1. Lo usa el equipo que gestiona los espacios, a las 08:00, para
   planificar el día.
2. Si llega tarde, la planificación se hace a ciegas o con el informe de
   anteayer; molesta, pero no hay ningún peligro.
3. Si llega antes, ninguna: se queda guardado hasta las 08:00.

### Alerta de aforo

1. La usa conserjería o seguridad, en el mismo minuto en que un aula se
   llena.
2. Si llega tarde (más de 2 minutos), el aula sigue sobreocupada sin que
   nadie actúe y hay un problema de seguridad.
3. Si llega antes, ninguna acción extra: cuanto antes avise, antes se
   redirige a la gente a otra aula.
