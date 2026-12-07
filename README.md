# Procesamiento de datos con Spark 2.x

La actividad M1B1T1_AI3 analiza el fichero de natalidad de Estados Unidos del curso. Las ocho preguntas se resuelven en DataFrame y Spark SQL.

## Ejecutar las consultas

Coloca el CSV original del curso en `datos/natality.csv`. Usa Apache Spark 2.4.8, Java 8 y Python 3.7.

```sh
mkdir -p verificacion
spark-submit --master 'local[2]' natalidad.py datos/natality.csv \
  --salida verificacion/resultados-spark.json
python3 recalcular.py datos/natality.csv --comparar verificacion/resultados-spark.json
```

## Compilar el informe

Compila `informe.tex` con TeX Live. La segunda pasada actualiza el índice y las referencias.

```sh
pdflatex -halt-on-error informe.tex
pdflatex -halt-on-error informe.tex
```
