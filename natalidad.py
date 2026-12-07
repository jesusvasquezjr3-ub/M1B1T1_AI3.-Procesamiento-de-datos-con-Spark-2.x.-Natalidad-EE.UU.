#!/usr/bin/env python3
"""Resuelve la práctica de natalidad con DataFrame y Spark SQL."""

import argparse
import hashlib
import json
import math
import platform
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    BooleanType, DoubleType, IntegerType, StringType, StructField, StructType,
)

COLUMNAS = (
    "source_year year month day wday state is_male child_race weight_pounds "
    "plurality apgar_1min apgar_5min mother_residence_state mother_race mother_age "
    "gestation_weeks lmp mother_married mother_birth_state cigarette_use "
    "cigarettes_per_day alcohol_use drinks_per_week weight_gain_pounds "
    "born_alive_alive born_alive_dead born_dead ever_born father_race "
    "father_age record_weight"
).split()
BOOLEANAS = {"is_male", "mother_married", "cigarette_use", "alcohol_use"}
TEXTO = {"state", "mother_residence_state", "lmp", "mother_birth_state"}
UMBRAL = 5.5

CAMPOS = [
    ("is_male", "n"),
    ("plurality", "n_peso", "media_lb"),
    ("year", "n"),
    ("cigarette_use", "n_peso", "media_lb"),
    ("tramo", "n_gestacion", "media_semanas"),
    ("state", "n"),
    ("cigarette_use", "alcohol_use", "n_peso", "media_lb"),
    ("mother_age", "mother_married", "cigarette_use", "n_peso", "n_bajo", "tasa_pct"),
]


def leer_natalidad(spark, ruta):
    """Comprueba el encabezado y conserva los campos vacíos como nulos."""
    with ruta.open(encoding="utf-8-sig") as archivo:
        if archivo.readline().rstrip("\r\n").split(",") != COLUMNAS:
            raise ValueError("El encabezado no coincide con natality.csv del curso.")

    tipos = {nombre: BooleanType() for nombre in BOOLEANAS}
    tipos.update({nombre: StringType() for nombre in TEXTO})
    tipos["weight_pounds"] = DoubleType()
    esquema = StructType([
        StructField(nombre, tipos.get(nombre, IntegerType()), True)
        for nombre in COLUMNAS
    ])
    return (spark.read.option("header", "true").option("mode", "FAILFAST")
            .schema(esquema).csv(str(ruta.resolve())))


def consultas_dataframe(datos, booleanos, edades):
    """Calcula las ocho respuestas con expresiones de DataFrame."""
    peso = F.col("weight_pounds")
    filtro_estado = F.col("state").isNotNull() & (F.col("state") != "")
    edad = F.col("mother_age")
    tramo = (F.when(edad < 20, 1).when(edad < 30, 2)
             .when(edad < 40, 3).when(edad >= 40, 4))
    claves_habitos = ["cigarette_use", "alcohol_use"]
    claves_bajo = ["mother_age", "mother_married", "cigarette_use"]

    sexo = (datos.where(F.col("is_male").isNotNull()).groupBy("is_male")
            .count().withColumnRenamed("count", "n").orderBy(F.desc("is_male")))
    peso_parto = (datos.where(F.col("plurality").isNotNull()).groupBy("plurality")
                  .agg(F.count(peso).alias("n_peso"), F.avg(peso).alias("media_lb"))
                  .orderBy(F.desc("media_lb"), F.asc("plurality")))
    anio = (datos.where(F.col("year").isNotNull()).groupBy("year").count()
            .withColumnRenamed("count", "n").orderBy("year"))
    peso_tabaco = (datos.where(F.col("cigarette_use").isNotNull())
                   .groupBy("cigarette_use")
                   .agg(F.count(peso).alias("n_peso"), F.avg(peso).alias("media_lb"))
                   .orderBy("cigarette_use"))
    gestacion = (datos.where(edad.isNotNull()).withColumn("tramo", tramo)
                 .groupBy("tramo")
                 .agg(F.count("gestation_weeks").alias("n_gestacion"),
                      F.avg("gestation_weeks").alias("media_semanas"))
                 .orderBy("tramo"))
    estados = (datos.where(filtro_estado).groupBy("state").count()
               .withColumnRenamed("count", "n")
               .orderBy(F.desc("n"), F.asc("state")).limit(10))
    habitos = (datos.groupBy(*claves_habitos)
               .agg(F.count(peso).alias("n_peso"), F.avg(peso).alias("media_lb")))
    combinaciones = (booleanos.select(F.col("valor").alias("cigarette_use"))
                     .crossJoin(booleanos.select(F.col("valor").alias("alcohol_use"))))
    peso_habitos = (combinaciones.join(habitos, claves_habitos, "left")
                    .fillna(0, ["n_peso"]).orderBy(*claves_habitos))
    riesgo = (datos.groupBy(*claves_bajo)
              .agg(F.count(peso).alias("n_peso"),
                   F.sum(F.when(peso < UMBRAL, 1).otherwise(0)).alias("n_bajo")))
    grupos = (edades.crossJoin(booleanos.select(F.col("valor").alias("mother_married")))
              .crossJoin(booleanos.select(F.col("valor").alias("cigarette_use"))))
    bajo = (grupos.join(riesgo, claves_bajo, "left").fillna(0, ["n_peso", "n_bajo"])
            .withColumn("tasa_pct", F.when(F.col("n_peso") > 0,
                        100.0 * F.col("n_bajo") / F.col("n_peso")))
            .orderBy(*claves_bajo))
    return sexo, peso_parto, anio, peso_tabaco, gestacion, estados, peso_habitos, bajo


def consultas_sql(spark):
    """Calcula las mismas respuestas con consultas sobre vistas temporales."""
    sentencias = (
        """SELECT is_male, COUNT(*) AS n FROM natalidad
           WHERE is_male IS NOT NULL GROUP BY is_male ORDER BY is_male DESC""",
        """SELECT plurality, COUNT(weight_pounds) AS n_peso,
                  AVG(weight_pounds) AS media_lb FROM natalidad
           WHERE plurality IS NOT NULL GROUP BY plurality
           ORDER BY media_lb DESC, plurality""",
        """SELECT year, COUNT(*) AS n FROM natalidad
           WHERE year IS NOT NULL GROUP BY year ORDER BY year""",
        """SELECT cigarette_use, COUNT(weight_pounds) AS n_peso,
                  AVG(weight_pounds) AS media_lb FROM natalidad
           WHERE cigarette_use IS NOT NULL GROUP BY cigarette_use ORDER BY cigarette_use""",
        """WITH tramos AS (
             SELECT CASE WHEN mother_age < 20 THEN 1 WHEN mother_age < 30 THEN 2
                         WHEN mother_age < 40 THEN 3 ELSE 4 END AS tramo,
                    gestation_weeks
             FROM natalidad WHERE mother_age IS NOT NULL
           )
           SELECT tramo, COUNT(gestation_weeks) AS n_gestacion,
                  AVG(gestation_weeks) AS media_semanas
           FROM tramos GROUP BY tramo ORDER BY tramo""",
        """SELECT state, COUNT(*) AS n FROM natalidad
           WHERE state IS NOT NULL AND state <> ''
           GROUP BY state ORDER BY n DESC, state LIMIT 10""",
        """WITH medias AS (
             SELECT cigarette_use, alcohol_use, COUNT(weight_pounds) AS n_peso,
                    AVG(weight_pounds) AS media_lb FROM natalidad
             GROUP BY cigarette_use, alcohol_use
           )
           SELECT t.valor AS cigarette_use, a.valor AS alcohol_use,
                  COALESCE(m.n_peso, 0) AS n_peso, m.media_lb
           FROM booleanos t CROSS JOIN booleanos a
           LEFT JOIN medias m ON t.valor = m.cigarette_use AND a.valor = m.alcohol_use
           ORDER BY t.valor, a.valor""",
        """WITH tasas AS (
             SELECT mother_age, mother_married, cigarette_use,
                    COUNT(weight_pounds) AS n_peso,
                    SUM(CASE WHEN weight_pounds < {umbral} THEN 1 ELSE 0 END) AS n_bajo
             FROM natalidad GROUP BY mother_age, mother_married, cigarette_use
           ),
           grupos AS (
             SELECT e.mother_age, m.valor AS mother_married, t.valor AS cigarette_use
             FROM edades e CROSS JOIN booleanos m CROSS JOIN booleanos t
           )
           SELECT g.mother_age, g.mother_married, g.cigarette_use,
                  COALESCE(r.n_peso, 0) AS n_peso, COALESCE(r.n_bajo, 0) AS n_bajo,
                  CASE WHEN r.n_peso > 0 THEN 100.0D * r.n_bajo / r.n_peso END AS tasa_pct
           FROM grupos g LEFT JOIN tasas r
             ON g.mother_age = r.mother_age AND g.mother_married = r.mother_married
             AND g.cigarette_use = r.cigarette_use
           ORDER BY g.mother_age, g.mother_married, g.cigarette_use""".format(umbral=UMBRAL),
    )
    return tuple(spark.sql(sentencia) for sentencia in sentencias)


def equivalentes(izquierda, derecha):
    if len(izquierda) != len(derecha):
        return False
    for fila_df, fila_sql in zip(izquierda, derecha):
        for a, b in zip(fila_df, fila_sql):
            if isinstance(a, float) and isinstance(b, float):
                if not math.isclose(a, b, rel_tol=1e-10, abs_tol=1e-10):
                    return False
            elif a != b:
                return False
    return True


def verificar_muestra(q, auditoria):
    """Comprueba totales y casos sin observaciones del archivo oficial."""
    if auditoria["filas"] != 16000 or auditoria["peso_nulo"] != 50:
        raise ValueError("Los totales no corresponden a la muestra oficial.")
    if sum(x["n"] for x in q[0]) != 16000 or sum(x["n"] for x in q[2]) != 16000:
        raise AssertionError("No cuadran los recuentos de sexo y año.")
    if len(q[5]) != 9 or sum(x["n"] for x in q[5]) != 247:
        raise AssertionError("No cuadra la cobertura de estados.")
    if [x["n_peso"] for x in q[6]] != [14358, 0, 0, 1592]:
        raise AssertionError("No cuadran las cuatro combinaciones de hábitos.")
    if len(q[7]) != 152 or sum(x["n_peso"] for x in q[7]) != 15950:
        raise AssertionError("No cuadra el denominador de bajo peso.")
    for fila in q[7]:
        n, bajos, tasa = fila["n_peso"], fila["n_bajo"], fila["tasa_pct"]
        if not 0 <= bajos <= n or (n == 0 and tasa is not None):
            raise AssertionError("Tasa incoherente en {}".format(fila))


def ejecutar(spark, ruta):
    datos = leer_natalidad(spark, ruta).cache()
    booleanos = spark.range(2).select((F.col("id") == 1).alias("valor"))
    edades = datos.select("mother_age").where("mother_age IS NOT NULL").distinct()
    datos.createOrReplaceTempView("natalidad")
    booleanos.createOrReplaceTempView("booleanos")
    edades.createOrReplaceTempView("edades")

    auditoria = datos.agg(
        F.count("*").alias("filas"),
        F.sum(F.col("weight_pounds").isNull().cast("int")).alias("peso_nulo"),
        F.sum(F.col("gestation_weeks").isNull().cast("int")).alias("gestacion_nula"),
        F.sum(F.col("state").isNull().cast("int")).alias("estado_nulo"),
    ).first().asDict()
    auditoria["columnas"] = len(datos.columns)
    comprobaciones = []
    resultados = []
    for numero, (df, sql, campos) in enumerate(zip(
            consultas_dataframe(datos, booleanos, edades), consultas_sql(spark), CAMPOS), 1):
        filas_df = df.select(*campos).collect()
        filas_sql = sql.select(*campos).collect()
        if not equivalentes(filas_df, filas_sql):
            raise AssertionError("DataFrame y SQL difieren en la pregunta {}".format(numero))
        comprobaciones.append({"pregunta": numero, "filas": len(filas_df), "coincide": True})
        resultados.append([fila.asDict() for fila in filas_df])
        print("Pregunta {}: {} filas, DataFrame y SQL coinciden.".format(numero, len(filas_df)),
              flush=True)
    verificar_muestra(resultados, auditoria)
    return {
        "spark": spark.version,
        "python": platform.python_version(),
        "java": spark.sparkContext._jvm.java.lang.System.getProperty("java.version"),
        "sha256": hashlib.sha256(ruta.read_bytes()).hexdigest(),
        "auditoria": auditoria,
        "verificacion": comprobaciones,
        "resultados": resultados,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv", type=Path, help="Ruta al archivo oficial natality.csv.")
    parser.add_argument("--salida", type=Path, help="Ruta opcional de resultados JSON.")
    args = parser.parse_args()
    spark = (SparkSession.builder.appName("AI3 Natalidad EE.UU.")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        if not spark.version.startswith("2."):
            raise RuntimeError("Se requiere Spark 2.x. Detectado: " + spark.version)
        resultados = ejecutar(spark, args.csv)
        contenido = json.dumps(resultados, indent=2, ensure_ascii=False, allow_nan=False)
        if args.salida:
            args.salida.write_text(contenido + "\n", encoding="utf-8")
        else:
            print(contenido)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
