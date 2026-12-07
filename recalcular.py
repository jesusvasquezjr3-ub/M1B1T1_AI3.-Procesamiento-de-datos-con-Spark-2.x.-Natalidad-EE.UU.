#!/usr/bin/env python3
"""Recalcula desde el CSV las respuestas para contrastar la salida de Spark."""

import argparse
import csv
import hashlib
import itertools
import json
import math
import statistics
from collections import Counter, defaultdict
from pathlib import Path


def contar(filas, campo, orden=None):
    recuento = Counter(f[campo] for f in filas if f[campo] is not None)
    return [{campo: clave, "n": recuento[clave]} for clave in sorted(recuento, key=orden)]


def agrupar(filas, campos, medida):
    grupos = defaultdict(list)
    for fila in filas:
        clave = tuple(fila[campo] for campo in campos)
        if None not in clave:
            grupo = grupos[clave]
            if fila[medida] is not None:
                grupo.append(fila[medida])
    return grupos


def media(grupo):
    return statistics.mean(grupo) if grupo else None


def resultados(ruta):
    with ruta.open(encoding="utf-8-sig", newline="") as archivo:
        lector = csv.DictReader(archivo)
        ancho = len(lector.fieldnames)
        filas = [{clave: valor or None for clave, valor in fila.items()} for fila in lector]

    for fila in filas:
        for campo in ("mother_age", "year", "plurality", "gestation_weeks"):
            if fila[campo] is not None:
                fila[campo] = int(fila[campo])
        for campo in ("is_male", "cigarette_use", "alcohol_use", "mother_married"):
            if fila[campo] is not None:
                fila[campo] = {"false": False, "true": True}[fila[campo]]
        if fila["weight_pounds"] is not None:
            fila["weight_pounds"] = float(fila["weight_pounds"])
        edad = fila["mother_age"]
        fila["tramo"] = None if edad is None else 1 + sum(edad >= límite for límite in (20, 30, 40))

    partos = agrupar(filas, ("plurality",), "weight_pounds")
    tabaco = agrupar(filas, ("cigarette_use",), "weight_pounds")
    gestación = agrupar(filas, ("tramo",), "gestation_weeks")
    hábitos = agrupar(filas, ("cigarette_use", "alcohol_use"), "weight_pounds")
    riesgo = agrupar(filas, ("mother_age", "mother_married", "cigarette_use"), "weight_pounds")
    edades = sorted({f["mother_age"] for f in filas if f["mother_age"] is not None})
    valores = (False, True)

    q2 = [{"plurality": k[0], "n_peso": len(v), "media_lb": media(v)} for k, v in partos.items()]
    q2.sort(key=lambda f: (-(f["media_lb"] if f["media_lb"] is not None else -math.inf), f["plurality"]))
    q4 = [{"cigarette_use": k[0], "n_peso": len(v), "media_lb": media(v)} for k, v in sorted(tabaco.items())]
    q5 = [{"tramo": k[0], "n_gestacion": len(v), "media_semanas": media(v)} for k, v in sorted(gestación.items())]
    q6 = sorted(contar(filas, "state"), key=lambda f: (-f["n"], f["state"]))[:10]
    q7 = [{"cigarette_use": t, "alcohol_use": a, "n_peso": len(hábitos[t, a]),
           "media_lb": media(hábitos[t, a])} for t, a in itertools.product(valores, repeat=2)]
    q8 = []
    for edad, casada, fuma in itertools.product(edades, valores, valores):
        grupo = riesgo[edad, casada, fuma]
        n_bajo = sum(peso < 5.5 for peso in grupo)
        q8.append({"mother_age": edad, "mother_married": casada, "cigarette_use": fuma,
                   "n_peso": len(grupo), "n_bajo": n_bajo,
                   "tasa_pct": 100 * n_bajo / len(grupo) if grupo else None})

    return {
        "sha256": hashlib.sha256(ruta.read_bytes()).hexdigest(),
        "auditoria": {
            "filas": len(filas), "columnas": ancho,
            "peso_nulo": sum(f["weight_pounds"] is None for f in filas),
            "gestacion_nula": sum(f["gestation_weeks"] is None for f in filas),
            "estado_nulo": sum(f["state"] is None for f in filas),
        },
        "resultados": [contar(filas, "is_male", orden=lambda clave: -int(clave)),
                       q2, contar(filas, "year"), q4, q5, q6, q7, q8],
    }


def contrastar(esperado, spark):
    for clave in ("sha256", "auditoria"):
        if esperado[clave] != spark[clave]:
            raise ValueError("Difiere " + clave)
    if len(esperado["resultados"]) != len(spark["resultados"]):
        raise ValueError("Difiere el número de preguntas")
    for pregunta, (a, b) in enumerate(zip(esperado["resultados"], spark["resultados"]), 1):
        if len(a) != len(b):
            raise ValueError("Difiere el número de filas en la pregunta {}".format(pregunta))
        for r, s in zip(a, b):
            if r.keys() != s.keys():
                raise ValueError("Difieren los campos en la pregunta {}".format(pregunta))
            for clave, valor in r.items():
                otro = s[clave]
                if isinstance(valor, float) and isinstance(otro, float):
                    igual = math.isclose(valor, otro, rel_tol=1e-10, abs_tol=1e-10)
                else:
                    igual = valor == otro
                if not igual:
                    raise ValueError("Pregunta {}. Difieren {} y {}".format(pregunta, r, s))
        print("Pregunta {} validada de forma independiente. {} filas.".format(pregunta, len(a)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv", type=Path)
    parser.add_argument("--comparar", type=Path, help="Salida JSON de Spark para contrastar.")
    parser.add_argument("--salida", type=Path, help="Guardar el recálculo independiente.")
    args = parser.parse_args()
    esperado = resultados(args.csv)
    if args.comparar:
        contrastar(esperado, json.loads(args.comparar.read_text(encoding="utf-8")))
    if args.salida:
        args.salida.write_text(json.dumps(esperado, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
