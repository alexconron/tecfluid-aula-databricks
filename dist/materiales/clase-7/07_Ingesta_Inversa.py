# Databricks notebook source
# Parámetros
dbutils.widgets.text("tabla", "")
dbutils.widgets.text("spreadsheet_id", "")
dbutils.widgets.text("pestana", "Demo CTF Peru")
dbutils.widgets.text("secret_scope", "")
dbutils.widgets.text("secret_key", "")

tabla = dbutils.widgets.get("tabla").strip()
spreadsheet_id = dbutils.widgets.get("spreadsheet_id").strip()
pestana = dbutils.widgets.get("pestana").strip()
secret_scope = dbutils.widgets.get("secret_scope").strip()
secret_key = dbutils.widgets.get("secret_key").strip()

if not all((tabla, spreadsheet_id, pestana, secret_scope, secret_key)):
    raise ValueError("Completa tabla, spreadsheet_id, pestana, secret_scope y secret_key.")

# COMMAND ----------

datos = spark.table(tabla)

# COMMAND ----------

# Escribir en Google Sheets
import json
import math
from urllib.parse import quote

from google.auth.transport.requests import AuthorizedSession
from google.oauth2 import service_account


def celda(valor):
    if valor is None:
        return {}
    if isinstance(valor, bool):
        return {"userEnteredValue": {"boolValue": valor}}
    if isinstance(valor, int) and abs(valor) < 10**15:
        return {"userEnteredValue": {"numberValue": valor}}
    if isinstance(valor, float) and math.isfinite(valor):
        return {"userEnteredValue": {"numberValue": valor}}
    return {"userEnteredValue": {"stringValue": str(valor)}}


credenciales = service_account.Credentials.from_service_account_info(
    json.loads(dbutils.secrets.get(scope=secret_scope, key=secret_key), strict=False),
    scopes=["https://www.googleapis.com/auth/spreadsheets"],
)
url = f"https://sheets.googleapis.com/v4/spreadsheets/{quote(spreadsheet_id, safe='')}"

with AuthorizedSession(credenciales) as sesion:
    respuesta = sesion.get(url, params={"fields": "sheets(properties)"}, timeout=30)
    respuesta.raise_for_status()
    propiedades = next(
        (hoja["properties"] for hoja in respuesta.json()["sheets"]
         if hoja["properties"]["title"] == pestana),
        None,
    )
    if propiedades is None or propiedades.get("sheetType") != "GRID":
        raise ValueError("Revisa el nombre de la pestaña. Debe ser una pestaña normal de Google Sheets.")

    filas = [{"values": [celda(nombre) for nombre in datos.columns]}]
    for fila in datos.toLocalIterator():
        filas.append({"values": [celda(valor) for valor in fila]})

    sheet_id = propiedades["sheetId"]
    cuadricula = propiedades["gridProperties"]
    solicitudes = []
    for dimension, necesarias, actuales in (
        ("ROWS", len(filas), cuadricula["rowCount"]),
        ("COLUMNS", len(datos.columns), cuadricula["columnCount"]),
    ):
        if necesarias > actuales:
            solicitudes.append({"appendDimension": {
                "sheetId": sheet_id, "dimension": dimension, "length": necesarias - actuales,
            }})

    solicitudes.append({"updateCells": {
        "range": {"sheetId": sheet_id},
        "rows": filas,
        "fields": "userEnteredValue",
    }})
    respuesta = sesion.post(f"{url}:batchUpdate", json={"requests": solicitudes}, timeout=120)
    if not respuesta.ok:
        mensaje = respuesta.json().get("error", {}).get("message", respuesta.reason)
        raise RuntimeError(f"Google Sheets devolvió HTTP {respuesta.status_code}. {mensaje}")

print(f"{len(filas) - 1} filas de {tabla} copiadas a {pestana}.")
