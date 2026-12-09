# Databricks notebook source
# MAGIC %md
# MAGIC # Clase 07 · Ingesta inversa de Databricks a Google Sheets
# MAGIC El aplicativo de CTF Perú necesita una hoja actualizada dos veces al día. Esta demostración usa datos ficticios.
# MAGIC Ejecuta la versión 1 y luego la 2. En la segunda cambia PE-001, desaparece PE-002 y se incorpora PE-004.
# MAGIC Primero usa `publicar = no`. Para escribir, configura una hoja de pruebas y comparte el archivo con la cuenta de servicio como editora.

# COMMAND ----------

dbutils.widgets.dropdown("version_demo", "1", ["1", "2"])
dbutils.widgets.dropdown("publicar", "no", ["no", "si"])
dbutils.widgets.text("spreadsheet_id", "")
dbutils.widgets.text("pestana", "Demo CTF Peru")
dbutils.widgets.text("secret_scope", "")
dbutils.widgets.text("secret_key", "")

# COMMAND ----------

version = dbutils.widgets.get("version_demo")
if version not in ("1", "2"):
    raise ValueError("Selecciona la versión 1 o 2.")

consultas = {
    "1": """
        SELECT * FROM VALUES
            ('PE-001', 'En proceso', 120),
            ('PE-002', 'Pendiente', 80),
            ('PE-003', 'Cerrado', 200)
        AS demo(orden_id, estado, monto_pen)
        ORDER BY orden_id
    """,
    "2": """
        SELECT * FROM VALUES
            ('PE-001', 'Cerrado', 140),
            ('PE-003', 'Cerrado', 200),
            ('PE-004', 'Pendiente', 95)
        AS demo(orden_id, estado, monto_pen)
        ORDER BY orden_id
    """,
}
datos = spark.sql(consultas[version])
display(datos)
filas = [datos.columns, *[list(fila) for fila in datos.collect()]]
ids = [fila[0] for fila in filas[1:]]
if len(ids) != len(set(ids)):
    raise ValueError("Hay órdenes duplicadas en la salida.")

# COMMAND ----------

def celda(valor):
    if valor is None:
        return {}
    if isinstance(valor, bool):
        return {"userEnteredValue": {"boolValue": valor}}
    if isinstance(valor, (int, float)):
        return {"userEnteredValue": {"numberValue": valor}}
    return {"userEnteredValue": {"stringValue": str(valor)}}


def preparar_actualizacion(propiedades, filas):
    cuadricula = propiedades["gridProperties"]
    if len(filas) > cuadricula["rowCount"] or len(filas[0]) > cuadricula["columnCount"]:
        raise ValueError("Amplía la cuadrícula de la pestaña de pruebas antes de publicar.")
    return {
        "requests": [{
            "updateCells": {
                "range": {
                    "sheetId": propiedades["sheetId"],
                    "startRowIndex": 0,
                    "startColumnIndex": 0,
                    "endColumnIndex": len(filas[0]),
                },
                "rows": [{"values": [celda(valor) for valor in fila]} for fila in filas],
                "fields": "userEnteredValue",
            }
        }]
    }


def publicar_y_validar(filas):
    import json
    from urllib.parse import quote

    import requests
    from google.auth.transport.requests import AuthorizedSession
    from google.oauth2 import service_account

    spreadsheet_id = dbutils.widgets.get("spreadsheet_id").strip()
    pestana = dbutils.widgets.get("pestana").strip()
    scope = dbutils.widgets.get("secret_scope").strip()
    key = dbutils.widgets.get("secret_key").strip()
    if not all([spreadsheet_id, pestana, scope, key]):
        raise ValueError("Completa spreadsheet_id, pestana, secret_scope y secret_key.")

    credenciales = service_account.Credentials.from_service_account_info(
        json.loads(dbutils.secrets.get(scope=scope, key=key), strict=False),
        scopes=["https://www.googleapis.com/auth/spreadsheets"],
    )
    url = f"https://sheets.googleapis.com/v4/spreadsheets/{quote(spreadsheet_id, safe='')}"

    def obtener_json(respuesta, operacion):
        if not respuesta.ok:
            raise RuntimeError(f"{operacion} falló con HTTP {respuesta.status_code}.")
        return respuesta.json()

    try:
        with AuthorizedSession(credenciales) as sesion:
            metadatos = obtener_json(
                sesion.get(url, params={"fields": "sheets(properties)"}, timeout=30),
                "Consultar pestañas",
            )
            propiedades = next(
                (hoja["properties"] for hoja in metadatos["sheets"]
                 if hoja["properties"]["title"] == pestana),
                None,
            )
            if propiedades is None or propiedades.get("sheetType") != "GRID":
                raise ValueError("Crea y selecciona una pestaña normal de pruebas.")

            obtener_json(
                sesion.post(f"{url}:batchUpdate", json=preparar_actualizacion(propiedades, filas), timeout=45),
                "Publicar en Google Sheets",
            )
            rango = quote("'" + pestana.replace("'", "''") + "'!A:C", safe="")
            resultado = obtener_json(
                sesion.get(f"{url}/values/{rango}", params={"valueRenderOption": "UNFORMATTED_VALUE"}, timeout=30),
                "Leer de vuelta",
            )
    except requests.exceptions.RequestException as error:
        raise RuntimeError("Falló la conexión con Google Sheets. Revisa acceso de red y vuelve a ejecutar.") from error

    if resultado.get("values", []) != filas:
        raise RuntimeError("Google Sheets contiene valores distintos a la salida de Databricks.")


# COMMAND ----------

publicar = dbutils.widgets.get("publicar")
if publicar not in ("no", "si"):
    raise ValueError("El parámetro publicar debe ser no o si.")
if publicar == "si":
    publicar_y_validar(filas)
    print(f"Versión {version} publicada y verificada. Filas: {len(ids)}.")
else:
    print(f"Vista previa de la versión {version}. Filas: {len(ids)}. Órdenes: {', '.join(ids)}.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Repaso
# MAGIC - La pestaña de pruebas dedica las columnas A:C a la exportación. Una sola actualización publica los valores vigentes y limpia los valores anteriores de esas columnas.
# MAGIC - Si el módulo `google.auth` no está disponible, agrega `google-auth` y `requests` al entorno de Python del notebook.
# MAGIC - En Jobs & Pipelines, revisa la salida de la tarea y muestra dos horarios de ejemplo en la zona America/Santiago.
# MAGIC - Para el caso real, confirma la tabla definitiva de Perú, los encabezados que consume el aplicativo y la identidad con permiso de edición.
