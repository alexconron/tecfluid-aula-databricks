# Databricks notebook source
# MAGIC %md
# MAGIC # Clase 7 · De Databricks a Google Sheets
# MAGIC
# MAGIC Vamos a consultar tres órdenes de compra ficticias en Databricks y subirlas a una hoja de prueba. Después cambiaremos los datos y revisaremos qué quedó en la misma pestaña.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Elegir la versión de la muestra
# MAGIC
# MAGIC Parte con `version_demo = 1` y `publicar = no`. Así puedes revisar los datos en Databricks antes de escribir en la hoja.

# COMMAND ----------

dbutils.widgets.dropdown("version_demo", "1", ["1", "2"])
dbutils.widgets.dropdown("publicar", "no", ["no", "si"])
dbutils.widgets.text("spreadsheet_id", "")
dbutils.widgets.text("pestana", "Demo CTF Peru")
dbutils.widgets.text("secret_scope", "")
dbutils.widgets.text("secret_key", "")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Consultar las órdenes en Databricks
# MAGIC
# MAGIC La consulta devuelve el número de orden, el estado y el monto en soles. Revisa en la salida que cada orden aparezca una sola vez.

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

# MAGIC %md
# MAGIC ## 3. Preparar las filas para Google Sheets
# MAGIC
# MAGIC Sheets recibe primero los encabezados y después las filas. Le pedimos que reemplace los valores de las columnas A:C de la pestaña de prueba. Si el nuevo corte tiene menos filas, se borran los valores que sobran.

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

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Escribir en la pestaña de prueba
# MAGIC
# MAGIC 1. Crea una pestaña de prueba y dale permiso de edición a la cuenta de servicio.
# MAGIC 2. Completa `spreadsheet_id` y `pestana`. En `secret_scope` y `secret_key` van los nombres con que Databricks encuentra la credencial.
# MAGIC 3. Cambia `publicar` a `si` y ejecuta el notebook completo.
# MAGIC
# MAGIC Si falta `google.auth`, agrega `google-auth` y `requests` al entorno del notebook.

# COMMAND ----------


def publicar_y_leer(filas):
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

    return resultado.get("values", [])


# COMMAND ----------

publicar = dbutils.widgets.get("publicar")
if publicar not in ("no", "si"):
    raise ValueError("El parámetro publicar debe ser no o si.")
filas_en_hoja = publicar_y_leer(filas) if publicar == "si" else None

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Comprobar qué quedó en la hoja
# MAGIC
# MAGIC El notebook compara la hoja con el resultado de la consulta. Cambia a `version_demo = 2`, ejecuta de nuevo con `publicar = si` y abre la misma pestaña.
# MAGIC
# MAGIC - ¿La orden PE-001 quedó cerrada por 140 soles?
# MAGIC - ¿Salió PE-002 y apareció PE-004?
# MAGIC - ¿PE-003 sigue con el mismo estado y monto?

# COMMAND ----------

if filas_en_hoja is not None:
    if filas_en_hoja != filas:
        raise RuntimeError("Google Sheets contiene valores distintos a la salida de Databricks.")
    print(f"Versión {version} publicada y verificada. Filas: {len(ids)}.")
else:
    print(f"Vista previa de la versión {version}. Filas: {len(ids)}. Órdenes: {', '.join(ids)}.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Revisar el job
# MAGIC
# MAGIC Abre el job **Tecfluid Clase 07 - Ingesta inversa a Google Sheets** y busca en **Runs** la corrida que dejó la versión 2. En **Schedules** están las 09:00 y las 15:00 de Santiago como ejemplo. El horario está pausado.
