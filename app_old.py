import os
import pyodbc
import requests
import time
import traceback
import pymysql
from datetime import datetime


# ======================================================================================
# DEBUG: VER QUÉ SUBE EL LAYER
# ======================================================================================
def debug_layer():
    result = {}
    paths = [
        "/opt",
        "/opt/python",
        "/opt/lib",
        "/opt/etc",
        "/opt/etc/odbcinst.ini"
    ]

    for p in paths:
        result[p] = {
            "exists": os.path.exists(p),
            "content": os.listdir(p) if os.path.exists(p) and os.path.isdir(p) else "NOT_DIR_OR_NOT_FOUND"
        }

    if os.path.exists("/opt/etc/odbcinst.ini"):
        try:
            with open("/opt/etc/odbcinst.ini", "r") as f:
                result["/opt/etc/odbcinst.ini_text"] = f.read()
        except:
            result["/opt/etc/odbcinst.ini_text"] = "ERROR reading file"

    return result



# ======================================================================================
# Conexión a MySQL RDS
# ======================================================================================
def insert_fingerprint(ip):

    HOST = "db-monitoreo-caserones.cn24ekkaknsg.us-east-1.rds.amazonaws.com"
    USER = "admin"
    PASSWORD = "30cuY2[OAgAr"
    PORT = 3306
    DATABASE = "monitoreo_online"     # ← Ajusta el nombre correcto de tu BD en RDS

    try:
        conn = pymysql.connect(
            host=HOST,
            user=USER,
            password=PASSWORD,
            database=DATABASE,
            port=PORT,
            cursorclass=pymysql.cursors.DictCursor
        )

        with conn.cursor() as cursor:
            now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            sql = "CALL sp_insert_fingerprint(%s, %s)"
            cursor.execute(sql, (ip, now))
            conn.commit()

            return {
                "mysql_status": "OK",
                "inserted_ip": ip,
                "inserted_at": now,
            }

    except Exception as e:
        return {
            "mysql_status": "ERROR",
            "mysql_error": str(e),
            "trace": traceback.format_exc()
        }



# ======================================================================================
# MAIN HANDLER
# ======================================================================================
def lambda_handler(event, context):

    start_total = time.time()

    response = {
        "public_ip": None,
        "status_azure": "INIT",
        "message_azure": "",
        "server_time_azure": None,
        "execution_ms_azure": None,
        "mysql_result": None,
        "error_trace_azure": None,
        "connection_string_used": None,
        "debug_layer": debug_layer(),
        "execution_total_ms": None
    }

    # ------------------------------------------------------------
    # 1. OBTENER IP PÚBLICA DEL NAT GATEWAY
    # ------------------------------------------------------------
    try:
        ip = requests.get("https://api.ipify.org", timeout=3).text
        response["public_ip"] = ip
    except Exception as e:
        response["public_ip"] = "NO DISPONIBLE"
        response["message_azure"] = f"Error obteniendo IP pública: {str(e)}"


    # ------------------------------------------------------------
    # 2. VARIABLES DE CONEXIÓN A AZURE
    # ------------------------------------------------------------
    host = os.environ["DB_HOST"]
    user = os.environ["DB_USER"]
    password = os.environ["DB_PASS"]
    db = os.environ["DB_NAME"]

    conn_str = (
        "Driver={ODBC Driver 18 for SQL Server};"
        f"Server=tcp:{host},1433;"
        f"Database={db};"
        f"Uid={user};"
        f"Pwd={password};"
        "Encrypt=yes;"
        "TrustServerCertificate=no;"
        "Connection Timeout=5;"
    )

    response["connection_string_used"] = conn_str.replace(password, "***")

    # ------------------------------------------------------------
    # 3. PRUEBA DE CONEXIÓN A AZURE SQL
    # ------------------------------------------------------------
    start = time.time()

    try:
        conn = pyodbc.connect(conn_str)
        cursor = conn.cursor()
        cursor.execute("SELECT SYSDATETIME()")
        row = cursor.fetchone()

        response["status_azure"] = "OK"
        response["message_azure"] = "Conectado exitosamente a Azure SQL"
        response["server_time_azure"] = str(row[0])
        response["execution_ms_azure"] = round((time.time() - start) * 1000, 2)

    except Exception as e:
        response["status_azure"] = "ERROR"
        response["message_azure"] = str(e)
        response["execution_ms_azure"] = round((time.time() - start) * 1000, 2)
        response["error_trace_azure"] = traceback.format_exc()


    # -------------------------------------------------------------
    # 4. GUARDAR IP EN RDS MYSQL SI LA IP ES VÁLIDA
    # ------------------------------------------------------------
    if response["public_ip"] != "NO DISPONIBLE":
        response["mysql_result"] = insert_fingerprint(response["public_ip"])
    else:
        response["mysql_result"] = {
            "mysql_status": "SKIPPED",
            "reason": "No se pudo obtener la IP pública"
        }


    # ------------------------------------------------------------
    # 5. TIEMPO TOTAL
    # ------------------------------------------------------------
    response["execution_total_ms"] = round((time.time() - start_total) * 1000, 2)

    return response
