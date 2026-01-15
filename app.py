import os
import pyodbc
import requests
import time
import traceback
import pymysql
import boto3
import json
import uuid
from datetime import datetime, date
from zoneinfo import ZoneInfo
import logging

# Configuración básica de logging
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# ======================================================================================
# NUEVO: CARGA DE SECRETOS (AWS SECRETS MANAGER)
# ======================================================================================
def get_secret():
    """
    Descarga las credenciales desde AWS Secrets Manager.
    El nombre del secreto se toma de la variable de entorno SECRET_NAME definida en template.yaml.
    """
    secret_name = os.environ.get("SECRET_NAME", "prod/monitoreo/credenciales")
    region_name = "us-east-1"

    # Crear cliente de Secrets Manager
    session = boto3.session.Session()
    client = session.client(service_name='secretsmanager', region_name=region_name)

    try:
        get_secret_value_response = client.get_secret_value(SecretId=secret_name)
        # Decodificar el JSON que contiene todas las claves
        if 'SecretString' in get_secret_value_response:
            return json.loads(get_secret_value_response['SecretString'])
        else:
            return json.loads(get_secret_value_response['SecretBinary'])
            
    except Exception as e:
        print(f"ERROR CRÍTICO: No se pudo leer el secreto {secret_name}. Error: {e}")
        # Si falla esto, la Lambda debe detenerse porque no puede funcionar sin claves
        raise e

# ======================================================================================
# CONFIGURACIÓN GENERAL (VARIABLES GLOBALES)
# ======================================================================================
print("--- Iniciando carga de credenciales desde AWS Secrets Manager ---")

# 1. Cargamos el secreto al iniciar el contenedor (Cold Start)
creds = get_secret()

# 2. Asignamos variables usando las claves EXACTAS de tu imagen de Secrets Manager

# --- MYSQL (Monitoreo Online) ---
MYSQL_HOST     = creds.get("MYSQL_HOST")
MYSQL_USER     = creds.get("MYSQL_USER")
MYSQL_PASSWORD = creds.get("MYSQL_PASSWORD")
# Convertimos el puerto a entero, por si viene como string "3306" en el JSON
MYSQL_PORT     = int(creds.get("MYSQL_PORT", 3306)) 
MYSQL_DB       = creds.get("MYSQL_DB")

# --- AZURE SQL (Fuente de Datos) ---
# Mapeamos los nombres de la imagen (DB_...) a tus variables de código (AZURE_...)
AZURE_HOST = creds.get("DB_HOST") 
AZURE_USER = creds.get("DB_USER")
AZURE_PASS = creds.get("DB_PASS")
AZURE_DB   = creds.get("DB_NAME")

# --- SERVICIOS AWS ---
S3_BUCKET_NAME = creds.get("S3_BUCKET")
SNS_TOPIC_ARN  = creds.get("SNS_TOPIC_ARN")

# Buffer de logs
logs_buffer = []

# ======================================================================================
# SISTEMA DE LOGGING
# ======================================================================================
def log_it(mensaje, tipo="INFO"):
    chile_tz = ZoneInfo("America/Santiago")
    ahora = datetime.now(chile_tz).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    texto_log = f"[{tipo}] [{ahora}] {mensaje}"
    print(texto_log)
    logs_buffer.append(texto_log)

def json_serial(obj):
    if isinstance(obj, (datetime, date)):
        return obj.isoformat()
    raise TypeError(f"Type {type(obj)} not serializable")

# ======================================================================================
# FUNCIÓN PARA ENVIAR CORREOS (SNS)
# ======================================================================================
def send_alert_email(asunto, mensaje):
    """Envía una alerta crítica vía AWS SNS"""
    if not SNS_TOPIC_ARN:
        log_it("ADVERTENCIA: No hay SNS_TOPIC_ARN configurado. Alerta no enviada.", "WARN")
        return

    try:
        sns = boto3.client('sns', region_name='us-east-1')
        sns.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=f"[ALERTA MONITOR] {asunto}",
            Message=f"Hora: {datetime.now()}\n\n{mensaje}"
        )
        log_it(f"¡Alerta SNS enviada! Asunto: {asunto}")
    except Exception as e:
        log_it(f"FALLO ENVÍO SNS: {str(e)}", "ERROR")

# ======================================================================================
# VERIFICACIÓN DE OBSOLESCENCIA (STALE DATA)
# ======================================================================================
def check_stale_data(horas_limite=3):
    """Revisa si llevamos mucho tiempo sin datos nuevos usando la tabla resumen"""
    log_it("Verificando antigüedad del último dato (Vía tabla ultimas_lecturas)...")
    try:
        conn = pymysql.connect(
            host=MYSQL_HOST, user=MYSQL_USER, password=MYSQL_PASSWORD,
            database=MYSQL_DB, port=MYSQL_PORT, cursorclass=pymysql.cursors.DictCursor
        )
        with conn.cursor() as cursor:
            # --- CAMBIO AQUÍ ---
            # Consultamos la tabla pequeña 'ultimas_lecturas'
            # Filtramos por 'enable = 1' para ignorar estaciones apagadas
            sql = "SELECT MAX(timestamp) as ultimo_dato FROM ultimas_lecturas WHERE enable = 1"
            cursor.execute(sql)
            row = cursor.fetchone()
        conn.close()

        if not row or not row['ultimo_dato']:
            log_it("La tabla ultimas_lecturas está vacía o sin datos válidos.", "WARN")
            return 

        last_date = row['ultimo_dato'] # Es datetime
        
        # Calculamos la diferencia
        diff = datetime.now() - last_date
        horas_sin_datos = diff.total_seconds() / 3600
        
        log_it(f"Último dato reportado por alguna estación hace: {round(horas_sin_datos, 2)} horas ({last_date})")

        if horas_sin_datos > horas_limite:
            asunto = f"CRÍTICO: {round(horas_sin_datos, 1)} horas sin datos"
            mensaje = (
                f"El sistema (tabla ultimas_lecturas) no reporta datos recientes en {round(horas_sin_datos, 2)} horas.\n"
                f"Último registro detectado: {last_date}\n"
                f"Límite permitido: {horas_limite} horas.\n\n"
                f"Acción requerida: Verificar que el proceso de carga esté actualizando la tabla 'ultimas_lecturas'."
            )
            send_alert_email(asunto, mensaje)

    except Exception as e:
        log_it(f"Error verificando obsolescencia: {e}", "ERROR")

# ======================================================================================
# 1. MYSQL: OBTENER LISTA
# ======================================================================================
def get_lecturas_mysql():
    log_it("Conectando a MySQL para obtener lista de estaciones...")
    try:
        conn = pymysql.connect(
            host=MYSQL_HOST, user=MYSQL_USER, password=MYSQL_PASSWORD,
            database=MYSQL_DB, port=MYSQL_PORT, cursorclass=pymysql.cursors.DictCursor
        )
        results = []
        with conn.cursor() as cursor:
            cursor.execute("CALL obtener_lecturas_habilitadas()")
            rows = cursor.fetchall()
            for row in rows:
                if isinstance(row['timestamp'], (datetime, date)):
                    row['timestamp'] = row['timestamp'].strftime('%Y-%m-%d %H:%M:%S')
                results.append(row)
        
        log_it(f"ÉXITO: Se obtuvieron {len(results)} estaciones habilitadas desde MySQL.")
        return results
    except Exception as e:
        log_it(f"ERROR obteniendo lista MySQL: {e}", "ERROR")
        # Aquí NO enviamos mail aún, porque podría ser un fallo transitorio de red.
        return []

# ======================================================================================
# 2. MYSQL: LOG IP
# ======================================================================================
def insert_fingerprint(ip):
    try:
        conn = pymysql.connect(
            host=MYSQL_HOST, user=MYSQL_USER, password=MYSQL_PASSWORD,
            database=MYSQL_DB, port=MYSQL_PORT, cursorclass=pymysql.cursors.DictCursor
        )
        with conn.cursor() as cursor:
            chile_tz = ZoneInfo("America/Santiago")
            now = datetime.now(chile_tz).strftime("%Y-%m-%d %H:%M:%S")
            cursor.execute("CALL sp_insert_fingerprint(%s, %s)", (ip, now))
            conn.commit()
        log_it(f"Fingerprint guardado para IP: {ip}")
    except Exception as e:
        log_it(f"No se pudo guardar fingerprint: {e}", "WARN")

# ======================================================================================
# 3. AZURE: BUSCAR DATOS
# ======================================================================================
def check_updates_azure(azure_conn, lista_estaciones):
    cursor = azure_conn.cursor()
    chile_tz = ZoneInfo("America/Santiago")
    now_chile = datetime.now(chile_tz)
    now_str = now_chile.strftime("%Y-%m-%d %H:%M:%S")
    
    resultados = {
        "metadata": {"fecha_ejecucion": now_str, "zona": "Chile"},
        "total_nuevos_registros": 0,
        "detalles": []
    }

    log_it(f"Iniciando búsqueda en Azure SQL. Fecha corte superior: {now_str}")
    estaciones_con_datos = 0
    
    for item in lista_estaciones:
        estacion_id = item['estacion']
        last_timestamp = item['timestamp'] 

        sql = """
        SELECT IDEstacion, TIMESTAMP, Caudal, Conductividad, Nivel, PH, Temperatura, VA 
        FROM dbo.PozosSMA_GPConsultores 
        WHERE TIMESTAMP > ? AND TIMESTAMP <= ? AND IDEstacion = ?
        """

        try:
            cursor.execute(sql, (last_timestamp, now_str, estacion_id))
            rows = cursor.fetchall()
            cantidad = len(rows)

            if cantidad > 0:
                estaciones_con_datos += 1
                log_it(f"-> HALLAZGO: Estación {estacion_id} tiene {cantidad} registros nuevos.")
                
                nuevos_datos = []
                columns = [column[0] for column in cursor.description]
                for row in rows:
                    row_dict = dict(zip(columns, row))
                    nuevos_datos.append(row_dict)

                resultados["detalles"].append({
                    "estacion": estacion_id,
                    "nuevos_encontrados": cantidad,
                    "data": nuevos_datos
                })
                resultados["total_nuevos_registros"] += cantidad
        except Exception as e:
            log_it(f"Error consultando estación {estacion_id}: {e}", "ERROR")

    log_it(f"Búsqueda finalizada. Total registros nuevos: {resultados['total_nuevos_registros']}")
    return resultados

# ======================================================================================
# 4. MYSQL: GUARDAR DATOS (CON ALERTA DE FALLO)
# ======================================================================================
def save_data_to_mysql(busqueda_result):
    total_registros = busqueda_result["total_nuevos_registros"]
    if total_registros == 0:
        return 0

    log_it(f"Intentando insertar {total_registros} registros en MySQL local...")
    inserted_count = 0
    
    try:
        conn = pymysql.connect(
            host=MYSQL_HOST, user=MYSQL_USER, password=MYSQL_PASSWORD,
            database=MYSQL_DB, port=MYSQL_PORT, cursorclass=pymysql.cursors.DictCursor
        )
        with conn.cursor() as cursor:
            sql_sp = "CALL sp_insertar_datos_prueba(%s, %s, %s, %s, %s, %s, %s, %s, %s)"
            for estacion_data in busqueda_result["detalles"]:
                rows = estacion_data["data"]
                for r in rows:
                    params = (
                        r.get('IDEstacion'), r.get('TIMESTAMP'), r.get('PH'),
                        r.get('Conductividad'), r.get('Temperatura'), r.get('Caudal'),
                        r.get('Nivel'), r.get('VA'), None
                    )
                    cursor.execute(sql_sp, params)
                    inserted_count += 1
        conn.commit()
        log_it(f"ÉXITO MYSQL: Se insertaron {inserted_count} filas.")
        return inserted_count
    except Exception as e:
        msg = f"ERROR CRÍTICO insertando en MySQL: {str(e)}"
        log_it(msg, "ERROR")
        # ALERTA: Falló la escritura en DB
        send_alert_email("Fallo Escritura MySQL", f"Se obtuvieron datos de Azure pero falló la inserción en MySQL.\nError: {msg}")
        return -1

# ======================================================================================
# 5. S3: SUBIR (CON ALERTA DE FALLO)
# ======================================================================================
def upload_to_s3(data_dict):
    log_it("Iniciando subida de respaldo JSON a S3...")
    try:
        s3_client = boto3.client('s3')
        chile_tz = ZoneInfo("America/Santiago")
        now_chile = datetime.now(chile_tz)
        
        today_folder = now_chile.strftime("%Y-%m-%d")
        file_name = f"{now_chile.strftime('%Y-%m-%d_%H-%M-%S')}_{str(uuid.uuid4())[:8]}.json"
        
        s3_key = f"{today_folder}/{file_name}"
        json_body = json.dumps(data_dict, default=json_serial)
        
        s3_client.put_object(
            Bucket=S3_BUCKET_NAME, Key=s3_key, Body=json_body, ContentType='application/json'
        )
        full_path = f"s3://{S3_BUCKET_NAME}/{s3_key}"
        log_it(f"ÉXITO S3: Archivo guardado en {full_path}")
        return full_path
    except Exception as e:
        msg = f"ERROR S3: {str(e)}"
        log_it(msg, "ERROR")
        # ALERTA: Falló el respaldo
        send_alert_email("Fallo Respaldo S3", f"Datos procesados pero falló la subida a S3.\nError: {msg}")
        return msg

# ======================================================================================
# HANDLER PRINCIPAL (CON ALERTA FATAL)
# ======================================================================================
def lambda_handler(event, context):
    global logs_buffer
    logs_buffer = []
    start_total = time.time()
    
    log_it("=== INICIO DE EJECUCIÓN LAMBDA ===")
    response = {"status": "RUNNING", "details": {}, "full_logs": []}

    try:
        # 1. Obtener
        lista_estaciones = get_lecturas_mysql()
        
        # 2. Conectar Azure
        log_it(f"Conectando a Azure SQL ({AZURE_HOST})...")
        conn_str = (
            "Driver={ODBC Driver 18 for SQL Server};"
            f"Server=tcp:{AZURE_HOST},1433;Database={AZURE_DB};Uid={AZURE_USER};Pwd={AZURE_PASS};"
            "Encrypt=yes;TrustServerCertificate=no;Connection Timeout=30;"
        )
        azure_conn = pyodbc.connect(conn_str)
        log_it("Conexión a Azure establecida.")
        
        # 3. Buscar
        busqueda_result = check_updates_azure(azure_conn, lista_estaciones)
        azure_conn.close()

        # 4. Procesar
        if busqueda_result["total_nuevos_registros"] > 0:
            log_it("Procesando datos encontrados...")
            mysql_inserted = save_data_to_mysql(busqueda_result)
            s3_path = upload_to_s3(busqueda_result)
            
            response["details"] = {
                "azure_found": busqueda_result["total_nuevos_registros"],
                "mysql_inserted": mysql_inserted,
                "s3_path": s3_path
            }
            response["status"] = "SUCCESS_DATA_PROCESSED"
        else:
            log_it("No hay datos nuevos.")
            response["status"] = "SUCCESS_NO_NEW_DATA"
            
            # --- CHECK DE OBSOLESCENCIA ---
            # Si no hay datos nuevos, revisamos si llevamos mucho tiempo así (3 horas)
            check_stale_data(horas_limite=3)

    except Exception as e:
        msg = f"ERROR FATAL: {str(e)}"
        log_it(msg, "CRITICAL")
        log_it(traceback.format_exc(), "TRACE")
        
        # ALERTA: El script colapsó
        send_alert_email("Error Fatal Script", f"El proceso se detuvo inesperadamente.\nError: {msg}\n\nTraceback:\n{traceback.format_exc()}")
        
        response["status"] = "ERROR"
        response["error_message"] = str(e)

    # 5. IP Check
    try:
        ip = requests.get("https://api.ipify.org", timeout=2).text
        insert_fingerprint(ip)
    except:
        pass

    duration = round((time.time() - start_total) * 1000, 2)
    log_it(f"=== FIN EJECUCIÓN ({duration} ms) ===")
    response["full_logs"] = logs_buffer
    return response