FROM public.ecr.aws/lambda/python:3.12

# 1. Instalar dependencias del sistema y Driver ODBC 18

RUN dnf update -y && \
    dnf install -y unixODBC unixODBC-devel gzip tar findutils tzdata && \
    curl https://packages.microsoft.com/config/rhel/9.0/prod.repo > /etc/yum.repos.d/mssql-release.repo && \
    ACCEPT_EULA=Y dnf install -y msodbcsql18

# 2. Configurar odbcinst.ini DE FORMA DINÁMICA
# Buscamos el archivo real del driver (.so) y lo inyectamos en el archivo de configuración
RUN export DRIVER_PATH=$(find /opt/microsoft/msodbcsql18/lib64/ -name "libmsodbcsql-*.so*" | head -n 1) && \
    echo "Driver encontrado en: $DRIVER_PATH" && \
    echo "[ODBC Driver 18 for SQL Server]" > /etc/odbcinst.ini && \
    echo "Description=Microsoft ODBC Driver 18 for SQL Server" >> /etc/odbcinst.ini && \
    echo "Driver=$DRIVER_PATH" >> /etc/odbcinst.ini && \
    echo "UsageCount=1" >> /etc/odbcinst.ini

# 3. Copiar requerimientos e instalar
COPY requirements.txt ${LAMBDA_TASK_ROOT}
RUN pip install -r requirements.txt

# 4. Copiar código
COPY app.py ${LAMBDA_TASK_ROOT}

# 5. Comando de arranque
CMD [ "app.lambda_handler" ]