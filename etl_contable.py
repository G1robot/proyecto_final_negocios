from pyspark.sql import SparkSession
from pyspark.sql.functions import col, year, month, date_format, coalesce, to_date, concat_ws, lit, expr, quarter

packages = ",".join([
    "io.delta:delta-spark_2.13:4.3.0",
    "com.mysql:mysql-connector-j:9.3.0"
])

spark = SparkSession.builder\
    .appName("Lakehouse Contable")\
    .config("spark.jars.packages", packages)\
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")\
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")\
    .config("spark.local.dir", "D:/spark-temp")\
    .getOrCreate()

jdbc_url = "jdbc:mysql://localhost:3306/dyjdb"
properties = {"user": "root", "password": "", "driver": "com.mysql.cj.jdbc.Driver"}

# ==========================================
# 2. CAPA BRONZE (Extracción cruda)
# ==========================================
print("Ejecutando Capa Bronze... Extrayendo de MySQL")
tablas = ["empresa", "cuenta", "compra", "venta", "ps_pagos", "bancarizacion_detalle", "kardex_registro", "puntoventa"]

for tabla in tablas:
    df = spark.read.jdbc(url=jdbc_url, table=tabla, properties=properties)
    df.write.format("delta").mode("overwrite").save(f"lakehouse/bronze/{tabla}")

# ==========================================
# 3. CAPA SILVER (Limpieza y curación)
# ==========================================
print("Ejecutando Capa Silver... Limpiando datos y manejando nulos")
df_empresa = spark.read.format("delta").load("lakehouse/bronze/empresa").dropDuplicates()
df_cuenta = spark.read.format("delta").load("lakehouse/bronze/cuenta").dropDuplicates()
df_compra = spark.read.format("delta").load("lakehouse/bronze/compra").dropDuplicates()
df_venta = spark.read.format("delta").load("lakehouse/bronze/venta").dropDuplicates()
df_pagos = spark.read.format("delta").load("lakehouse/bronze/ps_pagos").dropDuplicates()
df_banca = spark.read.format("delta").load("lakehouse/bronze/bancarizacion_detalle").dropDuplicates()
df_kardex = spark.read.format("delta").load("lakehouse/bronze/kardex_registro").dropDuplicates()
df_puntoventa = spark.read.format("delta").load("lakehouse/bronze/puntoventa").dropDuplicates()

df_compra_silver = df_compra.fillna(0.0, subset=["totalFact", "importeNeto", "creditoFiscal", "importexecto"])\
                            .fillna(-1, subset=["idcuenta"])
df_venta_silver = df_venta.fillna(0.0, subset=["totalFact", "importeNeto", "debitoFiscal", "importeExento"])\
                          .fillna(-1, subset=["idcuenta"])

df_pagos_silver = df_pagos.fillna(0.0, subset=["sueldo", "cns", "afp", "aguinaldo", "indeminizacion"])\
    .withColumn("fecha_calculada", expr("COALESCE(fechapago, fechadev, try_to_date(concat_ws('-', gestion, mes, '01')), to_date('2025-01-01'))"))

df_banca_silver = df_banca.fillna(0.0, subset=["monto_percibido"]).fillna(-1, subset=["idempresa"])

# ==========================================
# 4. CAPA GOLD (Modelado Estrella)
# ==========================================
print("Ejecutando Capa Gold... Fabricando Data Warehouse")

# A) FABRICACIÓN DE DIMENSIÓN TIEMPO
df_fechas = spark.sql("SELECT explode(sequence(to_date('2010-01-01'), to_date('2030-12-31'), interval 1 day)) as fecha")
dim_tiempo = df_fechas.select(
    expr("cast(date_format(fecha, 'yyyyMMdd') as int)").alias("id_tiempo"),
    col("fecha"),
    year("fecha").alias("anio"),
    month("fecha").alias("mes"),
    date_format(col("fecha"), "MMMM").alias("nombre_mes"),
    quarter(col("fecha")).alias("trimestre")
)

# B) DIMENSIÓN CUENTA 
dim_cuenta = df_cuenta.select(
    col("idcuenta").alias("id_cuenta"),
    col("cod").alias("codigo"),
    col("nombre"),
    col("tipo")
)

# C) DIMENSIÓN EMPRESA
dim_empresa = df_empresa.select(
    col("idempresa").alias("id_empresa"),
    col("razonSocial").alias("razon_social"),
    col("nit"),
    col("mesCierre").alias("mes_cierre")
)

# D) HECHOS VENTAS
fact_ventas = df_venta_silver.join(df_puntoventa, df_venta_silver["idpuntoVenta"] == df_puntoventa["idPuntoVenta"], "left").select(
    col("idventa").alias("id_venta"),
    expr("cast(date_format(fechaCliente, 'yyyyMMdd') as int)").alias("id_tiempo"),
    coalesce(df_puntoventa["idEmpresa"], lit(-1)).alias("id_empresa"),
    col("idcuenta").alias("id_cuenta"),
    col("totalFact").alias("total_facturado"),
    col("importeExento").alias("importe_exento"),
    col("importeNeto").alias("importe_neto"),
    col("debitoFiscal").alias("debito_fiscal")
)

# E) HECHOS COMPRAS
fact_compras = df_compra_silver.join(df_puntoventa, df_compra_silver["idPuntoVenta"] == df_puntoventa["idPuntoVenta"], "left").select(
    col("idcompra").alias("id_compra"),
    expr("cast(date_format(fechaProv, 'yyyyMMdd') as int)").alias("id_tiempo"),
    coalesce(df_puntoventa["idEmpresa"], lit(-1)).alias("id_empresa"),
    col("idcuenta").alias("id_cuenta"),
    col("totalFact").alias("total_facturado"),
    col("importexecto").alias("importe_exento"),
    col("importeNeto").alias("importe_neto"),
    col("creditoFiscal").alias("credito_fiscal")
)

# F) HECHOS NÓMINA
fact_nominas = df_pagos_silver.select(
    col("id").alias("id_pago_nomina"),
    expr("cast(date_format(fecha_calculada, 'yyyyMMdd') as int)").alias("id_tiempo"),
    coalesce(col("idempresa"), lit(-1)).alias("id_empresa"),
    col("sueldo").alias("sueldo_basico"),
    col("cns").alias("aportes_cns"),
    col("afp").alias("aportes_afp"),
    col("aguinaldo").alias("prevision_aguinaldo"),
    col("indeminizacion").alias("prevision_indemnizacion")
)

# G) HECHOS BANCARIZACIÓN
fact_bancarizacion = df_banca_silver.select(
    col("iddetalle").alias("id_bancarizacion"),
    expr("cast(date_format(fecha, 'yyyyMMdd') as int)").alias("id_tiempo"),
    col("idempresa").alias("id_empresa"),
    col("monto_percibido").alias("monto_transaccion"),
    col("tipo_doc_pago").cast("int").alias("tipo_documento_pago")
)

# H) HECHOS KARDEX TRIBUTARIO
fact_kardex = df_kardex.select(
    col("idkardex").alias("id_kardex"),
    expr("cast(date_format(fecha, 'yyyyMMdd') as int)").alias("id_tiempo"),
    col("idempresa").alias("id_empresa"),
    col("saldo_mes_anterior"),
    col("compras").alias("compras_declaradas"),
    col("ventas").alias("ventas_declaradas"),
    col("ivas").alias("monto_iva"),
    col("it").alias("monto_it")
)

# ==========================================
# 5. SERVING LAYER (Exportar a MySQL usando APPEND)
# ==========================================
print("Exportando Capa Gold a MySQL para Superset...")
jdbc_url_dw = "jdbc:mysql://localhost:3306/dw_contable"

try:
    print("Cargando Dimensiones...")
    dim_tiempo.write.jdbc(url=jdbc_url_dw, table="d_tiempo", mode="append", properties=properties)
    dim_empresa.write.jdbc(url=jdbc_url_dw, table="d_empresa", mode="append", properties=properties)
    dim_cuenta.write.jdbc(url=jdbc_url_dw, table="d_cuenta", mode="append", properties=properties)
    
    print("Cargando Tablas de Hechos...")
    fact_ventas.write.jdbc(url=jdbc_url_dw, table="th_ventas", mode="append", properties=properties)
    fact_compras.write.jdbc(url=jdbc_url_dw, table="th_compras", mode="append", properties=properties)
    fact_nominas.write.jdbc(url=jdbc_url_dw, table="th_nomina_pagos", mode="append", properties=properties)
    fact_bancarizacion.write.jdbc(url=jdbc_url_dw, table="th_bancarizacion", mode="append", properties=properties)
    fact_kardex.write.jdbc(url=jdbc_url_dw, table="th_kardex_tributario", mode="append", properties=properties)
    
    print("¡Datos exportados al Data Warehouse (MySQL) con éxito!")
except Exception as e:
    print(f"Ocurrió un error al exportar a MySQL: {e}")