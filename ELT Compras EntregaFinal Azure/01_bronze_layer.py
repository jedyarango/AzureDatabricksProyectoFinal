# Databricks notebook source
from pyspark.sql.functions import col, lit, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType

# COMMAND ----------

#Compras
folder_path_compras_presencial = r'abfss://sales-store@adlsfsalesstorejeyv.dfs.core.windows.net/landing/compras/Presencial.csv'
folder_path_compras_online = r'abfss://sales-store@adlsfsalesstorejeyv.dfs.core.windows.net/landing/compras/Online.json'

#Detalles
folder_path_detalles = r'abfss://sales-store@adlsfsalesstorejeyv.dfs.core.windows.net/landing/detalles/'
file_name="Alibaba.csv"
file_path_detalles=folder_path_detalles+'/'+file_name


# COMMAND ----------

#1 Realice la importación del archivo “Presencial.csv”
compras_presencial = (
    spark.read.format('csv')
    .option("header", True)
    .option("sep", ";")
    .option("inferSchema", "false")
    .load(folder_path_compras_presencial)
    #2 Cambie el nombre de las columnas
    .select(
        col("VentaId").alias("venta_id"),
        col("Factura").alias("factura"),
        col("Fecha_Orden").alias("fecha_orden"),
        col("Fecha_Entrega").alias("fecha_entrega"),
        col("Fecha_Envio").alias("fecha_envio"),
        col("Estado").alias("estado"),
        col("Cliente_Code").alias("cliente_code"),
        col("Tipo_Cliente").alias("tipo_cliente"),
        col("Nombres").alias("nombres"),
        col("Apellidos").alias("apellidos"),
        col("Vendedor").alias("vendedor"),
        col("Departamento").alias("departamento"),
        col("Metodo_Pago").alias("metodo_pago"),
        col("Subtotal").alias("subtotal"),
       )
    #3 Agregue dos columnas de trazabilidad:
    .withColumn("tipo_compra", lit("Presencial"))
    .withColumn("fecha_carga", current_timestamp())
)
compras_presencial.limit(5).display()

# COMMAND ----------

#4 Realice la importación del archivo “Online.json”
compras_online =(
     spark.read.format('json')
    .option("multiline","True")
    .load(folder_path_compras_online)
    #5 Cambie el nombre de las columnas
     .select(
        col("VentaId").alias("venta_id"),
        col("Factura").alias("factura"),
        col("FechaOrden").alias("fecha_orden"),
        col("FechaEntrega").alias("fecha_entrega"),
        col("FechaEnvio").alias("fecha_envio"),
        col("Estado").alias("estado"),
        col("ClienteCode").alias("cliente_code"),
        col("TipoCliente").alias("tipo_cliente"),
        col("Nombres").alias("nombres"),
        col("Apellidos").alias("apellidos"),
        col("Vendedor").alias("vendedor"),
        col("Departamento").alias("departamento"),
        col("MetodoPago").alias("metodo_pago"),

       )
     #6 Agregue dos columnas de trazabilidad:
    .withColumn("tipo_compra", lit("Online"))
    .withColumn("fecha_carga", current_timestamp())
  
)
#compras_online.printSchema()
compras_online.limit(5).display()

# COMMAND ----------

#7. Anexe los dataframes “compras_presencial” y “compras_online” en un solo dataframe llamado “df_compras”
df_compras = compras_presencial.unionByName(compras_online, allowMissingColumns=True)
print(compras_presencial.count())
print(compras_online.count())
print(df_compras.count())
#df_compras.printSchema()
#df_compras.groupBy("tipo_compra").count().display()
df_compras.limit(20).display()

# COMMAND ----------

#8 Realice la importación masiva de los archivos csv
df_detalles =(
spark.read.format('csv')
    .option("header", True)
    .option("sep", "|")
    .option("inferSchema", "false")
    .load(folder_path_detalles)
    #9 Cambie el nombre de las columnas
    .select(
        col("Detalle_ID").alias("detalle_id"),
        col("Factura").alias("factura"),
        col("Num_Tracking").alias("num_tracking"),
        col("Categoria").alias("categoria"),
        col("Subcategoria").alias("subcategoria"),
        col("Producto_ID").alias("producto_id"),
        col("Producto").alias("producto"),
        col("Unidades").alias("unidades"),
        col("Precio_Unitario").alias("precio_unitario"),
        col("Oferta_ID").alias("oferta_id"),
       )
     #10 Agregue dos columnas de trazabilidad:
    .withColumn("nombre_archivo", col("_metadata.file_name"))
    .withColumn("fecha_carga", current_timestamp())
) 
print(df_detalles.count())
df_detalles.groupBy("nombre_archivo").count().display()

#df_detalles.printSchema()
#df_detalles.limit(5).display()

# COMMAND ----------

try:
    # Cargar datos de base Tickets a la tabla Delta en la capa Bronze
    (
        df_compras.write
                .format("delta")
                .mode("overwrite")
                .saveAsTable("workspace.linio.bronze_compras")
    )

    # Cargar datos de base Atenciones a la tabla Delta en la capa Bronze
    (
        df_detalles.write
                    .format("delta")
                    .mode("overwrite")
                    .saveAsTable("workspace.linio.bronze_detalles")
    )

    dbutils.jobs.taskValues.set(key="estado", value="OK")
    
except Exception as e:
    import traceback
    # Tipo de error
    error_type = type(e).__name__
    # Descripcion del error
    error_summary = str(e)
    # Traza del error (ver en que parte se generó el error)
    error_trace = traceback.format_exc()
    
    # Error completo
    error_msg_full = f"{error_type}: {error_summary}\n{error_trace}"

    if len(error_msg_full) > 500:
        error_msg = error_msg_full[:500] + "\n[...] ERROR TRUNCADO [...]"
    else:
        error_msg = error_msg_full

    dbutils.jobs.taskValues.set(key="error", value=error_msg)
    raise e