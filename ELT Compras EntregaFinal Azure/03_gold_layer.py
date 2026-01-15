# Databricks notebook source
# MAGIC %md
# MAGIC # Implementación de la Capa Gold

# COMMAND ----------

dbutils.widgets.text( "tipo_carga",  "Historico", "Tipo de Carga")
dbutils.widgets.text("fecha_carga", "2025-06-15", "Fecha de Carga")

# COMMAND ----------

from pyspark.sql.functions import  *
from delta.tables import DeltaTable
from datetime import datetime, timedelta

# COMMAND ----------

fecha_carga= dbutils.widgets.get("fecha_carga")
fecha_carga
tipo_carga = dbutils.widgets.get("tipo_carga")
tipo_carga

fecha_corte = datetime.strptime(fecha_carga, "%Y-%m-%d") - timedelta(days=60)
periodo_corte = fecha_corte.strftime("%Y%m")

# COMMAND ----------

#Traemos silver detalles sin validar
df_detalles=spark.table("workspace.linio.silver_detalles")

# COMMAND ----------

#Evaluar antes de cargar los datos de silver compras
try:
    if tipo_carga == "Historico":
        df_compras = spark.table("workspace.linio.silver_compras")
        print("Carga Histórica: Extrayendo TODOS los registros de silver_compras.")

    elif tipo_carga == "Incremental":        
        # Filtramos los datos de silver_compras antes de asignarlos al DataFrame
        df_compras = spark.table("workspace.linio.silver_compras").filter(col("periodo") >= lit(periodo_corte))
        print(f"Carga Incremental: Extrayendo registros de silver_compras donde periodo >= {periodo_corte}.")
        
    else:
        # Manejo de un tipo de carga no reconocido o por defecto
        print(f"Tipo de carga '{tipo_carga}' no reconocido. No se realizará la extracción.")

except Exception as e:
    import traceback
    error_msg = f"Error al extraer datos de silver_compras: {type(e).__name__}: {str(e)}\n{traceback.format_exc()}"
    print(error_msg)
    raise e

# COMMAND ----------

#Combinar las bases Compras y Detalles
df_fact_compras=df_detalles.join(df_compras,"factura","inner")

# COMMAND ----------

df_fact_compras = df_fact_compras.select(
    "periodo","venta_id", "factura","fecha_orden", "fecha_envio", "estado", "metodo_pago",
    "grupo_dias_abierto", "cliente_id","tipo_documento","num_documento","nombre_cliente","tipo_cliente","vendedor","departamento","detalle_id","tienda","categoria","subcategoria","producto","unidades","subtotal"
).withColumn("fecha_carga", current_timestamp())
df_fact_compras.limit(5).display()
df_compras_filtrado = df_fact_compras.filter(col("estado") == "Programado")
df_compras_filtrado.limit(5).display()

# COMMAND ----------

#Final
try:
    if tipo_carga == "Historico":
        # Carga de datos de la base consolidada a la tabla Delta en la capa Gold
        (
            df_fact_compras.write
                                .format("delta")
                                .mode("overwrite")
                                .partitionBy("periodo")
                                .option("overwriteSchema", True)
                                .saveAsTable("workspace.linio.gold_fact_compras")
        )

        dbutils.jobs.taskValues.set(key="estado", value="OK")

    elif tipo_carga == "Incremental":
        df_fact_compras = df_fact_compras.filter(col("periodo") >= lit(periodo_corte))
        (
            df_fact_compras.write
                        .format("delta")
                        .mode("overwrite")
                        .option("replaceWhere", "periodo >= {}".format(periodo_corte))
                        .saveAsTable("workspace.linio.gold_fact_compras")
        )

        dbutils.jobs.taskValues.set(key="estado", value="OK")

    else:
        dbutils.jobs.taskValues.set(key="estado", value="No Procesado")

except Exception as e:
    import traceback
    #tipo de error
    error_type=type(e).__name__
    #mensaje de error
    error_summary=str(e)
    #traza el error
    error_trace=traceback.format_exc()

    #error completo
    error_msg_full= f"Error: {error_type}: {error_summary}\n{error_trace}"

    if len(error_msg_full)>500:
        error_msg=error_msg_full[:500]+"\n[...] ERROR TRUNCADO [...]"
    else:   
        error_msg=error_msg_full

    dbutils.jobs.taskValues.set(key="error", value=error_msg)
    print(f"Error durante la carga de datos a tablas Delta: {e}")
    raise e