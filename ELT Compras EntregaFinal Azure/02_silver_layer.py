# Databricks notebook source
dbutils.widgets.text( "tipo_carga",  "Incremental", "Tipo de Carga")
dbutils.widgets.text("fecha_carga", "2025-06-15", "Fecha de Carga")
fecha_carga= dbutils.widgets.get("fecha_carga")
fecha_carga

# COMMAND ----------

from pyspark.sql.functions import *
from delta.tables import DeltaTable
from datetime import datetime, timedelta

# COMMAND ----------

tipo_carga = dbutils.widgets.get("tipo_carga")
tipo_carga

fecha_corte = datetime.strptime(fecha_carga, "%Y-%m-%d") - timedelta(days=60)
periodo_corte = fecha_corte.strftime("%Y%m")

# COMMAND ----------

# MAGIC %md
# MAGIC # Implementación de la Capa Silver

# COMMAND ----------

# MAGIC %md
# MAGIC ## Extraer datos de tabla Delta
# MAGIC
# MAGIC Guarde los datos importando en un dataframe llamado "df_compras"

# COMMAND ----------

df_compras= spark.table("workspace.linio.bronze_compras")
df_compras.limit(50).display()

# COMMAND ----------

columnas_utiles=["venta_id","factura","fecha_orden","fecha_entrega","fecha_envio","estado","cliente_code","tipo_cliente","nombres","apellidos","vendedor","departamento","metodo_pago","tipo_compra"]
df_compras=spark.table("workspace.linio.bronze_compras").select(columnas_utiles)
df_compras.limit(5).display()

# COMMAND ----------

df_compras =(
    df_compras.withColumn("venta_id", col("venta_id").cast("integer"))
    .withColumn("estado", col("estado").cast("string"))
    .withColumn("fecha_orden", col("fecha_orden").cast("date"))
    .withColumn("fecha_entrega", to_date(col("fecha_entrega"),"dd/MM/yyyy"))
    .withColumn("fecha_envio", to_date(col("fecha_envio"),"dd-MM-yy"))
    .withColumn("fecha_carga",lit(fecha_carga).cast("date"))
)
df_compras.limit(5).display()


# COMMAND ----------

df_compras=(
    df_compras.withColumn("factura",upper(trim(col("factura"))))
    .withColumn("tipo_cliente", upper(trim(col("tipo_cliente"))))
    .withColumn("nombres", initcap(trim(col("nombres"))))
    .withColumn("apellidos", initcap(trim(col("apellidos"))))
    .withColumn("vendedor", trim(col("vendedor")))
    .withColumn("departamento", trim(col("departamento")))
    .withColumn("metodo_pago", trim(col("metodo_pago")))
    .withColumn("estado",
        when(col("estado") == "1", "Creado")
            .when(col("estado") == "2", "En Curso")
            .when(col("estado") == "3", "Programado")
            .when(col("estado") == "4", "Cancelado")
            .when(col("estado") == "5", "Entregado")
            .otherwise("No Definido")
        )
    .withColumn("cliente_id", trim(split(col("cliente_code"),"-").getItem(0)).cast("integer"))
    .withColumn("num_documento", trim(split(col("cliente_code"),"-").getItem(1)))
    .withColumn("num_documento",
            when(length(col("num_documento")) < 8,
            lpad(col("num_documento"), 8, "0"))
            .otherwise(col("num_documento"))
        )
    .withColumn("tipo_documento",
            when(length(col("num_documento")) == "8","DNI")
            .when((length(col("num_documento")) == 11) & col("num_documento").startswith("10"), "RUC10")
            .when((length(col("num_documento")) == 11) & col("num_documento").startswith("20"), "RUC20")
            .otherwise(None)
        )
    .withColumn("nombre_cliente",concat_ws(" ", col("nombres"), col("apellidos")))
    .withColumn(
                    "dias_abierto",
                        when(
                            col("estado").isin("Creado", "En Curso", "Programado"),
                            date_diff(col("fecha_carga"), col("fecha_orden"))
                        ).otherwise(None)
        )
    .withColumn(
                "grupo_dias_abierto",
                when(col("dias_abierto").isNull(), None)
                .when(col("dias_abierto") <= 3, "[0 – 3 días]")
                .when(col("dias_abierto") <= 7, "[4 – 7 días]")
                .when(col("dias_abierto") >= 8, "[más de 8 días]")
                .otherwise(None)
            )
    .withColumn("periodo", date_format(col("fecha_orden"), "yyyyMM"))
)
df_compras.limit(5).display()


# COMMAND ----------

df_compras = df_compras.select(
    "venta_id", "factura", "tipo_compra", "fecha_orden", "fecha_entrega", "fecha_envio",
    "estado", "cliente_id", "tipo_documento", "num_documento", "nombre_cliente",
    "tipo_cliente", "vendedor", "departamento", "metodo_pago", "dias_abierto",
    "grupo_dias_abierto","periodo"
).withColumn("fecha_carga", current_timestamp())

df_compras.limit(5).display()
#fecha de envio esta vacio en los 3 estados solicitados solo en programado salen los dias
df_compras_filtrado = df_compras.filter(col("estado") == "Programado")
df_compras_filtrado.limit(5).display()

# COMMAND ----------

df_detalles= spark.table("workspace.linio.bronze_detalles")
df_detalles.limit(5).display()

# COMMAND ----------

columnas_utiles2=["detalle_id","factura","oferta_id","categoria","subcategoria","producto","unidades","precio_unitario","nombre_archivo"]
df_detalles=spark.table("workspace.linio.bronze_detalles").select(columnas_utiles2)
df_detalles.limit(5).display()

# COMMAND ----------

df_detalles = (
    df_detalles
    # Cast numéricos
    .withColumn("detalle_id", col("detalle_id").cast("integer"))
    .withColumn("unidades", col("unidades").cast("integer"))
    .withColumn("oferta_id", col("oferta_id").cast("integer"))
    .withColumn("precio_unitario", col("precio_unitario").cast("double"))
    # Limpieza de texto
    .withColumn("factura", upper(trim(col("factura"))))
    .withColumn("categoria", trim(col("categoria")))
    .withColumn("subcategoria", trim(col("subcategoria")))
    .withColumn("producto", trim(col("producto")))
    #
    .withColumn("subtotal", col("unidades") * col("precio_unitario"))
    # Tienda = texto antes del primer "."
    .withColumn("tienda", split(col("nombre_archivo"), "\\.").getItem(0))
)
df_detalles.limit(5).display()
df_detalles_filtrado = df_detalles.filter(col("unidades") > 1)
df_detalles_filtrado.limit(5).display()

# COMMAND ----------

df_detalles = df_detalles.select(
    "detalle_id", "factura","oferta_id", "categoria", "subcategoria", "producto",
    "unidades", "subtotal","tienda"
).withColumn("fecha_carga", current_timestamp())
df_detalles.limit(5).display()


# COMMAND ----------

#Final
try:
    # Carga de datos de las compras
    if tipo_carga == "Historico":
        (
            df_compras.write
                        .format("delta")
                        .mode("overwrite")
                        .partitionBy("periodo")
                        .option("overwriteSchema", "true")
                        .saveAsTable("workspace.linio.silver_compras")
        )
        
        # Carga de datos de detalles
        (
            df_detalles.write
                        .format("delta")
                        .mode("overwrite")
                        .saveAsTable("workspace.linio.silver_detalles")
        )

        spark.sql('''
                  OPTIMIZE workspace.linio.silver_detalles
                  ZORDER BY (detalle_id)
                  ''')

    elif tipo_carga == "Incremental":
        df_compras = df_compras.filter(col("periodo") >= lit(periodo_corte))
        (
            df_compras.write
                        .format("delta")
                        .mode("overwrite")
                        .option("replaceWhere", "periodo >= {}".format(periodo_corte))
                        .saveAsTable("workspace.linio.silver_compras")
        )

        dbutils.jobs.taskValues.set(key="estado", value="OK")
        
        # Carga de datos detalles silver
        tabla_delta = DeltaTable.forName(spark, "workspace.linio.silver_detalles")
        
        (
            tabla_delta.alias("t")
                        .merge(df_detalles.alias("n"), "t.detalle_id = n.detalle_id")
                        .whenMatchedUpdateAll()
                        .whenNotMatchedInsertAll()
                        .execute()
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
