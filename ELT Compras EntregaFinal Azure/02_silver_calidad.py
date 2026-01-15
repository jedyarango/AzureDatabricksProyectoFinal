# Databricks notebook source
import json
from pyspark.sql.functions import col, length, current_timestamp

# COMMAND ----------

df_compras =spark.table("workspace.linio.silver_compras")
df_detalles =spark.table("workspace.linio.silver_detalles")


# COMMAND ----------

#reglas
reglas=[]

# COMMAND ----------

# MAGIC %md
# MAGIC #Reglas para Compras

# COMMAND ----------


# Si el [estado] es “Entregado” entonces la [fecha_envio] no debería contener valores nulos.
n_null_envio_entregado = df_compras.filter(
                            (col("estado") == "Entregado") & col("fecha_envio").isNull()
                        ).count()

reglas.append({
    "tabla":"silver_compras",
    "columna":"estado_fecha_envio",
    "regla":"no_null",
    "cumple":n_null_envio_entregado==0,
    "detalle": f"Registro nulos: {n_null_envio_entregado}"

})
# Si el [estado] es “Entregado” entonces la [fecha_envio] debe ser siempre mayor o igual a la [fecha_orden].
invalid_fecha_envio = df_compras.filter(
                            (col("estado") == "Entregado") &
                            (col("fecha_envio") < col("fecha_orden"))
                        ).count()

reglas.append({
    "tabla":"silver_compras",
    "columna":"estado_fecha_envio_fecha_orden",
    "regla":"invalid",
    "cumple":invalid_fecha_envio==0,
    "detalle": f"Registro invalidos: {invalid_fecha_envio}"

})

# COMMAND ----------

# MAGIC %md
# MAGIC #Reglas para detalles

# COMMAND ----------

#La columna [subtotal] debe ser un número mayor a cero.
no_zero=df_detalles.filter(col("subtotal")<0).count()
reglas.append({
    "tabla":"silver_detalles",
    "columna":"subtotal",
    "regla":"mayor_cero",
    "cumple":no_zero==0,
    "detalle": f"Registro Subtotal < 0: {no_zero}"
})

# COMMAND ----------

# MAGIC %md
# MAGIC #Imprimir Reglas

# COMMAND ----------

df_reglas = spark.createDataFrame(reglas)
df_reglas=df_reglas.select("tabla","columna","regla","cumple","detalle").withColumn("fecha_validacion",current_timestamp())


# COMMAND ----------

reglas

# COMMAND ----------

# MAGIC %md
# MAGIC #Cargar datos a tabla delta

# COMMAND ----------

# (
#     df_reglas.write.format("delta")
#     .mode("append")
#     .saveAsTable("linio.log_calidad_datos")
# )

# COMMAND ----------

fallas_criticas =[regla for regla in reglas if not regla["cumple"]]

if fallas_criticas:
    dbutils.jobs.taskValues.set(key="estado", value="Falla Critica")
    dbutils.jobs.taskValues.set(key="detalle", value=json.dumps(fallas_criticas))
else:
    dbutils.jobs.taskValues.set("estado", "Validacion Exitosa")

# COMMAND ----------

total_reglas = len(reglas)
reglas_cumplidas = sum(1 for regla in reglas if regla["cumple"])
reglas_no_cumplidas = sum(1 for regla in reglas if not regla["cumple"])
print(f"Total de reglas: {total_reglas}")
print(f"Reglas cumplidas: {reglas_cumplidas}")
print(f"Reglas no cumplidas: {reglas_no_cumplidas}")

# COMMAND ----------

fallas_criticas=reglas
json.dumps(fallas_criticas)