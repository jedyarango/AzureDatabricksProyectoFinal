# Databricks notebook source
import json
from pyspark.sql.functions import col, length, current_timestamp

# COMMAND ----------

df_compras =spark.table("workspace.linio.bronze_compras")
df_detalles =spark.table("workspace.linio.bronze_detalles")


# COMMAND ----------

#reglas
reglas=[]

# COMMAND ----------

# MAGIC %md
# MAGIC #Reglas para Compras

# COMMAND ----------


#La columna [factura] no deberia contener nulos.
n_null_factura= df_compras.filter(col("factura").isNull()).count()
reglas.append({
    "tabla":"bronze_compras",
    "columna":"factura",
    "regla":"no_null",
    "cumple":n_null_factura==0,
    "detalle": f"Registro nulos: {n_null_factura}"

})
#2 Longitud
#• La columna [factura] debería contener al menos 7 caracteres.
short_ids=df_compras.filter(length(col("factura"))<7).count()
reglas.append({
    "tabla":"bronze_compras",
    "columna":"factura",
    "regla":"longitud_minima_7",
    "cumple":short_ids==0,
    "detalle": f"Registros con longitud menor a 7: {short_ids}"
})
#3 duplicados
#• La columna [factura] no debería contar con datos duplicados.
duplicados=df_compras.groupBy("factura").count().filter(col("count")>1).count()
reglas.append({
    "tabla":"bronze_compras",
    "columna":"factura",
    "regla":"duplicados",
    "cumple":duplicados==0,
    "detalle": f"Registros duplicados: {duplicados}"
})
#4 No null en fecha
#• La columnas [fecha_orden] no deberia contener nulos.
n_null_fecha= df_compras.filter(col("fecha_orden").isNull()).count()
reglas.append({
    "tabla":"bronze_compras",
    "columna":"fecha_orden",
    "regla":"no_null",
    "cumple":n_null_fecha==0,
    "detalle": f"Registro nulos: {n_null_fecha}"
})

# COMMAND ----------

# MAGIC %md
# MAGIC #Reglas para detalles

# COMMAND ----------

#4 No null 
# • La columna [factura] no deberia contener nulos.
# • La columna [producto] no deberia contener nulos.
n_null_factura= df_detalles.filter(col("factura").isNull()).count()
reglas.append({
    "tabla":"bronze_detalles",
    "columna":"factura",
    "regla":"no_null",
    "cumple":n_null_factura==0,
    "detalle": f"Registro nulos: {n_null_factura}"
})
n_null_producto= df_detalles.filter(col("producto").isNull()).count()
reglas.append({
    "tabla":"bronze_detalles",
    "columna":"producto",
    "regla":"no_null",
    "cumple":n_null_producto==0,
    "detalle": f"Registro nulos: {n_null_producto}"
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

(
    df_reglas.write.format("delta")
    .mode("append")
    .saveAsTable("workspace.linio.log_calidad_datos")
)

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