# Databricks notebook source
# MAGIC %md
# MAGIC ###1.DATA_READING

# COMMAND ----------

dbutils.fs.ls('/FileStore/tables/')

# COMMAND ----------

df_json=spark.read.format('json').option('inferschema',True).option('header',True).option('multiline',False).load('/FileStore/tables/drivers.json')

# COMMAND ----------

df_json.display()

# COMMAND ----------

#Getting file location
dbutils.fs.ls('/FileStore/tables/BigMart_Sales.csv')

# COMMAND ----------

#Loading the data into df
df=spark.read.format('csv').option('header',True).option('inferschema',True).load('/FileStore/tables/BigMart_Sales.csv')

# COMMAND ----------

df.display()

# COMMAND ----------

df.printSchema()

# COMMAND ----------

from pyspark.sql.functions import*
df.select(col('Item_Identifier'),col('Item_weight'),col('Item_Fat_Content')).display()

# COMMAND ----------

df.filter(col('Item_Fat_Content')=='Regular').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###Schema Definition

# COMMAND ----------

df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ###DDL SCHEMA

# COMMAND ----------

ddl_schema = """
Item_Identifier STRING,
Item_Weight DOUBLE,
Item_Fat_Content DOUBLE,
Item_Visibility DOUBLE,
Item_Type STRING,
Item_MRP DOUBLE,
Outlet_Identifier STRING,
Outlet_Establishment_Year INT,
Outlet_Size STRING,
Outlet_Location_Type STRING,
Outlet_Type STRING,
Item_Outlet_Sales DOUBLE
"""


# COMMAND ----------

df=spark.read.format('csv').option('header',True).schema(ddl_schema).load('/FileStore/tables/BigMart_Sales.csv')

# COMMAND ----------

df.display()

# COMMAND ----------

df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ###structType() schema

# COMMAND ----------

from pyspark.sql.types import *
from pyspark.sql.functions import *

# COMMAND ----------

mystructtype_schem= StructType([
    StructField('Item_Identifier', StringType(), True),
    StructField('Item_Weight', StringType(), True),
    StructField('Item_Visibility', StringType(), True),
    StructField('Item_Type', StringType(), True),
    StructField('Item_MRP', StringType(), True),
    StructField('Outlet_Identifier', StringType(), True),
    StructField('Outlet_Establishment_Year', StringType(), True),
    StructField('Outlet_Size', StringType(), True),
    StructField('Outlet_Location_Type', StringType(), True),
    StructField('Outlet_Type', StringType(), True),
    StructField('Item_Outlet_Sales', StringType(), True)

])

# COMMAND ----------

df= spark.read.format('csv').option('header',True).schema(mystructtype_schem).load('/FileStore/tables/BigMart_Sales.csv')

# COMMAND ----------

df.printSchema()

# COMMAND ----------

df.display(5)

# COMMAND ----------

# MAGIC %md rereading schema from actual data

# COMMAND ----------

df= spark.read.format('csv').option('header',True).option('inferSchema',True).load('/FileStore/tables/BigMart_Sales.csv')

# COMMAND ----------

df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ### SELECT

# COMMAND ----------

df.select(col('Item_Identifier'),col('Item_weight'),col('Item_Type')).display()

# COMMAND ----------

df.select(col('Item_Identifier').alias('Item_id')).display()

# COMMAND ----------

df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###FILTER

# COMMAND ----------

df.filter(col('Item_Fat_Content')=='Regular').display()

# COMMAND ----------

df.filter((col('Item_Type')== 'Soft Drinks') & (col('Item_Weight')<10)).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### isin(),isNull()

# COMMAND ----------

df.filter((col('Outlet_Location_Type').isin('Tier 1','Tier 2'))& (col('Outlet_Size').isNull())).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### WITH COLUMNRENAMED

# COMMAND ----------

df.withColumnRenamed('Item_Weight','Item_wt').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### withColumn

# COMMAND ----------

# MAGIC %md
# MAGIC ##Scenario 1

# COMMAND ----------

df.withColumn('flag',lit('new')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC #scenario 2:

# COMMAND ----------

df.withColumn('multiply',col('Item_Weight')*col('Item_MRP')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC #scenario3

# COMMAND ----------

df.withColumn('Item_Fat_Content',regexp_replace(col('Item_Fat_content'),'Regular','Reg'))\
    .withColumn('Item_Fat_Content',regexp_replace(col('Item_Fat_Content'),'Low Fat','LF')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###Type Casting

# COMMAND ----------

df= df.withColumn('Item_Weight',col('Item_Weight').cast(StringType()))

# COMMAND ----------

df.printSchema()


# COMMAND ----------

# MAGIC %md
# MAGIC #sortby orderby()

# COMMAND ----------

# MAGIC %md
# MAGIC ##scenario 1

# COMMAND ----------

df.sort(col('Item_Weight').desc()).show(5)

# COMMAND ----------

# MAGIC %md
# MAGIC ##scenario 2

# COMMAND ----------

df.sort(['Item_Weight','Item_Visibility'],ascending=[0,1]).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###LIMIT

# COMMAND ----------

df.limit(10).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###Drop
# MAGIC

# COMMAND ----------

df.drop('Item_visibility').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###scenario2
# MAGIC

# COMMAND ----------

df.drop('Item_Visibility','Item_Type').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###drop duplicates

# COMMAND ----------

df.dropDuplicates().display()

# COMMAND ----------

df.dropDuplicates(subset=['Item_Type','Item_Identifier']).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Preparing Dataframes

# COMMAND ----------

data1= [('1','Kad'),('2','sid')]
schema1= 'id string, name string'
df1= spark.createDataFrame(data1,schema1)
df1.display()

# COMMAND ----------

data2= [('3','Ash'),('4','dav')]
schema2= 'id string,name string'
df2= spark.createDataFrame(data2,schema2)
df2.display()

# COMMAND ----------

df1.union(df2).display()

# COMMAND ----------

data3= [('Ash','3'),('dav','4')]
schema2= 'name string,id string'
df3= spark.createDataFrame(data3,schema2)
df3.display()

# COMMAND ----------

df1.unionByName(df3).display()

# COMMAND ----------

df3.union(df1).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###string functions

# COMMAND ----------

df.select(initcap('Item_Type')).display()

# COMMAND ----------

df.select(lower('Item_Type')).display()

# COMMAND ----------

df.select(lower('Item_Weight')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Date functions

# COMMAND ----------

df=df.withColumn('currentdate',current_date())
df.display()

# COMMAND ----------

df.withColumn('week_after',date_add('current_date',7)).display()

# COMMAND ----------

df=df.withColumn('week_before',date_sub('current_date',7))
df.display()

# COMMAND ----------

df.withColumn('datediff',datediff('currentdate','week_before')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### date format()

# COMMAND ----------

df.withColumn('week_before',date_format('week_before','dd-MM-yyyy')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###Handling Nulls

# COMMAND ----------

df.dropna('all').display()

# COMMAND ----------

df.dropna('any').display()

# COMMAND ----------

df.dropna(subset=['Item_Weight']).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###fill na

# COMMAND ----------

df.fillna('Not Available').display()

# COMMAND ----------

df.fillna('Not Available',subset=['Item_Weight']).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###split and indexing

# COMMAND ----------

df.withColumn('Outlet_Type1',split('Outlet_Type',' ')[1]).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Array_contains

# COMMAND ----------

df_exp= df.withColumn('Outlet_Type',split('Outlet_Type'," "))
df_exp.display()

# COMMAND ----------

df_exp=df.withColumn('Outlet_Type',split('Outlet_Type',' '))
df_exp.display()

# COMMAND ----------

df_exp.withColumn('Type_flag',array_contains('Outlet_Type','Type 1')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC #### group by

# COMMAND ----------

# MAGIC %md
# MAGIC ###sceanario1

# COMMAND ----------

df.groupBy('Item_Type').sum('Item_MRP').display()

# COMMAND ----------

df.groupBy('Item_Type').avg('Item_MRP').display()

# COMMAND ----------

df.groupBy('Item_Type','Outlet_Type').agg(sum('Item_MRP').alias('Total_MRP')).display()

# COMMAND ----------

df.groupBy('Item_Type').agg(avg('Item_MRP')).display()

# COMMAND ----------

df.groupBy('Item_Type').agg(avg('Item_MRP').alias('AVG_MRP')).sort(col('AVG_MRP').desc()).display()

# COMMAND ----------

df.groupBy('Item_Type','Outlet_Type').agg(sum('Item_MRP').alias('Total_MRP')).sort(['Item_Type','Outlet_Type'],ascending=[1,0]).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###scenario2

# COMMAND ----------

df.groupBy('Item_Type','Outlet_Size').agg(round(sum('Item_MRP'),2).alias('Total_MRP'),avg('Item_MRP').alias('AVG_MRP')).sort(['Total_MRP','Avg_MRP'],ascending=[0,1]).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### group by ,sort, round

# COMMAND ----------

df.groupBy('Item_Type','Item_Identifier').agg(round(sum('Item_MRP'),2).alias('Total_MRP')).sort(['Item_Type','Item_Identifier','Total_MRP'],ascending=[1,0,1]).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###collect list

# COMMAND ----------

data5= [('user1','book1'),('user2','book2'),('user3','book3'),('user1','book2'),('user2','book3')]
schema5= 'user string,book string'
df1= spark.createDataFrame(data5,schema5)
df1.display()

# COMMAND ----------

df1.groupby('user').agg(collect_list('book')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###PIVOT

# COMMAND ----------

df.select('Item_Type','Outlet_Size','Item_MRP').display()

# COMMAND ----------

df.groupby('Item_Type').pivot('Outlet_Size').agg(round(sum('Item_MRP'),2)).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###when otherwise

# COMMAND ----------

df1=df.withColumn('veg_flag',when(col('Item_Type')=='Meat','Non_veg').otherwise('veg'))

# COMMAND ----------

df1.withColumn('veg_exp_flag',when((col('veg_flag')=='veg') & (col('Item_MRP')>10),'veg_exp').when((col('veg_flag')=='veg') & (col('Item_MRP')<10),'veg_inexp').otherwise('non_veg')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###joins

# COMMAND ----------

dataj1 = [('1','gaur','d01'),
          ('2','kit','d02'),
          ('3','sam','d03'),
          ('4','tim','d03'),
          ('5','aman','d05'),
          ('6','nad','d06')] 

schemaj1 = 'emp_id STRING, emp_name STRING, dept_id STRING' 

df1 = spark.createDataFrame(dataj1,schemaj1)

dataj2 = [('d01','HR'),
          ('d02','Marketing'),
          ('d03','Accounts'),
          ('d04','IT'),
          ('d05','Finance')]

schemaj2 = 'dept_id STRING, department STRING'

df2 = spark.createDataFrame(dataj2,schemaj2)

# COMMAND ----------

df1.display()

# COMMAND ----------

df2.display()

# COMMAND ----------

# MAGIC %md
# MAGIC INNER JOIN

# COMMAND ----------

df1.join(df2,df1['dept_id']==df2['dept_id'],'inner').select('emp_id','department').display()

# COMMAND ----------

# MAGIC %md
# MAGIC LEFT JOIN

# COMMAND ----------

df1.join(df2,df1['dept_id']==df2['dept_id'],'left').select('emp_id','department').display()

# COMMAND ----------

# MAGIC %md
# MAGIC right join

# COMMAND ----------

df1.join(df2,df1['dept_id']==df2['dept_id'],'right').select('emp_id','department').display()

# COMMAND ----------

# MAGIC %md
# MAGIC Outer join

# COMMAND ----------

df1.join(df2,df1['dept_id']==df2['dept_id'],'outer').select('emp_id','department').display()

# COMMAND ----------

# MAGIC %md
# MAGIC Anti join
# MAGIC

# COMMAND ----------

df1.join(df2,df1['dept_id']==df2['dept_id'],'anti').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###Row number

# COMMAND ----------

df.display()

# COMMAND ----------

from pyspark.sql.window import Window

# COMMAND ----------

df.withColumn('ROW_NUMBER',row_number().over(Window.orderBy('Item_Identifier'))).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### rank

# COMMAND ----------

df.withColumn('rank',rank().over(Window.orderBy('Item_MRP'))).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###DENSE RANK

# COMMAND ----------

df.withColumn('rank',dense_rank().over(Window.orderBy('Item_MRP'))).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###cumulative sum

# COMMAND ----------

df.withColumn('cumsum',sum('Item_MRP').over(Window.orderBy('Item_Type'))).display()

# COMMAND ----------

df.withColumn('cumsum',sum('Item_MRP').over(Window.orderBy('Item_Type').rowsBetween(Window.unboundedPreceding,Window.currentRow))).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###udf
# MAGIC

# COMMAND ----------

def myfunc(x):
    return x*x

# COMMAND ----------

my_udf= udf(myfunc)

# COMMAND ----------

df.withColumn('udf',my_udf('Item_MRP')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###data writing

# COMMAND ----------

df.write.format('csv').save('filestore/tables/csv/data.csv')

# COMMAND ----------

