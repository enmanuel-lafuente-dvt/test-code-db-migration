# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}silver_staging"  # Catálogo de destino
DST_SCHEMA="bgt" # Esquema de destino
DST_TABLE = "custom_mapping"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# TABLAS FUENTE - BGT TICKETS (extracción dinámica de customs)
TABLE_VICTORIA_TICKETS = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.bgt_sports_bet_leg_tickets_victoria"
TABLE_VALENCIA_TICKETS = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.bgt_sports_bet_leg_tickets_valencia"
TABLE_MADRID_TICKETS   = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.bgt_sports_bet_leg_tickets_madrid"

BGT_TICKET_TABLES = [TABLE_VICTORIA_TICKETS, TABLE_VALENCIA_TICKETS, TABLE_MADRID_TICKETS]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/silver_staging/static/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query

# COMMAND ----------

query = f"""
 
SELECT * FROM VALUES
    (-2,       -2,       NULL, '-2',           '5F70A2F11AE85C9F'),
    (-1,       -1,       1,    'Brand Codere',  '5F893C7CCC5E27AC'),
    (0,        0,        1,    'Brand Codere',  '525F2CF4A247DD5B'),
    (5,        5,        1,    'Brand Codere',  '00000000-0000-0000-0000-000000000000'),
    (13,       13,       1,    'Brand Codere',  '82019A192BE5AAC6'),
    (14,       14,       1,    'Brand Codere',  'F8B68F844B8AE7F5'),
    (15,       15,       1,    'Brand Codere',  '0E2E2ECAD7DD6493'),
    (16,       16,       1,    'Brand Codere',  '38DA831B561DEBE0'),
    (21,       21,       NULL, '21',            '1DA0ADD81E8F699D'),
    (22,       22,       1,    'Brand Codere',  '6B3D0A5CC48356FD'),
    (23,       23,       1,    'Brand Codere',  'F9E594E5DFC7C9B7'),
    (33,       33,       1,    'Brand Codere',  '340D658B1ACD0C8F'),
    (50,       50,       1,    'Brand Codere',  '00000000-0000-0000-0000-000000000000'),
    (51,       51,       1,    'Brand Codere',  'E2D8D4B6C58CA935'),
    (81,       81,       1,    'Brand Codere',  '00000000-0000-0000-0000-000000000000'),
    (82,       82,       1,    'Brand Codere',  'A5DCF8B069500977'),
    (94,       94,       1,    'Brand Codere',  '307FE5AEE6E82F96'),
    (96,       96,       1,    'Brand Codere',  '608CCABA3EF8E170'),
    (97,       97,       1,    'Brand Codere',  '00000000-0000-0000-0000-000000000000'),
    (98,       98,       1,    'Brand Codere',  '00000000-0000-0000-0000-000000000000'),
    (99,       99,       1,    'Brand Codere',  '2ED65B084F30A66C'),
    (102,      102,      1,    'Brand Codere',  '00000000-0000-0000-0000-000000000000'),
    (103,      103,      1,    'Brand Codere',  '95FB83209B7344E2'),
    (104,      104,      1,    'Brand Codere',  'D508A4DBAE7091D4'),
    (120,      120,      1,    'Brand Codere',  '63C3E410B02BB3F3'),
    (130,      130,      1,    'Brand Codere',  'B62E5F379219F15B'),
    (140,      140,      1,    'Brand Codere',  '01628647BF51C6B5'),
    (150,      150,      NULL, '150',           '50490005F46EEFB5'),
    (170,      170,      1,    'Brand Codere',  'AA8FA5E073CDF64B'),
    (180,      180,      1,    'Brand Codere',  '00000000-0000-0000-0000-000000000000'),
    (190,      190,      1,    'Brand Codere',  '00000000-0000-0000-0000-000000000000'),
    (191,      191,      1,    'Brand Codere',  '00000000-0000-0000-0000-000000000000'),
    (210,      210,      1,    'Brand Codere',  'CBFE8A23B5227DA5'),
    (230,      230,      1,    'Brand Codere',  '9DD05AF01CFF7E50'),
    (250,      250,      1,    'Brand Codere',  '07CE535E88045317'),
    (260,      260,      1,    'Brand Codere',  'CF01FB9960ED7FBD'),
    (300,      300,      1,    'Brand Codere',  '6C2480AD12543C92'),
    (401,      401,      1,    'Brand Codere',  '63434AE9A6A0EC2A'),
    (402,      402,      1,    'Brand Codere',  'CB5273F43DDE517F'),
    (403,      403,      1,    'Brand Codere',  'FFE86987102134B8'),
    (405,      405,      1,    'Brand Codere',  'C39751D9FB4B3383'),
    (407,      407,      1,    'Brand Codere',  'F754767773E83FC3'),
    (409,      409,      1,    'Brand Codere',  '63F6D13D722750F3'),
    (411,      411,      1,    'Brand Codere',  '4687AFE14A87B612'),
    (501,      501,      1,    'Brand Codere',  '1243F79F1F0AC07F'),
    (1000,     1000,     1,    'Brand Codere',  '00000000-0000-0000-0000-000000000000'),
    (1001,     1001,     1,    'Brand Codere',  '00000000-0000-0000-0000-000000000000'),
    (1002,     1002,     1,    'Brand Codere',  '00000000-0000-0000-0000-000000000000'),
    (1003,     1003,     1,    'Brand Codere',  '00000000-0000-0000-0000-000000000000'),
    (1004,     1004,     1,    'Brand Codere',  '00000000-0000-0000-0000-000000000000'),
    (1005,     1005,     1,    'Brand Codere',  '00000000-0000-0000-0000-000000000000'),
    (1006,     1006,     1,    'Brand Codere',  '00000000-0000-0000-0000-000000000000'),
    (1103,     1103,     1,    'Brand Codere',  '00000000-0000-0000-0000-000000000000'),
    (1104,     1104,     1,    'Brand Codere',  '00000000-0000-0000-0000-000000000000'),
    (1105,     1105,     1,    'Brand Codere',  '00000000-0000-0000-0000-000000000000'),
    (1106,     1106,     1,    'Brand Codere',  '00000000-0000-0000-0000-000000000000'),
    (1107,     1107,     1,    'Brand Codere',  '00000000-0000-0000-0000-000000000000'),
    (3000,     3000,     2,    'Racing Post',   '81A0566BB8558DEA'),
    (3001,     3001,     2,    'Racing Post',   'DFA7E24842455E80'),
    (3002,     3002,     2,    'Racing Post',   '9570523F12DD0988'),
    (3003,     3003,     2,    'Racing Post',   'D7209D094D97C68D'),
    (3004,     3004,     2,    'Racing Post',   'C9EC32D2851F72A6'),
    (3005,     3005,     2,    'Racing Post',   '9F3853B1996BBE72'),
    (3006,     3006,     2,    'Racing Post',   '1505DC618D324E8E'),
    (3007,     3007,     2,    'Racing Post',   '0'),
    (3008,     3008,     2,    'Racing Post',   '712B22CF05706238'),
    (3009,     3009,     2,    'Racing Post',   '9F0854017DA82EBB'),
    (3010,     3010,     2,    'Racing Post',   '2833BBB28F980A27'),
    (3011,     3011,     2,    'Racing Post',   '2210458E5445AFAF'),
    (3012,     3012,     2,    'Racing Post',   '242C0D996B77DA4A'),
    (3013,     3013,     2,    'Racing Post',   '12913DFE0C37F71F'),
    (3014,     3014,     2,    'Racing Post',   'C8DBBBF120A190AC'),
    (3015,     3015,     2,    'Racing Post',   '1226D149FA33DBED'),
    (3016,     3016,     2,    'Racing Post',   'AC242621FADF32F2'),
    (3017,     3017,     2,    'Racing Post',   '3253441E7E13138B'),
    (3018,     3018,     2,    'Racing Post',   '0'),
    (3019,     3019,     2,    'Racing Post',   'A2E7D18D0D91841A'),
    (3020,     3020,     2,    'Racing Post',   'E792ECB901452F5E'),
    (3021,     3021,     2,    'Racing Post',   '8D04446CB9111F4A'),
    (3022,     3022,     2,    'Racing Post',   '1BC5EE8FB53D0B22'),
    (3023,     3023,     2,    'Racing Post',   '3DD361E402A49E3B'),
    (3024,     3024,     2,    'Racing Post',   'C72EFBA92B47E395'),
    (3025,     3025,     2,    'Racing Post',   'CD19AB5BDCA1226B'),
    (3026,     3026,     2,    'Racing Post',   '0'),
    (3027,     3027,     2,    'Racing Post',   'CD40F7BF0E30EB0E'),
    (3028,     3028,     2,    'Racing Post',   '17C458EE34D1AC86'),
    (3029,     3029,     2,    'Racing Post',   '6D7D0888521B711B'),
    (3030,     3030,     2,    'Racing Post',   '9A45C7F22B27878B'),
    (3031,     3031,     2,    'Racing Post',   '0C6512CEDACDF0E5'),
    (3032,     3032,     2,    'Racing Post',   '1E401C713A39B233'),
    (3033,     3033,     2,    'Racing Post',   '0'),
    (3034,     3034,     2,    'Racing Post',   '3A23F42FDE1885A4'),
    (3035,     3035,     2,    'Racing Post',   '84AC96C9501E0F86'),
    (3036,     3036,     2,    'Racing Post',   'E6BDA252ABAADBF1'),
    (3037,     3037,     2,    'Racing Post',   '040577F76DFB2DE2'),
    (3038,     3038,     2,    'Racing Post',   '4AF53891A84823AD'),
    (3039,     3039,     2,    'Racing Post',   'DC49956FFABDE45D'),
    (3040,     3040,     2,    'Racing Post',   'B5BF547759FE695B'),
    (3041,     3041,     2,    'Racing Post',   '0318BB631712BC84'),
    (3042,     3042,     2,    'Racing Post',   '51F8C0C6350562A0'),
    (3043,     3043,     2,    'Racing Post',   'D399B4F732C02086'),
    (3044,     3044,     2,    'Racing Post',   '8D3EA65954148C8F'),
    (3045,     3045,     2,    'Racing Post',   'C3EEB14537C74444'),
    (3046,     3046,     2,    'Racing Post',   'E15E29F0BB367918'),
    (3047,     3047,     2,    'Racing Post',   'B36E0042E827D90C'),
    (3048,     3048,     2,    'Racing Post',   '0'),
    (3049,     3049,     2,    'Racing Post',   '535069476EC629FE'),
    (3050,     3050,     2,    'Racing Post',   '1484E946D4771F14'),
    (3051,     3051,     1,    'Brand Codere',  '1EE7263D86BF29CB'),
    (3052,     3052,     1,    'Brand Codere',  '608696B212CBD912'),
    (3053,     3053,     1,    'Brand Codere',  'EE8AF2FAEC1E1A91'),
    (3054,     3054,     1,    'Brand Codere',  '84209A2A6105BCB8'),
    (3055,     3055,     1,    'Brand Codere',  'BE97BF5E44F9A66B'),
    (3056,     3056,     1,    'Brand Codere',  'C82338AB3FBAA9BC'),
    (3057,     3057,     1,    'Brand Codere',  '9E9DDB8CC1C53243'),
    (3058,     3058,     1,    'Brand Codere',  '94C8E46174736FFA'),
    (3059,     3059,     1,    'Brand Codere',  'DE646E58C53635A5'),
    (3060,     3060,     1,    'Brand Codere',  '83D5D53695820D81'),
    (3061,     3061,     1,    'Brand Codere',  'E9D7078858F07C13'),
    (4000,     4000,     1,    'Brand Codere',  'FC57CB9C7472F012'),
    (10000,    10000,    1,    'Brand Codere',  'B2D368316159D66C'),
    (10001,    10001,    1,    'Brand Codere',  '7244D94CEB93A564'),
    (10002,    10002,    1,    'Brand Codere',  'A6564AD2EE4FB436'),
    (10003,    10003,    1,    'Brand Codere',  '66863C8D697C35D7'),
    (10004,    10004,    1,    'Brand Codere',  '22840406AAA00369'),
    (10005,    10005,    1,    'Brand Codere',  '82A101E54BAFF2A1'),
    (10007,    10007,    1,    'Brand Codere',  'CE78A21802E3F56C'),
    (10008,    10008,    1,    'Brand Codere',  '820FC4D34A1E394B'),
    (10009,    10009,    1,    'Brand Codere',  '82D2B4CEBA4CF166'),
    (10010,    10010,    1,    'Brand Codere',  'EFC30DF3B3393702'),
    (10011,    10011,    1,    'Brand Codere',  '7BF08B3E81780439'),
    (10012,    10012,    1,    'Brand Codere',  'DBFD81DE097CC2EA'),
    (10013,    10013,    1,    'Brand Codere',  '57B08D138854919E'),
    (10014,    10014,    1,    'Brand Codere',  '07FF839F2F5F4B7E'),
    (10016,    10016,    1,    'Brand Codere',  '6B675E506B109F97'),
    (10018,    10018,    1,    'Brand Codere',  '7F37CD0AB7C0F8B4'),
    (10019,    10019,    1,    'Brand Codere',  'BB3FDA7DCB94F3CA'),
    (10020,    10020,    1,    'Brand Codere',  '58E15F144F65E459'),
    (10021,    10021,    1,    'Brand Codere',  'FC2216B7947B7379'),
    (10022,    10022,    1,    'Brand Codere',  '4CAFF343FBB1A259'),
    (10023,    10023,    1,    'Brand Codere',  '786560F18D75DDC6'),
    (10024,    10024,    1,    'Brand Codere',  'B0E7C15A09E55EBB'),
    (10025,    10025,    1,    'Brand Codere',  '6C8C417F1460A847'),
    (10026,    10026,    1,    'Brand Codere',  'DC0CEF0DFBFFFCC6'),
    (10027,    10027,    1,    'Brand Codere',  'E0C3BF39AA76B610'),
    (10028,    10028,    1,    'Brand Codere',  '18DF9029E27AA37F'),
    (10030,    10030,    1,    'Brand Codere',  'A1AB6AA439384F92'),
    (10031,    10031,    1,    'Brand Codere',  '69BA952A80844972'),
    (10033,    10033,    1,    'Brand Codere',  'E5BBD5B5210F9E5B'),
    (10034,    10034,    1,    'Brand Codere',  'B9ECD3A4EC5D8D0C'),
    (10035,    10035,    1,    'Brand Codere',  '1131EC018A8676A7'),
    (10036,    10036,    1,    'Brand Codere',  'E502ABDF13A7DD36'),
    (10044,    10044,    1,    'Brand Codere',  '4E694033B53BAA38'),
    (47000003, 47000003, 1,    'Brand Codere',  'AAB4EB31F98C7E8B'),
    (47000005, 47000005, 1,    'Brand Codere',  'E2DDF265FF4F7F19'),
    (47000015, 47000015, 1,    'Brand Codere',  'B35C486D1BD09C73'),
    (47000017, 47000017, 1,    'Brand Codere',  '8BE902F6E4650F0C'),
    (47000018, 47000018, 1,    'Brand Codere',  '5D2A029D8BD50860'),
    (47000020, 47000020, 1,    'Brand Codere',  '5A0FC89830B95E6B'),
    (47000021, 47000021, 1,    'Brand Codere',  '44FFD1363930B363'),
    (47000024, 47000024, 1,    'Brand Codere',  'EA183FC6ECA6E1FD'),
    (47000026, 47000026, 1,    'Brand Codere',  'E6BB5F7D7F384E67'),
    (47000028, 47000028, 1,    'Brand Codere',  '3A45427E7123DFA7'),
    (47000031, 47000031, 1,    'Brand Codere',  '9108F8AFAD6DD34A'),
    (47000032, 47000032, 1,    'Brand Codere',  '0FFA1E6F40A82654'),
    (47000034, 47000034, 1,    'Brand Codere',  'EBC838C83B2CCF87'),
    (47000035, 47000035, 1,    'Brand Codere',  'C9E3D67E12E2B0E1'),
    (47000036, 47000036, 1,    'Brand Codere',  '9FA17665EE779205'),
    (47000037, 47000037, 1,    'Brand Codere',  '796011320A650228'),
    (47000038, 47000038, 1,    'Brand Codere',  '7324304AB32313D4'),
    (47000040, 47000040, 1,    'Brand Codere',  '447D78331F8CB807'),
    (47000041, 47000041, 1,    'Brand Codere',  'EE739593BE8B6A65'),
    (47000042, 47000042, 1,    'Brand Codere',  'B09BB767722A1351'),
    (47000043, 47000043, 1,    'Brand Codere',  'C69CBA5DF9376394'),
    (47000044, 47000044, 1,    'Brand Codere',  '64A63B403902254E'),
    (47000045, 47000045, 1,    'Brand Codere',  '0EA3C263FD58FC3E'),
    (47000046, 47000046, 1,    'Brand Codere',  'A8B7677831D49421'),
    (47000047, 47000047, 1,    'Brand Codere',  '26CDA621AB7D22AB'),
    (47000050, 47000050, 1,    'Brand Codere',  'A9AD1558246DD1B2'),
    (47000052, 47000052, 1,    'Brand Codere',  '3D61D18051DAB152'),
    (47000053, 47000053, 1,    'Brand Codere',  '47C17E5A35D6C801'),
    (47000055, 47000055, 1,    'Brand Codere',  'BFC50297EC34F69B'),
    (47000056, 47000056, 1,    'Brand Codere',  '850E83DEA0225958'),
    (47000058, 47000058, 1,    'Brand Codere',  'B912188C73E9D6CA'),
    (47000059, 47000059, 1,    'Brand Codere',  'E7F13074EAA50229'),
    (47000060, 47000060, 1,    'Brand Codere',  '3ED4F2E69D441A77'),
    (47000061, 47000061, 1,    'Brand Codere',  '0871F42C836B792E'),
    (47000063, 47000063, 1,    'Brand Codere',  '70067455B86E8A9D'),
    (47000064, 47000064, 1,    'Brand Codere',  '3D2655C703629AED')
  AS t(custom_id, custom_name, custom_code, custom_description, hash_code)
 
 
"""

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read Table Data

# COMMAND ----------

try:
    log.info(f"START READ DATA FOR {DST_FULL_TABLE_NAME}")
    df_source = spark.sql(query)

    log.info(f"FINISH READ DATA FOR {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"READ DATA FOR {DST_FULL_TABLE_NAME} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create destination table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_source)
    log.info(f"FINISH CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
    log.info(f"TABLE: {DST_FULL_TABLE_NAME} HAS BEEN OR ALREDY EXIST") 
except Exception as ex:
    log.error(f"CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write destination table

# COMMAND ----------

try:
    log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")

    df_source.write \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(DST_FULL_TABLE_NAME)

    log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex       

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 2: Verificar disponibilidad de tablas fuente (día 0)

# COMMAND ----------

tables_exist = all([
    spark.catalog.tableExists(table)
    for table in BGT_TICKET_TABLES
])

if not tables_exist:
    missing = [t for t in BGT_TICKET_TABLES if not spark.catalog.tableExists(t)]
    log.warning(f"Source ticket tables not found — skipping dynamic extraction (day 0 scenario). Missing: {missing}")
    log.info("## PROCESS COMPLETED (STATIC ONLY) - CUSTOM_MAPPING ##")
    log.close()
    dbutils.notebook.exit("Day 0: source tables not available yet. Static data loaded successfully.")

log.info("All source ticket tables found — proceeding with dynamic extraction")

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 3: Extraer customs de las tablas BGT de tickets

# COMMAND ----------

try:
    log.info("START - Extracting customs from BGT ticket tables")

    tickets_union_sql = " UNION ALL ".join([
        f"SELECT cod_custom FROM {table} WHERE cod_custom IS NOT NULL"
        for table in BGT_TICKET_TABLES
    ])

    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW customs_from_tickets AS
        SELECT
            CAST(cod_custom AS BIGINT)           AS custom_id,
            CAST(MAX(cod_custom) AS STRING)      AS custom_name
        FROM ({tickets_union_sql}) x
        GROUP BY cod_custom
    """)

    has_tickets = bool(spark.sql("SELECT 1 FROM customs_from_tickets LIMIT 1").take(1))
    log.info(f"Customs extracted from BGT tables: {'SI' if has_tickets else 'NO'}")

except Exception as ex:
    log.error(f"Error extracting customs from BGT tables: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 4: LEFT JOIN con la tabla estática — separar NUEVOS vs EXISTENTES

# COMMAND ----------

try:
    log.info("START - Joining BGT customs with static mapping")

    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW customs_joined AS
        SELECT
            t.custom_id,
            t.custom_name,
            s.custom_id   AS custom_id_dst,
            s.custom_name AS custom_name_dst
        FROM customs_from_tickets t
        LEFT JOIN {DST_FULL_TABLE_NAME} s
            ON t.custom_id = s.custom_id
    """)

    # NUEVOS: customs en tickets que NO están en el estático
    spark.sql("""
        CREATE OR REPLACE TEMPORARY VIEW customs_new AS
        SELECT custom_id, custom_name
        FROM customs_joined
        WHERE custom_id_dst IS NULL
    """)

    # EXISTENTES: customs que ya están y pueden haber cambiado de nombre
    spark.sql("""
        CREATE OR REPLACE TEMPORARY VIEW customs_update AS
        SELECT custom_id, custom_name
        FROM customs_joined
        WHERE custom_id_dst IS NOT NULL
          AND custom_name <> custom_name_dst
    """)

    new_count = spark.sql("SELECT COUNT(*) AS cnt FROM customs_new").collect()[0]["cnt"]
    upd_count = spark.sql("SELECT COUNT(*) AS cnt FROM customs_update").collect()[0]["cnt"]
    log.info(f"New customs to insert: {new_count} | Existing customs with name change: {upd_count}")

except Exception as ex:
    log.error(f"Error joining BGT customs with static mapping: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 5: Insertar customs NUEVOS en la tabla destino

# COMMAND ----------

try:
    if new_count > 0:
        log.info(f"START - Inserting {new_count} new customs into {DST_FULL_TABLE_NAME}")

        spark.sql(f"""
            INSERT INTO {DST_FULL_TABLE_NAME}
                (custom_id, custom_name, custom_code, custom_description, hash_code)
            SELECT
                custom_id,
                custom_name,
                NULL AS custom_code,
                NULL AS custom_description,
                NULL AS hash_code
            FROM customs_new
        """)

        log.info(f"FINISH - {new_count} new customs inserted into {DST_FULL_TABLE_NAME}")
    else:
        log.info("No new customs to insert")

except Exception as ex:
    log.error(f"Error inserting new customs: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 6: Actualizar custom_name de customs EXISTENTES (si cambió)

# COMMAND ----------

try:
    if upd_count > 0:
        log.info(f"START - Updating custom_name for {upd_count} customs in {DST_FULL_TABLE_NAME}")

        spark.sql(f"""
            MERGE INTO {DST_FULL_TABLE_NAME} AS dst
            USING customs_update AS src
                ON dst.custom_id = src.custom_id
            WHEN MATCHED THEN
                UPDATE SET dst.custom_name = src.custom_name
        """)

        log.info(f"FINISH - custom_name updated for {upd_count} customs")
    else:
        log.info("No existing customs with name change to update")

except Exception as ex:
    log.error(f"Error updating existing customs: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 7: Cleanup vistas temporales

# COMMAND ----------

try:
    log.info("Cleaning up temporary views")
    spark.sql("DROP VIEW IF EXISTS customs_from_tickets")
    spark.sql("DROP VIEW IF EXISTS customs_joined")
    spark.sql("DROP VIEW IF EXISTS customs_new")
    spark.sql("DROP VIEW IF EXISTS customs_update")
    log.info("Temporary views cleaned successfully")
except Exception as ex:
    log.warning(f"Error cleaning temporary views: {ex}")

# COMMAND ----------

log.close()
