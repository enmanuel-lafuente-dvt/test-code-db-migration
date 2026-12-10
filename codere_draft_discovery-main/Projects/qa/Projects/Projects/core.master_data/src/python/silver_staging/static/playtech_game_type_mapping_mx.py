# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

import csv
 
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
DST_SCHEMA="playtech" # Esquema de destino
DST_TABLE = "playtech_game_type_mapping_mx"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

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
# MAGIC ##Raw data

# COMMAND ----------

raw_data = """
1,AMFO,MRES,1X2
1,BASK,MRES,1X2
1,BCHS,MRES,1X2
1,BOXI,FRES,1X2
1,BOXI,MREP,1X2 Resultado del Combate
1,DART,MREP,1X2
1,ESPS,MRES,1X2
1,FOOT,MRES,1X2
1,FUTS,MRES,1X2
1,HAND,MRES,1X2
1,HOCK,MRES,1X2
1,ICEH,MRES,1X2
1,MMAF,MREP,1X2 Resultado del Combate
1,RUGL,MRES,1X2
1,RUGU,MRES,1X2
1,SNOO,MREP,1X2
1,WTPL,MRES,1X2
2,BASK,DBLC,Doble Oportunidad
2,ESPS,DBLC,Doble Oportunidad
2,FOOT,DBLC,Doble Oportunidad
2,FUTS,DBLC,Doble Oportunidad
2,HAND,DBLC,Doble Oportunidad
2,HOCK,DBLC,Doble Oportunidad
2,ICEH,DBLC,Doble Oportunidad
2,RUGL,DBLC,Doble Oportunidad
2,RUGU,DBLC,Doble Oportunidad
3,BOXI,FRDB,Ganador (sin empate)
3,DART,DNOP,Ganador (sin empate)
3,ESPS,DNOB,Ganador (sin empate)
3,FOOT,DNOB,Ganador (sin empate)
3,FUTS,DNOB,Ganador (sin empate)
3,HAND,DNOB,Ganador (2way)
3,HOCK,DNOB,Ganador (sin empate)
3,ICEH,DNOB,Ganador (2way)
3,RUGL,DNOB,Ganador (sin empate)
3,RUGU,DNOB,Ganador (sin empate)
3,SNOO,DNOP,Ganador (sin empate)
4,AMFO,HOT3,Hándicap (3way)
4,BASK,HCMR,Hándicap (3way)
4,ESPS,FHMR,Handicap (3way)
4,FOOT,FHMR,Hándicap (3way)
4,FOOT,HCMR,Hándicap (3way
4,FUTS,FHMR,1X2 Handicap
4,ICEH,FHMR,Handicap (3way)
4,RUGL,FHMR,Handicap (3way)
4,RUGU,FHMR,Handicap (3way)
4,SNOO,PHCM,1X2 Handicap
5,ESPS,AHXP,Hándicap (2way)
5,FOOT,AHCP,Hándicap (2way
5,FOOT,FAHC,Hándicap (2way)
5,FOOT,HCA1,Handicap
5,FOOT,HCA2,Handicap
5,HAND,FAHC,Hándicap (2way)
5,ICEH,FAHC,Hándicap (2way)
5,RUGU,FAHC,Hándicap (2way)
5,SNNO,SNHC,Hándicap (2way)
5,SNOO,PAHC,Hándicap (2way)
5,SNOO,SNHC,Hándicap (2way)
5,TABL,FPTP,Hándicap (2way)
6,AMFO,WM15,Margen de Victoria
6,BASK,BW6W,Margen de Victoria (6way)
6,BASK,BWM7,Margen de Victoria (7way)
6,BASK,BWMR,Margen de Victoria
6,FOOT,WIMG,Margen de Victoria
6,HAND,WM11,Margen de Victoria
6,ICEH,WIMG,Margen de Victoria
6,RUGL,RWMA,Margen de Victoria
6,RUGU,RWMA,Margen de Victoria
7,FOOT,ROPL,Primer Equipo en Marcar y 1X2
8,FOOT,FTSC,Primer Equipo en Marcar
12,AMFO,H1RS,1X2 1ª Mitad
12,BASK,H1RS,1X2 1ª Mitad
12,ESPS,H1RS,1X2 1ª Parte
12,FOOT,H1RS,1X2 1ª Mitad
12,FUTS,H1RS,1X2 1ª Mitad
12,HAND,H1RS,1X2 1ª Mitad
12,RUGL,H1RS,1X2 1ª Mitad
12,RUGU,H1RS,1X2 1ª Mitad
13,ESPS,FAHT,Handicap (2way) 1ª Mitad
13,FOOT,AHHT,Handicap Asiatico 1ª Parte
13,FOOT,AHT1,Parte|Handicap
13,FOOT,AHT2,Parte|Handicap
13,FOOT,FAHT,Handicap (2way) 1ª Mitad
13,RUGU,FAHT,Hándicap (2way) 1ª Mitad
14,AMFO,HTFT,Resultado 1ª y 2ª Mitad
14,AUFL,ARHA,Resultado 1ª y 2ª Mitad
14,BASK,HTFT,Resultado 1ª y 2ª Mitad
14,FOOT,HTFT,Resultado 1ª y 2ª Mitad
14,HAND,HTFT,Resultado 1ª y 2ª Mitad
14,RUGL,HTFT,Resultado 1ª y 2ª Mitad
14,RUGU,HTFT,Resultado 1ª y 2ª Mitad
15,AMFO,H2RS,1X2 2ª Mitad
15,BASK,H2RS,Mitad|1X2
15,ESPS,H2RS,1X2 2ª Mitad
15,FOOT,H2RS,1X2 2ª Mitad
15,HAND,H2RS,1X2 2ª Mitad
17,FOOT,MOFW,Método de Victoria
18,BASK,FOUT,Más/Menos Puntos
18,BCHS,HCTG,Más/Menos Goles
18,BOXI,RDOU,Más/Menos Asaltos
18,ESPS,FOUT,Mas/Menos Puntos
18,ESPS,FTPO,Mas/Menos Puntos
18,ESPS,GOUP,Más/Menos Goles
18,ESPS,HCTG,Mas/Menos Goles/Puntos
18,FOOT,HCTG,Más/Menos Goles
18,FUTS,HCTG,Más/Menos Goles
18,HAND,FTPO,Más/Menos Goles
18,HAND,HCTG,Más/Menos Goles
18,HOCK,FTPO,Más/Menos Goles
18,ICEH,FHTG,Más/Menos Goles
18,ICEH,HCTG,Más/Menos Goles
18,MMAF,RDOU,Más/Menos Asaltos
18,RUGU,FOUT,Más/Menos Puntos
18,SNOO,FTPO,Más/Menos Frames
18,TABL,FTPO,Más/Menos Puntos
18,TENN,TTPT,Más/Menos Puntos
18,WTPL,FHTG,Más/Menos Goles
19,FOOT,ALTH,O/U Goles [asiatico]
19,FOOT,ALTL,O/U Goles [asiatico]
19,FOOT,ASOU,Más/Menos Goles Asiático
20,FOOT,EXTG,Nª Total de Goles
21,FOOT,TG12,Nº Exacto de Goles
21,FOOT,TOTG,Nº Exacto de Goles
22,BASK,OUH1,Más/Menos Puntos 1ª Mitad
22,ESPS,F1TP,Mas/Menos Puntos 1ª Mitad
22,FOOT,OUH1,Más/Menos Goles 1ª Mitad
22,FUTS,OUH1,Más/Menos Goles 1ª Mitad
22,HAND,F1TP,Más/Menos Goles 1ª Mitad
22,HAND,OUH1,Más/Menos Goles 1ª Mitad
22,RUGU,OUH1,Más/Menos Puntos 1ª Mitad
23,FOOT,AOH1,Más/Menos Goles Asiático 1ª Parte
24,FOOT,H1TO,Número Exacto de Goles 1ª Mitad
25,AMFO,F2TP,Total Puntos 2ª Mitad
25,BASK,F2TP,Mitad|O/U Puntos
25,BASK,OUH2,Total Puntos 2ª Mitad
25,FOOT,OUH2,Más/Menos Goles 2ª Mitad
25,HAND,F2TP,Total Puntos 2ª Mitad
27,FOOT,H2TO,Número Exacto de Goles 2ª Mitad
29,ESPS,HGTO,Numero Exacto de Goles Equipo
29,FOOT,HGTE,Equipo|Numero Exacto de Goles
29,FOOT,HGTO,Número Total de Goles Equipo
30,ESPS,AGTO,Numero Exacto de Goles Equipo
30,FOOT,AGTE,Equipo|Numero Exacto de Goles
30,FOOT,AGTO,Número Total de Goles Equipo
31,ESPS,BTSC,Marcan Ambos Equipos
31,FOOT,BTSC,Marcan Ambos Equipos
31,FUTS,BTSC,Marcan Ambos Equipos
31,HOCK,BTSC,Marcan Ambos Equipos
31,ICEH,BTSC,Marcan Ambos Equipos
32,FOOT,TSGO,Marca Gol Durante el Partido Equipo
32,FOOT,TSTS,Marca Gol Durante el Partido Equipo
36,FOOT,WNTN,Ganar con Portería a Cero
36,ICEH,WNTN,Ganar con Porteria a Cero
37,DART,CSDT,Resultado Final
37,ESPS,BTOF,Resultado Final
37,ESPS,ECSF,Resultado Final
37,FOOT,CS04,Resultado Final
37,FOOT,CSFT,Resultado Final
37,ICEH,CSFT,Resultado Final
38,BASE,OEOT,Total Carreras Par/Impar
38,ESPS,ODEV,Total Goles/Puntos Par/Impar
38,ESPS,OETP,Total Puntos Par/Impar
38,FOOT,ODEV,Total Goles Par/Impar
38,FUTS,ODEV,Total Goles Par/Impar
38,HAND,ODEV,Total Goles Par/Impar
38,HAND,OEOT,Total Goles Par/Impar
38,HOCK,ODEV,Total Goles Par/Impar
38,ICEH,ODEV,Total Goles Par/Impar
38,ICEH,OEOT,Total Puntos Par/Impar
38,RUGU,ODEV,Total Puntos Par/Impar
38,RUGU,OEOT,Total Puntos Par/Impar
38,TENN,TGOE,Total Juegos Par/Impar
39,BASE,MRTO,1X2 y Más/Menos Carreras
39,FOOT,MROU,1X2 y Más/Menos Goles
39,HAND,MROU,1X2 y Más/Menos Goles
39,ICEH,MROU,1X2 y Más/Menos Goles
40,AMFO,HSHL,Mitad con Más Puntos
40,BASK,HSHL,Mitad con Más Puntos
40,FOOT,HSHL,Mitad con Mas Goles
40,FOOT,HWMG,Mitad con Más Goles
40,HAND,HSHL,Mitad con Más Goles
41,ESPS,H1OE,Total Puntos Par/Impar 1ª Mitad
41,FOOT,H1OE,Total Goles Par/Impar 1ª Mitad
41,HAND,H1OE,Total Goles Par/Impar 1ª Mitad
41,RUGU,H1OE,Total Puntos Par/Impar 1ª Mitad
43,AMFO,OVRT,¿Habrá Prorroga?
43,BASE,OVRT,¿Habra Extra Innings?
43,BASK,OVRT,¿Habrá Prorroga?
43,FOOT,MTGE,¿Habra Prorroga?
43,ICEH,OVRT,¿Habrá Prorroga?
44,FOOT,MGTP,¿Habrá Penalti?
44,FOOT,WTPS,¿Habrá Tanda de Penaltis?
45,FOOT,TWMC,Equipo con Más Córner
46,FOOT,CHF2,Hándicap de Corner
46,FOOT,FCH2,Hándicap de Corner
47,FOOT,FCNT,Primer Córner
47,FOOT,FCNTV,Primer Córner
47,FOOT,TFCN,Primer Córner
49,FOOT,TMC1,Mitad con Más Corners
54,FOOT,CNOU,Más/Menos Corner
55,FOOT,NMCN,Nº Exacto de Corners
56,FOOT,COU1,Más/Menos Corner 1ª Mitad
57,FOOT,CNH1,Franjas Corner 1ª Mitad
59,FOOT,CNOE,Total Corner Par/Impar
60,FOOT,COE1,Total Corner Par/Impar 1ª Mitad
62,FOOT,CCOU,Más/Menos Tarjetas
62,FOOT,TCOU,Más/Menos Tarjetas
64,FOOT,1COU,Más/Menos Tarjetas 1ª Mitad
64,FOOT,1CPO,Más/Menos Tarjetas 1ª Mitad
74,FOOT,FGSC,Primer Goleador
75,FOOT,PSCR,Marca Gol Durante el Partido
76,FOOT,LGSC,Último Goleador
77,FOOT,REDC,¿Habrá Tarjeta Roja?
78,ESPS,IWRS,1X2 Resto Partido (X:Y)
78,FOOT,IWRS,1X2 Resto Partido (X:Y)
78,FUTS,IWRS,1X2 Resto Partido (X:Y)
78,ICEH,IWRS,1X2 Resto Partido (X:Y)
80,ESPS,INTS,Proximo Equipo en Marcar (X:Y)
80,FOOT,INTS,Próximo Equipo en Marcar (X:Y)
80,FUTS,INTS,Próximo Equipo en Marcar (X:Y)
80,HOCK,INTS,Próximo Equipo en Marcar (X:Y)
80,ICEH,INTS,Próximo Equipo en Marcar (X:Y)
82,FOOT,CSHT,Resultado Final 1ª Mitad
88,FOOT,2DBC,Doble Oportunidad 2º Parte
92,TENN,SF60,¿Habrá Set a Cero?
96,CYCL,WNEW,Ganador
96,GREY,WNEW,Ganador (Galgos & Caballos)
96,HORS,WNEW,Ganador (Galgos & Caballos)
96,MTCY,WNEW,Ganador
96,TROT,WINR,Ganador (Galgos & Caballos)
96,TROT,WNEW,Ganador (Galgos & Caballos)
97,AMFO,H2HT,Ganador (2way)
97,AUFL,H2HT,Ganador (2way)
97,BADM,HTOH,Ganador (2way)
97,BASK,MOLI,Ganador (2way)
97,BCHV,H2HT,Ganador (2way)
97,BKS3,H2HT,Ganador
97,BOWL,HTOH,Ganador (2way)
97,BOXI,HTOH,Ganador del Combate
97,BSK3,H2HT,Ganador (2way)
97,CURL,H2HT,Ganador (2way)
97,DART,HTOH,Ganador (2way)
97,ESPS,H2HT,Ganador (2way)
97,ESPS,H2XP,Ganador (2way)
97,FOOT,H2HT,Ganador (2way)
97,HAND,H2HT,Clasificarse
97,ICEH,H2HT,Ganador (2way)
97,MMAF,HTOH,Ganador (2way)
97,OLYM,H2HT,Ganador (2way)
97,PADE,HTOH,Ganador
97,SAIL,H2HT,Ganador (2way)
97,SNOO,HTOH,Ganador (2way)
97,SQUA,HTOH,Ganador (2way)
97,TABL,HTOH,Ganador (2way)
97,TENN,HTOH,Ganador (2way)
97,VOLL,H2HT,Ganador (2way)
98,FOOT,HWTN,Ganar con Portería a Cero Equipo
99,FOOT,AWTN,Ganar con Portería a Cero Equipo
100,FOOT,HRED,¿Habrá Tarjeta Roja - Equipo?
101,FOOT,ARED,¿Habrá Tarjeta Roja - Equipo?
102,FOOT,HTS1,Marca gol durante el partido Equipo 2way
103,FOOT,ATS1,Marca gol durante el partido Equipo 2way
104,FOOT,HCLS,Mantener portería propia a cero goles Equipo
105,FOOT,ACLS,Mantener portería propia a cero goles Equipo
106,FOOT,HSBH,Marcar en ambas partes Equipo
107,FOOT,ASBH,Marcar en ambas partes Equipo
108,FOOT,TSBH,Marcar en ambas partes
109,FOOT,CLSH,Mantener portería propia a cero goles
110,ESPS,IWRH,1X2 Resto 1ª Parte (X:Y)
110,FOOT,IWRH,1X2 Resto 1ª Mitad (X:Y)
110,FOOT,R1TG,1X2 Resto 1ª Mitad (X:Y)
110,FUTS,IWR1,1X2 Resto 1ª Mitad (X:Y)
111,ESPS,INTH,Próximo Equipo en Marcar en la 1ª Mitad (X:Y)
111,FOOT,INTH,Próximo Equipo en Marcar en la 1ª Mitad (X:Y)
112,ESPS,TG1H,Numero Exacto de Goles Equipo 1ª Parte
112,FOOT,TG1H,Número Exacto de Goles Equipo 1ª Mitad
113,ESPS,TG1A,Numero Exacto de Goles Equipo 1ª Parte
113,FOOT,TG1A,Número Exacto de Goles Equipo 1ª Mitad
113,FOOT,XOF2,Número Exacto de Goles Equipo 1ª Mitad
114,FOOT,CSF4,Parte|Resultado Final
115,FOOT,ETRS,1X2 Prorroga
115,ICEH,MRET,1X2 Prorroga
116,FOOT,HCEG,Más/Menos Goles Prorroga
116,FUTS,OTTO,Más/Menos Goles Prorroga
116,HAND,OTTO,Más/Menos Goles (Prórroga)
117,FOOT,ETWR,1X2 Resto Prorroga (X:Y)
117,FUTS,IWRV,1X2 Resto Prorroga (X:Y)
118,FOOT,ETNT,Próximo Equipo en Marcar en la prorroga (X:Y)
119,FOOT,AHCE,Hándicap (2way) Prórroga
120,TENN,TBIM,Tiebreak en el Partido
121,TENN,DRMR,Ganador Set 1 & Partido
121,TENN,STMA,Ganador Set 1 y Partido
121,VOLL,STMA,Resultado 1er Set y Partido
122,FOOT,ETNP,Próximo Goleador (X:Y) Prórroga
123,FOOT,EXHT,Hándicap (2way) 1ª Mitad Prórroga
126,FOOT,E1RS,1X2 Prorroga 1ª Mitad
127,FOOT,E1OU,Más/Menos Goles 1ª Mitad Prorroga
128,FOOT,PNWN,Ganar en Penalties
128,ICEH,PNWN,1X2 Penalties
130,FOOT,INGT,Tiempo del Siguiente Gol (Intervalos)
131,FOOT,CNHT,Nº Exacto de Corners Equipo
131,FOOT,CNHT,Total Corner Equipo
132,FOOT,CNAT,Nº Exacto de Corners Equipo
132,FOOT,CNAT,Total Corner Equipo
133,FOOT,FXC2,Más/menos Córner Equipo
134,FOOT,FYC2,Más/menos Córner Equipo
135,FOOT,CN1H,Nº Exacto de Corners Equipo 1ª Mitad
135,FOOT,CN1H,Total Corner 1ª Mitad Equipo
136,FOOT,CN1A,Nº Exacto de Corners Equipo 2ª Mitad
136,FOOT,CN1A,Total Corner 1ª Mitad Equipo
137,FOOT,FXH2,Más/Menos Corner 1ª Mitad Equipo
138,FOOT,FYH2,Más/Menos Corner 1ª Mitad Equipo
139,FOOT,B1X2,Equipo con más Tarjetas
139,FOOT,TWMB,Equipo con más Tarjetas
144,FOOT,INXP,Próximo Goleador (X:Y)
145,AMFO,QUAL,Clasificarse
145,BASE,QUAL,Clasificarse
145,BASK,QUAL,Clasificarse
145,BCHV,QUAL,Clasificarse
145,CYCL,QUAL,Clasificarse
145,DART,QUAL,Clasificarse
145,ESPS,QUAL,Clasificarse
145,FOOT,QUAL,Clasificarse
145,FUTS,QUAL,Clasificarse
145,GOLF,QUAL,Clasificarse
145,GREY,QUAL,Clasificarse
145,HAND,QUAL,Clasificarse
145,HORS,QUAL,Clasificarse
145,ICEH,QUAL,Clasificarse
145,MOTO,QUAL,Clasificarse
145,MUSI,QUAL,Clasificarse
145,RUGU,QUAL,Clasificarse
145,SNOO,QUAL,Clasificarse
145,TABL,QUAL,Clasificarse
145,TENN,QUAL,Clasificarse
145,VOLL,QUAL,Clasificarse
147,PADE,GHCS,Set|Handicap [juegos]
147,TENN,GHCS,Hándicap (Juegos) Set X
148,BASE,F5IR,1X2 y Más/Menos Carreras (1as 5 entradas)
149,FOOT,HATR,Hat-trick
150,FOOT,LTSC,Ultimo Equipo en Marcar
150,ICEH,LTSC,Ultimo Equipo en Marcar
151,FOOT,WIBH,Ganar Ambas Partes
152,FOOT,WIEH,Gana al Menos una Parte
153,FOOT,CS04,Resultado Final
153,FOOT,CSH2,Resultado Final 2ª Mitad
153,FOOT,CSS4,Parte|Resultado Final
153,FOOT,WIEH,Resultado Final 2ª Mitad
154,ESPS,1DNB,Ganador (2way) 1ª Parte
154,FOOT,1DNB,Ganador (2way) 1ª Mitad
154,HAND,T1DN,1ª Mitad - Ganador (Sin Empate)
154,RUGL,1DNB,Ganador (2way) 1ª Mitad
154,RUGU,1DNB,Ganador (2way) 1ª Mitad
155,BASK,FHH1,Hándicap (3way) 1ª Mitad
155,ESPS,FHH1,Handicap (3way) 1ª Parte
155,FOOT,FHH1,Hándicap (3way) 1ª Mitad
155,FOOT,HCH1,Hándicap (3way) 1ª Mitad
155,RUGL,FHH1,Handicap (3way) 1ª Mitad
155,RUGU,FHH1,Handicap (3way) 1ª Mitad
158,AMFO,H2HT,Ganador (2way)
158,BASE,HHTT,Ganador (2way)
158,BASK,H2HT,Ganador (2way)
158,ICEH,H2HT,Ganador (2way)
159,AMFO,FHOT,Hándicap (2way)
159,AMFO,HCOT,Hándicap (2way)
159,BASK,FAHC,Hándicap (2way)
159,BASK,FHOT,Hándicap (2way)
159,ESPS,FAHC,Hándicap (2way)
159,ESPS,FHOT,Handicap (2way)
159,FUTS,FAHC,Hándicap (2way)
159,HAND,FAHC,Hándicap (2way)
159,ICEH,FHOT,Hándicap (2way)
159,RUGL,FAHC,Hándicap (2way)
159,RUGU,FAHC,Hándicap (2way)
160,AMFO,FOHP,Más/Menos Puntos Equipo
160,AMFO,OUHP,Más/Menos Puntos Equipo
160,ESPS,OUHG,Mas/Menos Goles/Puntos Equipo
160,ESPS,TPHO,Mas/Menos Puntos Equipo
160,FOOT,OUHG,Más/Menos Goles Equipo
160,HAND,OUHG,Más/Menos Goles Equipo
160,ICEH,OUOH,Más/Menos Goles Equipo
160,TENN,OUG1,Más/Menos Juegos Jugador
160,VOLL,FOHP,Más/Menos Puntos Equipo
161,AMFO,FOAP,Más/Menos Puntos Equipo
161,AMFO,OUAP,Más/Menos Puntos Equipo
161,ESPS,OUAG,Mas/Menos Goles/Puntos Equipo
161,ESPS,TPAO,Mas/Menos Puntos Equipo
161,FOOT,OUAG,Más/Menos Goles Equipo
161,HAND,OUAG,Más/Menos Goles Equipo
161,ICEH,OUOA,Más/Menos Goles Equipo
161,TENN,OUG2,Más/Menos Juegos Jugador
161,VOLL,FOAP,Más/Menos Puntos Equipo
162,FOOT,OEHG,Total Goles Par/Impar Equipo
162,ICEH,OEHG,Equipo|Par/Impar [goles]
163,FOOT,OEAG,Total Goles Par/Impar Equipo
163,ICEH,OEAG,Equipo|Par/Impar [goles]
164,AMFO,FAHT,Hándicap (2way) 1ª Mitad
164,BASK,AH2O,Hándicap (2way) 2ª Mitad
164,BASK,FAHT,Hándicap (2way) 1ª Mitad
164,ESPS,FAHT,Handicap (2way) 1ª Parte
164,FAHT,FAHT,Hándicap (2way) 1ª Mitad
164,HAND,FAHT,Hándicap (2way) 1ª Mitad
164,RUGL,FAHT,Handicap (2way) 1ª Mitad
164,RUGU,FAHT,Handicap (2way) 1ª Mitad
166,BASE,OEOT,Total Carreras Par/Impar
166,BASK,OEOT,Total Puntos Par/Impar
166,BASK,OETP,Total Puntos Par/Impar
166,ESPS,OEOT,Total Puntos Par/Impar
166,ICEH,OEOT,Total Goles Par/Impar
167,ICEH,HSPE,Periodo con más goles
168,ICEH,P1CS,Resultado Final Periodo X
169,ICEH,P1OE,Total Goles Par/Impar Periodo X
170,ICEH,T1ML,Ganador Periodo X
171,ICEH,FA1P,Hándicap Periodo X
171,ICEH,FT1H,Hándicap Periodo X
172,ICEH,T1RE,1X2 Periodo X
172,ICEH,T1WN,1X2 Periodo X
173,ICEH,P1DC,Doble Oportunidad Periodo X
174,AMFO,FP1O,Más/Menos Puntos Cuarto X
174,BASE,FP1O,Más/Menos Carreras Entrada X
174,ICEH,FP1O,Más/Menos Goles Periodo X
174,ICEH,P1OU,Periodo|O/U Goles
174,TABL,FP1O,Más/Menos Puntos Juego X
174,TABL,P1OU,Más/Menos Goles Periodo X
175,BASE,F7IR,1X2 y Más/Menos Carreras (1as 7 entradas)
176,ICEH,T2ML,Ganador Periodo X
177,ICEH,T2RE,1X2 Periodo X
177,ICEH,T2WN,1X2 Periodo X
178,ICEH,P2DC,Doble Oportunidad Periodo X
179,AMFO,FP2O,Más/Menos Puntos Cuarto X
179,BASE,FP2O,Más/Menos Carreras Entrada X
179,ICEH,FP2O,Más/Menos Goles Periodo X
179,ICEH,P2OU,Periodo|O/U Goles
179,TABL,FP2O,Más/Menos Puntos Juego X
179,TABL,P2OU,Más/Menos Puntos Juego X
180,ICEH,T3ML,Ganador Periodo X
181,ICEH,T3RE,1X2 Periodo X
181,ICEH,T3WN,1X2 Periodo X
182,ICEH,P3DC,Doble Oportunidad Periodo X
183,AMFO,FP3O,Más/Menos Puntos Cuarto X
183,BASE,FP3O,Más/Menos Carreras Entrada X
183,ICEH,FP3O,Más/Menos Goles Periodo X
183,ICEH,P3OU,Periodo|O/U Goles
183,TABL,FP3O,Más/Menos Puntos Juego X
184,AMFO,MREO,Ganador (2way)
184,BASE,HHTT,Ganador (2way)
184,BASK,H2HT,Ganador (2way)
184,ICEH,H2HT,Ganador (2way)
185,ICEH,PULI,Hándicap (2way)
186,ESPS,HNOB,Ganador Sin Equipo Local
187,ESPS,ANOB,Ganador Sin Equipo Visitante
192,FOOT,SC04,Resultado Final
192,ICEH,CSFO,Resultado Final
193,AMFO,AH2O,Hándicap (2way) 2ª Mitad
193,AMFO,FAH2,Hándicap (2way) 2ª Mitad
193,BASK,2ACH,Mitad|Handicap
193,BASK,ACH,Mitad|Handicap
193,ESPS,AH2O,Handicap (2way) 2ª Mitad
193,FOOT,2AC1,Parte|Handicap
193,FOOT,2AC2,Parte|Handicap
193,FOOT,2ACH,Handicap (2way) 2ª Mitad
195,DART,TSMF,Más/Menos Juegos
195,PADE,FTGO,O/U Juegos
195,TENN,FTGO,Más/Menos Juegos
197,TENN,TGOE,Total Juegos Par/Impar
198,TENN,NMST,Total Sets (mejor de 3)
199,BADM,FTGO,Más/Menos Juegos
199,DART,TSIM,Más/Menos Sets
199,PADE,TSMF,O/U Sets
199,TABL,TGOU,Más/Menos Juegos
199,TENN,OUTS,Más/Menos Sets
199,VOLL,OUTS,Más/Menos Sets
200,TENN,STTB,Tiebreak en el Set X
201,PADE,TGHC,Handicap [juegos]
201,TENN,MGHC,Hándicap (Juegos)
201,TENN,TGHM,Hándicap (Juegos)
203,TENN,BTOF,Resultado Final (mejor de 3)
203,TENN,DSBT,Resultado Final (mejor de 3)
204,DART,MSHD,Hándicap (Sets)
204,DART,MSSF,Hándicap (Sets)
204,TABL,TMSH,Handicap [juegos]
204,TENN,MSSF,Hándicap (Sets)
204,TENN,MSSH,Hándicap (Sets)
204,VOLL,MSSH,Hándicap (Sets)
204,VOLL,MSST,Hándicap (Sets)
205,TENN,WS1W,Ganador Set 1 y Partido
207,TENN,STSC,Resultado Final Set X
209,BADM,OEPS,Total Puntos Par/Impar 1ª Set
209,VOLL,P1OE,Total Puntos Par/Impar Set X
210,TENN,STOU,Más/Menos Juegos Set X
210,VOLL,FP1O,Más/Menos Puntos Set X
211,BCHV,STWT,Ganador Set X
211,TENN,STWN,Ganador Set X
211,VOLL,STWT,Ganador Set X
213,ESPS,TMPW,Ganador Mapa X
216,TENN,STSC,Resultado Final Set X
218,TENN,STOU,Más/Menos Juegos Set X
219,TENN,STWN,Ganador Set X
219,VOLL,STWT,Ganador Set X
227,AMFO,1DNB,Ganador (2way) 1ª Mitad
227,BASK,1DNB,Ganador (2way) 1ª Mitad
228,AMFO,AHHT,Hándicap (2way) 1ª Mitad
228,BASK,AHHT,Hándicap (2way) 1ª Mitad
228,BASK,FAHT,Hándicap (2way) 1ª Mitad
228,RUGL,FAHT,Hándicap (2way) 1ª Mitad
228,RUGU,FAHT,Hándicap (2way) 1ª Mitad
230,AMFO,H1TP,Más/Menos Puntos 1ª Mitad
230,AMFO,OUH1,Más/Menos Puntos 1ª Mitad
230,BASK,F1TP,Más/Menos Puntos 1ª Mitad
230,BASK,OUH1,Mas/Menos Puntos 1ª Mitad
230,RUGL,F1TP,Más/Menos Puntos 1ª Mitad
230,RUGL,OUH1,Mas/Menos Puntos 1ª Mitad
230,RUGU,F1TP,Más/Menos Puntos 1ª Mitad
230,RUGU,OUH1,Mas/Menos Puntos 1ª Mitad
232,AMFO,H1OE,Total Puntos Par/Impar 1ª Mitad
232,BASK,H1OE,Total Puntos Par/Impar 1ª Mitad
232,RUGL,H1OE,Total Puntos Par/Impar 1ª Mitad
232,RUGU,H1OE,Total Puntos Par/Impar 1ª Mitad
235,TABL,PAH1,Hándicap (2way) Juego X
236,BASK,HCP1,Hándicap (2way) Cuarto X
237,AMFO,T1DN,Ganador (2way) Cuarto X
237,AMFO,T1ML,Ganador (2way) Cuarto X
237,BASK,T1DN,Ganador (2way) Cuarto X
237,BASK,T1ML,Cuarto|Ganador
237,BASK,T1ML,Ganador (2way) Cuarto X
237,ESPS,T1ML,Cuarto|Ganador
238,AMFO,FA1P,Hándicap (2way) Cuarto X
238,AMFO,T1HC,Hándicap (2way) Cuarto X
238,BASK,FA1P,Hándicap (2way) Cuarto X
238,BASK,T1HC,Hándicap (2way) Cuarto X
239,AMFO,T1RE,1X2 Cuarto X
239,BASK,T1WN,Cuarto|1X2
239,ESPS,T1WN,1X2 Cuarto X
240,AMFO,FP1O,Más/Menos Puntos Cuarto X
240,AMFO,P1OU,Más/Menos Puntos Cuarto X
240,BASK,FP1O,Más/Menos Puntos Cuarto X
240,BASK,P1OU,Más/Menos Puntos Cuarto X
242,AMFO,P1OE,Total Puntos Par/Impar Cuarto X
242,BASK,P1OE,Total Puntos Par/Impar Cuarto X
244,AMFO,T2DN,Ganador (2way) Cuarto X
244,AMFO,T2ML,Ganador (2way) Cuarto X
244,BASK,T2DN,Ganador (2way) Cuarto X
244,BASK,T2ML,Cuarto|Ganador
244,BASK,T2ML,Ganador (2way) Cuarto X
244,ESPS,T2ML,Cuarto|Ganador
245,AMFO,FA2P,Hándicap (2way) Cuarto X
245,AMFO,T2HC,Hándicap (2way) Cuarto X
245,BASK,FA2P,Hándicap (2way) Cuarto X
245,BASK,T2HC,Hándicap (2way) Cuarto X
245,TABL,PAH2,Hándicap (2way) Juego X
246,AMFO,FP2O,Más/Menos Puntos Cuarto X
246,AMFO,P2OU,Más/Menos Puntos Cuarto X
246,BASK,FP2O,Más/Menos Puntos Cuarto X
246,BASK,P2OU,Más/Menos Puntos Cuarto X
247,AMFO,T3DN,Ganador (2way) Cuarto X
247,AMFO,T3ML,Ganador (2way) Cuarto X
247,BASK,T3DN,Ganador (2way) Cuarto X
247,BASK,T3ML,Cuarto|Ganador
247,BASK,T3ML,Ganador (2way) Cuarto X
247,ESPS,T3ML,Cuarto|Ganador
248,AMFO,FA3P,Hándicap (2way) Cuarto X
248,AMFO,T3HC,Hándicap (2way) Cuarto X
248,BASK,FA3P,Hándicap (2way) Cuarto X
248,BASK,T3HC,Hándicap (2way) Cuarto X
248,TABL,PAH3,Hándicap (2way) Juego X
249,AMFO,FP3O,Más/Menos Puntos Cuarto X
249,AMFO,P3OU,Más/Menos Puntos Cuarto X
249,BASK,FP3O,Más/Menos Puntos Cuarto X
249,BASK,P3OU,Más/Menos Puntos Cuarto X
250,AMFO,T4DN,Ganador (2way) Cuarto X
250,AMFO,T4ML,Ganador (2way) Cuarto X
250,BASK,T4DN,Ganador (2way) Cuarto X
250,BASK,T4ML,Ganador (2way) Cuarto X
251,AMFO,FA4P,Hándicap (2way) Cuarto X
251,AMFO,T4HC,Hándicap (2way) Cuarto X
251,BASK,AH4P,Hándicap (2way) Cuarto X
251,BASK,FA4P,Hándicap (2way) Cuarto X
251,BASK,T4HC,Hándicap (2way) Cuarto X
251,ESPS,FA4P,Handicap (2way) Cuarto X
251,TABL,PAH4,Hándicap (2way) Juego X
252,AMFO,FP4O,Más/Menos Puntos Cuarto X
252,AMFO,P4OU,Más/Menos Puntos Cuarto X
252,BASE,FP4O,Más/Menos Carreras Entrada X
252,BASK,FP4O,Más/Menos Puntos Cuarto X
252,BASK,P4OU,Más/Menos Puntos Cuarto X
252,ESPS,FP4O,Mas/Menos Puntos Cuarto X
252,TABL,FP4O,Más/Menos Puntos Juego X
253,AMFO,HSQU,Cuarto con más puntos
253,BASK,HSQU,Cuarto con más puntos
258,AUFL,FTSG,Primer Equipo en anotar
258,BASE,FTSG,Primer Equipo en anotar
258,HAND,FTSC,Primer Equipo en anotar
258,RUGU,FTSC,Primer Equipo en anotar
259,AUFL,HCOT,Hándicap (2way)
259,BASE,FHOT,Hándicap (2way)
259,BASK,FAHC,Handicap
259,BASK,HCOT,Hándicap (2way)
259,BCHV,FTPH,Hándicap (2way)
259,ESPS,FAHC,Handicap (2way)
259,FOOT,FAHC,Hándicap (2way)
259,HOCK,FAHC,Hándicap (2way)
259,ICEH,HCOT,Hándicap (2way)
259,ICEH,PLMB,Hándicap (2way)
259,RUGL,FAHC,Handicap (2way)
259,RUGU,FAHC,Handicap (2way)
259,TENN,TGHC,Hándicap (2way)
259,VOLL,FTPH,Hándicap (2way)
260,SQUA,NMST,Total Sets (mejor de 3)
260,TABL,NMST,Total Juegos (Nº)
260,TENN,NMST,Total Sets (Nº)
260,TENN,NUOS,Total Sets [Nº]
260,VOLL,NMST,Más/Menos Sets
261,BCHV,TCSS,Total Sets (mejor de 5)
261,PADE,BTOF,Resultado Final [sets] [bo5]
261,SQUA,BTOF,Total Sets (mejor de 5)
261,TABL,BTOF,Total Sets (mejor de 5)
261,TENN,BTOF,Total Sets (mejor de 5)
261,VOLL,TCSS,Total Sets (mejor de 5)
262,DART,NSWP,Ganador Set X
262,TABL,STWN,Ganador Juego X
262,TENN,STWN,Ganador Set X
262,VOLL,STWT,Ganador Set X
263,TENN,SGMW,Ganador Juego X Set X
264,TENN,SGMW,Ganador Juego X Set X
265,TENN,SGMW,Ganador Juego X Set X
266,TENN,SGMW,Ganador Juego X Set X
267,TENN,SGMW,Ganador Juego X Set X
270,TENN,STOE,Total Juegos Par/Impar Set X
277,BASE,RXRT,Carrera X Carreras
277,BASK,R20P,Carrera X Puntos
277,BASK,RNXT,Carrera X Puntos
277,HAND,RXGT,Carrera X Goles
278,BASK,T1DN,Ganador (2way) Cuarto X
278,ICEH,T1DN,Ganador (2way) Periodo X
279,BASK,T2DN,Ganador (2way) Cuarto X
279,ICEH,T2DN,Ganador (2way) Periodo X
280,BASK,T3DN,Ganador (2way) Cuarto X
280,ESPS,T3DN,Ganador (2way) Cuarto X
280,ICEH,T3DN,Ganador (2way) Periodo X
281,ESPS,T4DN,Ganador (2way) Cuarto X
284,DART,STSC,Resultado Final
284,FOOT,CSFI,Resultado Final
284,SNOO,BTOF,Resultado Final
284,SNOO,SNCS,Resultado Final
285,AMFO,P2OE,Total Puntos Par/Impar Cuarto X
285,BASK,P2OE,Total Puntos Par/Impar Cuarto X
286,AMFO,P3OE,Total Puntos Par/Impar Cuarto X
286,BASK,P3OE,Total Puntos Par/Impar Cuarto X
287,AMFO,P4OE,Total Puntos Par/Impar Cuarto X
287,BASK,P4OE,Total Puntos Par/Impar Cuarto X
287,ESPS,P4OE,Total Puntos Par/Impar Cuarto X
288,BASE,INWN,Ganador Entrada X
289,ICEH,CSFI,Resultado Final
291,BASE,5IWD,Ganador (1as 5 Entradas)
292,TABL,R1PP,Carrera X Puntos Juego X
292,VOLL,RXP1,Carrera X Puntos Set X
293,TABL,R2PP,Carrera X Puntos Juego X
293,VOLL,RXP2,Carrera X Puntos Set X
294,TABL,R3PP,Carrera X Puntos Juego X
294,VOLL,RXP3,Carrera X Puntos Set X
295,TABL,R4PP,Carrera X Puntos Juego X
295,VOLL,RXP4,Carrera X Puntos Set X
296,TABL,R5PP,Carrera X Puntos Juego X
296,VOLL,RXP5,Carrera X Puntos Set X
299,BASK,P2OE,Total Puntos Par/Impar Cuarto X
299,ICEH,P2OE,Total Goles Par/Impar Periodo X
300,BASK,P3OE,Total Puntos Par/Impar Cuarto X
300,ICEH,P3OE,Total Puntos Par/Impar Periodo X
303,40,OUTR,Outright
303,AMFO,OUTR,Outright
303,ATHL,OUTR,Outright
303,AUFL,OUTR,Outright
303,BADM,OUTR,Outright
303,BASE,OUTR,Outright
303,BASK,OUTR,Outright
303,BASK3,OUTR,Outright
303,BCHS,OUTR,Outright
303,BCHV,OUTR,Outright
303,BKS3,OUTR,Outright
303,BOXI,OUTR,Outright
303,BSK3,OUTR,Outright
303,CURL,OUTR,Outright
303,CYCL,OUTR,Outright
303,CYCL,STWI,Outright
303,DART,OUTR,Outright
303,ESPS,OUTR,Outright
303,FOOT,OUTR,Outright
303,FUTS,OUTR,Outright
303,GOLF,OUTR,Outright
303,GREY,OUTR,Outright
303,HAND,OUTR,Outright
303,HOCK,OUTR,Outright
303,HORS,OUTR,Outright
303,ICEH,OUTR,Outright
303,MOTO,OUTR,Outright
303,MUSI,OUTR,Outright
303,OLYM,OUTR,Outright
303,PADE,OUTR,Outright
303,POLI,OUTR,Outright
303,RUGL,OUTR,Outright
303,RUGU,OUTR,Outright
303,SAIL,OUTR,Outright
303,SNOO,OUTR,Outright
303,SPEC,OUTR,Outright
303,SQUA,OUTR,Outright
303,SWIM,OUTR,Outright
303,TABL,OUTR,Outright
303,TENN,OUTR,Outright
303,TVEN,OUTR,Outright
303,VOLL,OUTR,Outright
303,WTPL,OUTR,Outright
304,CYCL,ST3R,Podio
304,CYCL,ST3T,Podio
304,MOTO,PPFI,Podio
308,TABL,FP6O,Carrera X Puntos Juego X
309,TABL,FP7O,Carrera X Puntos Juego X
313,CYCL,STTW,Ganador ("ruedas")
313,CYCL,STWI,Ganador ("ruedas")
313,MOTO,RAWI,Ganador ("ruedas")
314,GOLF,3BAL,3 Bolas Jugador
317,BASE,FTPO,Más/Menos Carreras
317,ICEH,OUTG,Más/Menos Goles
318,ICEH,IWR1,1X2 Resto Xº Periodo (X:Y)
321,BASK,1DBC,Doble Oportunidad 1ª Mitad
321,ESPS,1DBC,Doble Oportunidad 1ª Parte
321,FOOT,1DBC,Doble Oportunidad 1ª Mitad
321,HAND,1DBC,Doble Oportunidad 1ª Mitad
321,RUGL,1DBC,Doble Oportunidad 1ª Mitad
321,RUGU,1DBC,Doble Oportunidad 1ª Mitad
326,FOOT,GT15,Tiempo del Primero Gol (Intervalos)
328,FOOT,PNAW,¿Habrá Penalti?
336,FOOT,BTS1,Marcan Ambos Equipos 1ª Mitad
351,BASE,1IRS,1X2 1ª Entrada
366,PADE,STSC,Set|Resultado Final
366,TENN,STSC,Resultado Final Set X
372,BASE,FP6O,Más/Menos Carreras Entrada X
372,BASE,FP7O,Más/Menos Carreras Entrada X
372,BASE,FP8O,Más/Menos Carreras Entrada X
374,FOOT,FH3C,Hándicap de Corner (3way)
377,FOOT,ETCS,Resultado Final en la Prórroga
388,PADE,P1WS,Jugador|Gana al Menos un Set
388,TENN,P1WS,Gana al Menos un set Jugador
389,PADE,P2WS,Jugador|Gana al Menos un Set
389,TENN,P2WS,Gana al Menos un set Jugador
391,BASE,HSIE,Entrada con Mas Anotacion
393,AMFO,FTPO,Más/Menos Puntos
393,AMFO,OUTP,Más/Menos Puntos
393,AMFO,TPOT,Más/Menos Puntos
393,BADM,FOUT,Más/Menos Puntos
393,BASK,FTPO,Más/Menos Puntos
393,BASK,OUTP,Más/Menos Puntos
393,BASK,TPOT,Más/Menos Puntos
393,BCHV,FOUT,Más/Menos Puntos
393,MMAF,FOUT,Más/Menos Total de Asaltos
393,PADE,FOUT,O/U Puntos
393,RUGL,FOUT,Mas/Menos Puntos
393,RUGL,OUTP,Más/Menos Puntos
393,RUGU,FOUT,Mas/Menos Puntos
393,RUGU,OUTP,Más/Menos Puntos
393,SQUA,FOUT,Mas/Menos Puntos
393,TABL,FTPO,Más/Menos Puntos
393,VOLL,FOUT,Más/Menos Puntos
394,AMFO,TPHO,Más/Menos Puntos Equipo
394,BADM,POUH,Más/Menos Puntos Equipo
394,BASK,OUHP,Más/Menos Puntos Equipo
394,BASK,TPHO,Más/Menos Puntos Equipo
394,ESPS,FOHP,Mas/Menos Puntos Equipo
394,RUGL,FOHP,Mas/Menos Puntos Equipo
394,RUGU,FOHP,Más/Menos Puntos Equipo
394,TABL,FOHP,Más/Menos Puntos Equipo
394,VOLL,OUHP,Totales de Equipo
395,AMFO,TPAO,Más/Menos Puntos Equipo
395,BADM,POUA,Más/Menos Puntos Equipo
395,BASK,OUAP,Más/Menos Puntos Equipo
395,BASK,TPAO,Más/Menos Puntos Equipo
395,ESPS,FOAP,Mas/Menos Puntos Equipo
395,RUGL,FOAP,Mas/Menos Puntos Equipo
395,RUGU,FOAP,Más/Menos Puntos Equipo
395,TABL,FOAP,Más/Menos Puntos Equipo
395,VOLL,OUAP,Totales de Equipo
397,BOXI,ROBE,Apuestas al Round
397,MMAF,ROB3,Asalto a Asalto
397,MMAF,ROB5,Asalto a Asalto
398,BOXI,3RGB,Grupo de Rounds
398,BOXI,RGBE,Grupo de Rounds
399,BOXI,BMOV,Método de la Victoria
399,BOXI,MOFV,Meto de Victoria
399,MMAF,AMOV,Método de la Victoria
399,MMAF,WIMT,Metodo de la Victoria
400,BOXI,BGTD,¿Cuándo se Termina el Combate?
400,MMAF,BGTD,¿Cuándo se Termina el Combate?
401,BOXI,ARGB,Grupo de Rounds Alternativo
405,RUGL,TTFO,Mas/Menos Ensayos
405,RUGU,TTFO,Más/Menos Ensayos
408,RUGL,H1TT,Mas/Menos Ensayos 1ª Mitad
408,RUGU,H1TT,Mas/Menos Ensayos 1ª Mitad
420,SNOO,1FRW,Ganador 1º Frame
445,BASE,IRHM,Más/Menos Carreras Equipo
445,BASE,OUHG,Más/Menos Carreras Equipo
445,BASE,TRHT,Más/Menos Carreras Equipo
446,BASE,IRAM,Más/Menos Carreras Equipo
446,BASE,OUAG,Más/Menos Carreras Equipo
446,BASE,TRAT,Más/Menos Carreras Equipo
448,BOXI,RDOH,Total de Asaltos
453,DART,LGWN,Ganador Leg X
454,BASE,PTRO,Jugador|O/U Carreras
459,SNOO,TFOU,Más/Menos Frames
503,AMFO,NPTO,Próximo Equipo en Anotar (X:Y)
512,DART,180F,Más/Menos 180's
513,DART,M180,Jugador con Más 180's
514,DART,MLSH,Leg Handicap Set X
517,AMFO,FH1H,Más/Menos Puntos Equipo 1ª Mitad
517,AMFO,OUFH,Más/Menos Puntos Equipo 1ª Mitad
517,BASK,1HHT,Mas/Menos Puntos Equipo 1ª Mitad
517,BASK,H1HP,Mas/Menos Puntos Equipo 1ª Mitad
517,RUGL,FH1H,Mas/Menos Puntos Equipo 1ª Mitad
517,RUGU,FH1H,Mas/Menos Puntos Equipo 1ª Mitad
518,AMFO,FH1A,Más/Menos Puntos Equipo 1ª Mitad
518,BASK,1HAT,Mas/Menos Puntos Equipo 1ª Mitad
518,BASK,H1AP,Mas/Menos Puntos Equipo 1ª Mitad
518,RUGL,FH1A,Mas/Menos Puntos Equipo 1ª Mitad
518,RUGU,FH1A,Mas/Menos Puntos Equipo 1ª Mitad
534,BASK,HTOT,Resultado 1ª y 2ª Mitad
572,GOLF,2BAL,2 Bolas Jugador
602,MOTO,PTTF,Terminar en los puntos
607,MOTO,PLFL,Vuelta más rapida
609,MOTO,CONW,Equipo ganador de la carrera
610,MOTO,POLE,Pole Position
611,MOTO,FLLD,Lider tras la primera vuelta
641,FOOT,TLTC,Campeón
653,SNOO,FMWN,Ganador Frame X
657,BASK,O2HO,Más/Menos Puntos 2ª Mitad
657,BASK,OU2E,Más/Menos Puntos 2ª Mitad
667,ESPS,T2WN,1X2 Cuarto X
668,ESPS,T3WN,1X2 Cuarto X
669,ESPS,T4WN,1X2 Cuarto X
684,FOOT,WIFB,Gana por Remontada
687,FOOT,RPMR,1X2 Después de X Minutos
712,DART,TLEG,Más/Menos Rondas
726,FOOT,HCOU,Equipo|O/U Tarjetas
727,FOOT,ACOU,Equipo|O/U Tarjetas
759,AMFO,OE2E,Total Puntos Par/Impar 2ª Mitad
759,BASK,H2OE,Total Puntos Par/Impar 2ª Mitad
759,BASK,OE2E,Total Puntos Par/Impar 2ª Mitad
762,BASK,2DNB,Ganador 2ª Mitad
763,BASK,FH2H,Más/Menos Puntos Equipo 2ª Mitad
764,BASK,FH2A,Más/Menos Puntos Equipo 2ª Mitad
765,VOLL,P1OE,Total Puntos Par/Impar 1ª Set
770,BASK,HTOE,Equipo Local Par/Impar
770,TABL,HTOE,Total Puntos Par/Impar Equipo
771,BASK,ATOE,Equipo Viaitante Par/Impar
771,TABL,ATOE,Total Puntos Par/Impar Equipo
772,AMFO,OEOT,Total Puntos Par/Impar
772,AMFO,OETP,Total Puntos Par/Impar
772,BADM,OETP,Total Puntos Par/Impar
772,BASK,OETP,Total Puntos Par/Impar
772,RUGL,ODEV,Total Puntos Par/Impar
772,RUGU,ODEV,Total Puntos Par/Impar
772,TABL,OETP,Total Puntos Par/Impar
772,VOLL,OETP,Total Puntos Par/Impar
774,BASK,R1XP,Carrera X Puntos Cuarto X
775,BASK,R2XP,Carrera X Puntos Cuarto X
776,BASK,R3XP,Carrera X Puntos Cuarto X
777,BASK,R4XP,Carrera X Puntos Cuarto X
778,AMFO,T2RE,1X2 Cuarto X
778,BASK,T2WN,Cuarto|1X2
779,AMFO,T3RE,1X2 Cuarto X
779,BASK,T3WN,Cuarto|1X2
780,AMFO,T4RE,1X2 Cuarto X
780,BASK,T4WN,1X2 Cuarto X
781,AMFO,P1HO,Más/Menos Puntos Equipo Cuarto X
781,BASK,P1HO,Más/Menos Puntos Equipo Cuarto X
782,AMFO,P1AO,Más/Menos Puntos Equipo Cuarto X
782,BASK,P1AO,Más/Menos Puntos Equipo Cuarto X
783,AMFO,P2HO,Más/Menos Puntos Equipo Cuarto X
783,BASK,P2HO,Más/Menos Puntos Equipo Cuarto X
784,AMFO,P2AO,Más/Menos Puntos Equipo Cuarto X
784,BASK,P2AO,Más/Menos Puntos Equipo Cuarto X
785,AMFO,P3HO,Más/Menos Puntos Equipo Cuarto X
785,BASK,P3HO,Más/Menos Puntos Equipo Cuarto X
786,AMFO,P3AO,Más/Menos Puntos Equipo Cuarto X
786,BASK,P3AO,Más/Menos Puntos Equipo Cuarto X
787,AMFO,P4HO,Más/Menos Puntos Equipo Cuarto X
787,BASK,P4HO,Más/Menos Puntos Equipo Cuarto X
788,AMFO,P4AO,Más/Menos Puntos Equipo Cuarto X
788,BASK,P4AO,Más/Menos Puntos Equipo Cuarto X
798,ICEH,FT2H,Hándicap Periodo X
799,ICEH,FT3H,Hándicap Periodo X
825,BASE,5FHC,Hándicap (1as 5 Entradas)
825,BASE,5IRL,Handicap (1as 5 Entradas)
828,BASE,5FIW,1X2 (1as 5 Entradas)
828,BASE,5IWD,1X2 (1as 5 Entradas)
828,BASE,5IWL,1X2 (1as 5 Entradas)
829,BASE,5FTO,Más/Menos Carreras (1as 5 Entradas)
829,BASE,5ITR,Más/Menos Carreras (1as 5 Entradas)
829,BASE,F5FT,Más/Menos Carreras (1as 5 Entradas)
829,BASE,FP5O,Más/Menos Carreras (1as 5 Entradas)
830,BASE,7IRL,Hándicap (1as 7 Entradas)
832,BASE,7IWD,Ganador (1as 7 Entradas)
833,BASE,F7IW,1X2 (1as 7 Entradas)
834,BASE,7FTO,Más/Menos Carreras (1as 7 Entradas)
838,BASE,INWN,1X2 Entrada X
862,ESPS,TDNT,Equipo en Destruir la X Torre
870,ESPS,1BLD,Mapa X - Equipo en realizar la 1ª muerte (1st Blood)
870,ESPS,TDFB,Equipo en Realizar la 1ª Muerte (1st blood)
871,ESPS,TSNK,Mapa|Siguiente Equipo en Matar
872,ESPS,TSMK,Mapa|Equipo en Realizar Mas Muertes
874,BASE,HCOT,Hándicap (2way)
874,BASE,RLHB,Hándicap (2way)
875,BASE,5FHC,Hándicap (1as 5 Entradas)
877,TENN,TBCS,Resultado Final Tiebreak Set X
910,AMFO,MREO,1X2
911,AMFO,STRD,Player TD Scorer
911,BASE,STRD,Outright
911,BASK,STRD,Outright
911,BOXI,STRD,Outright
911,CYCL,STRD,Outright
911,ESPS,STRD,Outright
911,FOOT,STRD,Outright
911,FUTS,STRD,Outright
911,GOLF,STRD,Outright
911,HAND,STRD,Outright
911,ICEH,STRD,Outright
911,MMAF,STRD,Outright
911,MOTO,STRD,Outright
911,TENN,STRD,Outright
914,TENN,SGSC,Resultado Final Juego X Set X
940,DART,H18F,Más/Menos 180's Jugador
941,DART,A18F,Más/Menos 180's Jugador
942,DART,OESM,Total Sets Par/Impar
945,DART,SLMW,Ganador del Leg X Set X
946,DART,Y180,Habrá Algún 180 en el Leg X Set X
948,DART,STSC,Resultado Final Set X
958,BASK,FH1H,Más/Menos Puntos Equipo 1ª Mitad
958,BASK,OUFH,Más/Menos Puntos Equipo 1ª Mitad
958,ESPS,OU1H,Mas/Menos Goles Equipo 1ª Parte
958,FOOT,OU1H,Más/Menos Goles Equipo 1ª Mitad
959,BASE,FTPO,Más/Menos Carreras
959,BASE,TPOT,Más/Menos Carreras
960,AMFO,OUFA,Más/Menos Puntos Equipo 1ª Mitad
960,BASK,FH1A,Más/Menos Puntos Equipo 1ª Mitad
960,BASK,OUFA,Más/Menos Puntos Equipo 1ª Mitad
960,ESPS,OU1A,Mas/Menos Goles Equipo 1ª Parte
960,FOOT,OU1A,Más/Menos Goles Equipo 1ª Mitad
978,TENN,GTGD,¿Habrá un 40 iguales en el Juego X del Set X?
979,TENN,SGMW,Ganador Juego X Set X
980,FOOT,HWBH,Gana en Ambas Partes Equipo
981,FOOT,AWBH,Gana en Ambas Partes Equipo
982,FOOT,HWEH,Gana al Menos una Parte Equipo
983,FOOT,AWEH,Gana al Menos una Parte Equipo
984,FOOT,01BH,"Más de 1,5 Goles en Ambas Partes"
984,FOOT,O1BH,"Más de 1,5 Goles en Ambas Partes"
987,FOOT,BTS2,Marcan Ambos Equipos 2ª Mitad
988,BASK,MRBT,1X2 y Marcan Ambos Equipos
988,FOOT,MRBT,1X2 y Marcan Ambos Equipos
989,FOOT,BSOU,Marcan ambos equipos y Más/Menos goles
989,FOOT,BTOV,Marcan Ambos Equipos & O/U Goles
990,FOOT,MRB1,1X2 y Marcan Ambos Equipos 1ª Mitad
991,AMFO,1HWT,1x2 y Más/Menos Puntos 1ª Mitad
991,FOOT,H1RG,1X2 y Más/Menos Goles 1ª Parte
991,FOOT,HTOV,Parte|1X2 & O/U Goles
993,AMFO,FHOU,Hándicap X y Más/Menos Puntos X
993,BASE,FHOU,Hándicap y Más/Menos Carreras
993,BASK,FHOU,Hándicap X y Más/Menos Puntos X
993,BASK,PSFG,Handicap X y Mas/Menos Puntos X
993,ICEH,FHOU,Hándicap X y Más/Menos Goles X
994,AMFO,TFGG,Más/Menos Fieldgoals
995,AMFO,D1BF,O/U Touchdowns
995,AMFO,DO1B,Más/Menos Touchdowns
995,AMFO,TTOT,Mas/Menos Touchdowns
996,AMFO,NPTY,Siguiente Tipo de Anotación (X:Y)
1001,ESPS,TKOU,Más/Menos Muertes Mapa X
1003,ESPS,TTDO,Más/Menos Torres Destruidas
1007,ESPS,TSQK,Equipo en realizar un Quadra Kill
1008,ESPS,TSPK,Equipo en realizar un Penta Kill
1009,ESPS,BTSD,Ambos Equipos matarán un Dragón
1010,ESPS,BTSN,Ambos Equipos matarán un Barón
1011,ESPS,BTDI,Ambos Equipos Destruirán un Inhibidor
1012,ESPS,TDSO,Más/Menos Dragones Muertos
1013,ESPS,TBSO,Más/Menos Barones Muertos
1019,ESPS,MXRH,Hándicap (rondas) Mapa X
1032,FOOT,BSCO,Marcan Ambos Equipos en Ambas Partes (1ª/2ª Parte)
1033,FOOT,FTS1,Primer Equipo en Marcar 1ª Mitad
1059,AMFO,2DNB,Ganador 2ª Mitad
1059,BASK,HH2H,Ganador 2ª Mitad
1059,FOOT,2DNB,Ganador (sin empate) 2ª Mitad
1060,FOOT,FTS2,Primer Equipo en Marcar - 2ª Parte
1061,FOOT,1HCS,1ª Parte - Mantener portería propia a cero goles Equipo
1062,FOOT,1ACS,1ª Parte - Mantener portería propia a cero goles Equipo
1064,FOOT,DBBT,Doble Oportunidad y Marcan Ambos Equipos
1065,FOOT,DCTG,Doble Oportunidad y Más/Menos Goles
1067,FOOT,TNCN,Próximo Córner
1068,FOOT,BSND,Marcan Ambos Equipos (Sin Empate)
1071,FOOT,OTGO,Más/Menos Goles Después de X Minutos
1084,FOOT,OTGO,Más/Menos Goles Después de X Minutos
1086,FOOT,OTGO,Más/Menos Goles Después de X Minutos
1087,TENN,FSW1,Ganador del Primer Juego al Servicio Jugador
1088,TENN,FSW2,Ganador del Primer Juego al Servicio Jugador
1089,TENN,GPSW,Ganador Punto X Juego X Set X
1090,PADE,FSTO,Set|O/U Juegos
1090,TENN,FSTO,Más/Menos Juegos Set X
1182,FOOT,C4H1,Resultado Final
1187,FOOT,PTS2,2 o Más Goles - Jugador X
1188,FOOT,HNGT,Tiempo del Siguiente Gol (Intervalos) Equipo
1189,FOOT,ANGT,Tiempo del Siguiente Gol (Intervalos) Equipo
1192,VOLL,STWT,Ganador Set X
1193,VOLL,STWT,Ganador Set X
1195,RUGL,RTMR,1X2 Ensayos
1195,RUGU,RTMR,1X2 Ensayos
1196,RUGL,RTHC,Handicap (3way) Ensayos
1196,RUGU,RTHC,Handicap (3way) Ensayos
1197,RUGL,RTAH,Handicap (2way) Ensayos
1197,RUGU,RTAH,Handicap (2way) Ensayos
1198,RUGL,RTNB,Ganador (sin empate) Ensayos
1198,RUGU,RTNB,Ganador (sin empate) Ensayos
1199,RUGL,RTDB,Doble Oportunidad Ensayos
1199,RUGU,RTDB,Doble Oportunidad Ensayos
1200,RUGL,HTRY,Mas/Menos Ensayos Equipo
1200,RUGU,HTRY,Mas/Menos Ensayos Equipo
1201,RUGL,ATRY,Mas/Menos Ensayos Equipo
1201,RUGU,ATRY,Mas/Menos Ensayos Equipo
1202,RUGL,RTOE,Total Ensayos Par/Impar 
1202,RUGU,RTOE,Total Ensayos Par/Impar 
1203,RUGL,RT1R,1X2 Ensayos 1ª Mitad
1203,RUGU,RT1R,1X2 Ensayos 1ª Mitad
1204,RUGL,RT1H,Handicap (3way) Ensayos 1ª Mitad
1204,RUGU,RT1H,Handicap (3way) Ensayos 1ª Mitad
1205,RUGL,RT1A,Handicap (2way) Ensayos 1ª Mitad
1205,RUGU,RT1A,Handicap (2way) Ensayos 1ª Mitad
1206,RUGL,RT1N,Ganador (sin empate) Ensayos 1ª Mitad
1206,RUGU,RT1N,Ganador (sin empate) Ensayos 1ª Mitad
1207,RUGL,RT1D,Doble Oportunidad Ensayos 1ª Mitad
1207,RUGU,RT1D,Doble Oportunidad Ensayos 1ª Mitad
1210,RUGL,RT1O,Total Ensayos Par/Impar 1ª Mitad
1210,RUGU,RT1O,Total Ensayos Par/Impar 1ª Mitad
1237,FOOT,BTSB,Marcan Ambos Equipos en Ambas Partes (1ª/2ª Parte)
1249,FOOT,HFET,Resultado 1ª y 2ª Parte en la Prórroga
1250,FOOT,REDE,¿Habrá Tarjeta Roja en la Prórroga?
1257,FOOT,NPNS,¿Se Marcará Gol en el Próximo Penalti?
1259,FOOT,SPOU,Más/Menos Goles Marcados Tanda Penaltis
1263,FOOT,CHB3,Más/Menos Corner (3way)
1285,FOOT,FGTM,Tiempo del 1er Gol
1290,FOOT,HSHH,Equipo|Parte con Mas Goles
1291,FOOT,HSHA,Equipo|Parte con Mas Goles
1292,FOOT,OU2H,Más/Menos Goles Equipo 2ª Mitad
1293,FOOT,OU2A,Más/Menos Goles Equipo 2ª Mitad
1294,FOOT,2HCS,2ª Parte - Mantener porteria propia a cero goles Equipo
1295,FOOT,2ACS,2ª Parte - Mantener porteria propia a cero goles Equipo
1296,FOOT,H2RG,1X2 y Más/Menos Goles 2ª Mitad
1297,FOOT,MRB2,1X2 y Marcan Ambos Equipos 2ª Mitad
1298,FOOT,1DBT,Doble Oportunidad y Marcan Ambos Equipos 1ª Parte
1299,FOOT,2DBT,Doble Oportunidad 2º Parte y Marcan Ambos Equipos
1301,ICEH,WAPH,Equipo|Gana Todos los Periodos
1302,ICEH,WAPA,Equipo|Gana Todos los Periodos
1303,ICEH,BTP1,Marcan Ambos Equipos Periodo
1304,ICEH,BTP2,Marcan Ambos Equipos Periodo
1305,ICEH,BTP3,Marcan Ambos Equipos Periodo
1321,BASK,O3TF,Total Puntos (3way)
1322,SQUA,AH5P,Hándicap (2way) Sets X
1322,TABL,PAH5,Hándicap (2way) Juego X
1322,VOLL,FA5P,Hándicap (2way) Sets X
1325,ICEH,SAPH,Equipo|Marca Todos los Periodos
1326,ICEH,SAPA,Equipo|Marca Todos los Periodos
1330,AMFO,MTOT,1X2 y Mas/Menos Puntos
1330,BASE,MTOT,Ganador y Más/Menos Carreras
1330,BASK,MTOT,Ganador y Más/Menos Puntos
1337,BADM,SSCH,Hándicap (Puntos) Set X
1337,DART,ALHS,Leg Handicap Set X
1338,DART,TLES,Total Legs Set X
1341,DART,T18S,180’s
1365,BASE,3IWD,Ganador (1as 3 Entradas)
1366,BASE,3IRL,Hándicap (1as 3 Entradas)
1367,BASE,3FTO,Más/Menos Carreras (1as 3 Entradas)
1368,BASE,F3IW,1X2 (1as 3 Entradas)
1369,BASE,5IHR,Más/Menos Carreras Equipo (1as 5 Entradas)
1369,BASE,5IHT,Mas/Menos Carreras Equipo (1as 5 Entradas)
1370,BASE,5IAR,Más/Menos Carreras Equipo (1as 5 Entradas)
1370,BASE,5IAT,Mas/Menos Carreras Equipo (1as 5 Entradas)
1374,BASE,O35I,Más/Menos Carreras 3 bandas (1as 5 Entradas)
1383,BASE,I2WN,Ganador Entrada X
1384,BASE,R2IX,Hándicap Entrada X
1388,BASE,7IAR,Más/Menos Carreras Equipo (1as 7 Entradas)
1389,BASE,7IHR,Más/Menos Carreras Equipo (1as 7 Entradas)
1420,BASE,OEHG,Total Carreras Par/Impar Equipo
1421,BASE,OEAG,Total Carreras Par/Impar Equipo
1460,BASE,HHPP,Ganador (2way)
1462,BASE,5IRL,Hándicap (1as 5 Entradas)
1490,BCHV,FA1P,Handicap (Puntos) Set X
1490,SQUA,AH1P,Hándicap (2way) Sets X
1490,TENN,PAH1,Set|Handicap [puntos]
1490,VOLL,FA1P,Hándicap (Puntos) Set X
1491,BADM,FPTP,Hándicap (Puntos)
1491,SQUA,FPTP,Handicap (2way)
1491,TABL,TPHC,Hándicap (2way)
1491,VOLL,TPHC,Hándicap (Puntos)
1495,VOLL,P2OE,Total Juegos Par/Impar Set X
1497,VOLL,P3OE,Total Juegos Par/Impar Set X
1498,BCHV,FP2O,Mas/Menos Puntos Set X
1498,TABL,SPPH,Más/Menos Puntos Juego X
1498,VOLL,FP2O,Más/Menos Puntos Sets X
1505,BCHV,FA2P,Handicap (Puntos) Set X
1505,SQUA,AH2P,Hándicap (2way) Sets X
1505,TABL,FA2P,Hándicap (2way) Sets X
1505,TENN,PAH2,Set|Handicap [puntos]
1505,VOLL,FA2P,Hándicap (Puntos) Set X
1507,BADM,S4FP,Carrera X Puntos Juego X
1507,BADM,S5FP,Carrera X Puntos Juego X
1507,TABL,P1SP,Carrera X Puntos Juego X
1507,TABL,P2SP,Carrera X Puntos Juego X
1507,TABL,P3SP,Carrera X Puntos Juego X
1507,TABL,P4SP,Carrera X Puntos Juego X
1507,TABL,P5SP,Carrera X Puntos Juego X
1507,TABL,P6SP,Carrera X Puntos Juego X
1507,TABL,P7SP,Carrera X Puntos Juego X
1508,BCHV,FA3P,Handicap (Puntos) Set X
1508,SQUA,AH3P,Hándicap (2way) Sets X
1508,TABL,FA3P,Hándicap (2way) Sets X
1508,TENN,PAH3,Set|Handicap [puntos]
1508,VOLL,FA3P,Hándicap (Puntos) Set X
1509,BCHV,FP3O,Mas/Menos Puntos Set X
1509,TABL,FP3O,Hándicap (2way) Sets X
1509,VOLL,FP3O,Más/Menos Puntos Sets X
1511,TABL,FP4O,Hándicap (2way) Sets X
1511,VOLL,FP4O,Más/Menos Puntos Sets X
1512,AMFO,OA1H,Total Puntos Par/Impar Equipo Mitad
1513,AMFO,OH1H,Total Puntos Par/Impar Equipo Mitad
1516,TABL,FP5O,Más/Menos Puntos Juego X
1516,TABL,P3OU,Carrera X Puntos Juego X
1516,TABL,P4OU,Carrera X Puntos Juego X
1516,TABL,P5OU,Carrera X Puntos Juego X
1516,TABL,P6OU,Carrera X Puntos Juego X
1516,TABL,P7OU,Carrera X Puntos Juego X
1516,VOLL,FP5O,Más/Menos Puntos Sets X
1517,VOLL,P4OE,Total Juegos Par/Impar Set X
1519,VOLL,P5OE,Total Juegos Par/Impar Set X
1520,SQUA,AH4P,Hándicap (2way) Sets X
1520,TABL,FA4P,Hándicap (2way) Sets X
1520,TENN,PAH4,Set|Handicap [puntos]
1520,VOLL,FA4P,Hándicap (Puntos) Set X
1524,BADM,PTPH,Hándicap (Puntos)
1561,BCHV,FP1O,Mas/Menos Puntos Set X
1561,TABL,SPPH,Más/Menos Puntos Juego X
1561,VOLL,FP1O,Más/Menos Puntos Sets X
1565,TABL,PAH6,Carrera X Puntos Juego X
1565,TABL,PAH7,Carrera X Puntos Juego X
1566,TABL,R6PP,Carrera X Puntos Juego X
1567,TABL,R7PP,Carrera X Puntos Juego X
1573,BASE,O3OT,Total de Carreras - 3 Opciones
1587,ESPS,TIDO,Más/Menos Inhibidores Destruidos
1588,ESPS,TSKH,Mapa|Handicap|Equipo en Realizar Mas Muertes
1592,ESPS,MPRW,Pistol Round Winner - Mapa X / Round Y
1595,ESPS,TSMF,Más/Menos Puntos
1606,BASK,FHO1,Hándicap y Más/Menos Puntos 1ª Mitad
1630,BASE,PHRR,Total Hits Jugador
1633,TENN,MAOU,Ganador & O/U Juegos
1634,PADE,OUG1,Jugador|O/U Juegos
1635,PADE,OUG2,Jugador|O/U Juegos
1636,PADE,SGMW,Juego|Ganador
1636,TENN,FA2P,Hándicap (2way) Sets X
1636,TENN,SGMW,Ganador Juego X Set X
1636,TENN,SGSC,Resultado Final Juego X Set X
1637,TENN,SGSC,Resultado Final Juego X Set X
1645,BASE,PHRR,Total Hits Jugador
1647,AMFO,PSHA,Hándicap y Más/Menos Puntos 2ª Mitad
1648,AMFO,PSQT,Hándicap y Más/Menos Puntos Cuarto X
1649,AMFO,PSQT,Hándicap y Más/Menos Puntos Cuarto X
1650,AMFO,PSQT,Hándicap y Más/Menos Puntos Cuarto X
1652,FOOT,CSMO,Resultado Final [multiple]
1657,AMFO,NSM6,Próximo Equipo en Anotar y Tipo de Anotación (X:Y)
1667,AMFO,1QWT,1x2 y Más/Menos Puntos 1º Cuarto
1679,ESPS,OE2E,Total Goles Par/Impar 2ª Parte
1680,AMFO,2EDN,Ganador (sin empate) 2ª Mitad
1680,ESPS,HH2H,Ganador 2ª Mitad
1681,AMFO,H2OF,Handicap (2way) 2ª Mitad
1682,AMFO,OU2E,Mas/Menos Puntos 2ª Mitad
1682,ESPS,OU2E,Mas/Menos Puntos 2ª Mitad
1683,AMFO,HDA3,1X2 Mitad X
1683,ESPS,HDA3,1X2 2ª Mitad
1688,FOOT,GSH2,¿Marcaran Gol durante la 2ª Parte?
1691,FOOT,HOFR,Resultado 1ª o Resultado Final
1692,FOOT,H2OE,Total Goles Par/Impar 2ª Parte
1702,TENN,SWTO,Ganador y Más/Menos Juegos Set X
1703,TENN,SGTP,Más/Menos Puntos Juego Set X
1722,FOOT,MOGS,¿Cómo se anotará el siguiente gol?
1728,FOOT,DB2B,Doble Oportunidad y Marcan Ambos Equipos 2º Parte
1729,FOOT,SCST,Primer Goleador y Resultado Final
1732,FOOT,FGAW,Primer Goleador y 1X2
1732,FOOT,WCFG,Primer Goleador y 1X2
1733,FOOT,WCAG,Marca Gol Durante el Partido y 1X2
1735,BASK,TOTP,Total Puntos (Intervalos)
1743,RUGL,MROU,1X2 y Mas/Menos Puntos
1743,RUGU,MROU,1X2 y Mas/Menos Puntos
1755,AMFO,NPTO,Próximo Equipo en Marcar (X:Y)
1756,BASE,WMBA,Margen de Victoria
1761,BASE,FP5O,Mas/Menos Carreras Entrada X
1765,RUGL,HSHL,Mitad con Mas Puntos
1765,RUGU,HSHL,Mitad con Mas Puntos
1766,AMFO,PXRS,Ganador (2way) Cuarto X
1767,BASE,WMIN,Equipo con mas Entradas
1774,ICEH,FA2P,Hándicap Periodo X
1775,ICEH,FA3P,Hándicap Periodo X
1776,ICEH,P1HO,Mas/Menos Goles Equipo Periodo
1777,ICEH,P1AO,Mas/Menos Goles Equipo Periodo
1782,ICEH,OUHO,Más/Menos Goles Equipo
1783,ICEH,OUAO,Más/Menos Goles Equipo
1785,SQUA,SESL,Total Goles Par/Impar Set X
1785,VOLL,SESL,Puntos Extra X Set
1786,BADM,S1FP,Carrera X Puntos Juego X
1786,SQUA,P1SP,Carrera X Puntos Set X
1786,TABL,S1FP,Punto|Ganador
1787,BADM,S2FP,Carrera X Puntos Juego X
1787,SQUA,P2SP,Carrera X Puntos Set X
1787,TABL,S2FP,Punto|Ganador
1788,BADM,S3FP,Carrera X Puntos Juego X
1788,SQUA,P3SP,Carrera X Puntos Set X
1788,TABL,S3FP,Punto|Ganador
1789,SQUA,P4SP,Carrera X Puntos Set X
1789,TABL,S4FP,Punto|Ganador
1790,SQUA,P5SP,Carrera X Puntos Set X
1790,TABL,S5FP,Punto|Ganador
1793,ICEH,INTX,¿Se Marcara el X Penalti de la Tanda?
1802,TABL,S6FP,Punto|Ganador
1803,TABL,S7FP,Punto|Ganador
1812,ESPS,OUH1,Mas/Menos Goles 1ª Parte
1812,FOOT,OUA1,Parte|O/U Goles
1812,FOOT,OUA2,Parte|O/U Goles
1812,FOOT,OUH1,Parte|O/U Goles
1813,FOOT,OU21,Parte|O/U Goles
1813,FOOT,OU22,Parte|O/U Goles
1813,FOOT,OUH2,Más/Menos Goles 2ª Mitad
1820,AMFO,RAXT,Carrera X Puntos
1820,BASK,RAXT,Carrera X Puntos
1820,RUGL,RAXT,Carrera X Puntos
1820,RUGU,RAXT,Carrera X Puntos
1826,ICEH,PXRS,1X2 Periodo X
1828,BADM,STWN,Ganador Set X
1828,BCHV,STWT,Ganador Set X
1828,DART,STWN,Set|Ganador
1828,PADE,STWN,Set|Ganador
1828,SQUA,STWN,Ganador Set X
1828,TABL,STWN,Ganador Juego X
1828,VOLL,STWT,Ganador Set X
1831,BASK,RXP1,Carrera X Puntos Cuarto X (2way)
1832,BASK,RXP2,Carrera X Puntos Cuarto X (2way)
1833,BASK,RXP3,Carrera X Puntos Cuarto X (2way)
1834,BASK,RXP4,Carrera X Puntos Cuarto X (2way)
1836,BASK,OH1Q,Equipo Local  Par/Impar Cuarto X
1837,BASK,OA1Q,Equipo Visitante Par/Impar Cuarto X
1838,BASK,OH2Q,Equipo Local  Par/Impar Cuarto X
1839,BASK,OA2Q,Equipo Visitante Par/Impar Cuarto X
1853,ESPS,MTOT,Ganador y Más/Menos Puntos
1875,ICEH,TSFP,Primer Equipo en Marcar
1899,BASK,TPV2,Margen Max de Puntos
1901,BCHV,RXP1,Carrera X Puntos Set X
1902,BCHV,RXP2,Carrera X Puntos Set X
1903,BCHV,RXP3,Carrera X Puntos Set X
1903,TABL,FP7O,Carrera X Puntos Juego X
1923,FOOT,PTRC,Recibirá Tarjeta Jugador
1970,FOOT,WIET,Ganará en la Prórroga
1972,PADE,GPWN,Punto|Ganador
1972,TENN,GPWN,Ganador Punto X Juego X Set X
1999,FOOT,OGOU,Jornada|O/U Goles
2038,FOOT,PSAW,Marca Gol Durante el Partido y 1X2
2060,FOOT,PSTH,Penaltis|Equipo|O/U Goles [penaltis]
2061,FOOT,PSTA,Penaltis|Equipo|O/U Goles [penaltis]
2064,FOOT,TSPN,Equipo en Anotar un Penalti
2065,FOOT,NTTL,Nº Equipos que Llevaran Ventaja en el Partido
2072,FOOT,PNTO,¿Habra Tanda Penaltis?
2082,DART,CHOU,Puntuación Checkout
2083,BASK,FTPO,Más/Menos Puntos
2085,AMFO,F1TP,Más/Menos Puntos 1ª Mitad
2086,DART,BTOF,Resultado Final
2088,BASK,WM07,Margen de Victoria
2089,BASK,BNWM,Margen de Victoria
2090,BASK,WM12,Margen de Victoria (12way)
2091,FOOT,ECS3,Resultado Final en la Prórroga
2093,BASK,FT1H,Handicap (2way) Cuarto X
2094,BASK,FT2H,Handicap (2way) Cuarto X
2095,BASK,FT3H,Handicap (2way) Cuarto X
2096,BASK,FT4H,Handicap (2way) Cuarto X
2097,BASK,PLPO,Más/Menos Puntos Jugador
2098,BASK,PLAS,Más/Menos Asistencias Jugador
2099,BASK,PLRE,Más/Menos Rebotes Jugador
2100,BASK,PLBL,Jugador|O/U Tapones
2127,SQUA,STOE,Total Puntos Par/Impar Set X
2128,BADM,SPPH,Más/Menos Puntos
2128,SQUA,SPPH,Mas/Menos Puntos Set X
2130,BADM,SXRT,Carrera X Puntos Set X
2130,SQUA,SXRT,Carrera X Puntos Set X
2137,AMFO,PYOU,Total Yardas de Pase Jugador
2138,AMFO,PYOU,Total Yardas de Pase Jugador
2141,AMFO,TPAT,Total Intentos de Pase Jugador
2142,AMFO,TPAT,Total Intentos de Pase Jugador
2145,AMFO,PRUY,Total Rushing Yards Jugador
2146,AMFO,PRUY,Total Rushing Yards Jugador
2149,AMFO,PROU,Total Recepciones Jugador
2150,AMFO,PROU,Total Recepciones Jugador
2151,ESPS,THXP,Numero Exacto de Goles Equipo Cuarto X
2152,ESPS,TAXP,Numero Exacto de Goles Equipo Cuarto X
2161,AMFO,FTSG,Primer Equipo en anotar
2165,AMFO,TPHO,Equipo O/U Puntos
2166,AMFO,TPAO,Equipo O/U Puntos
2167,AMFO,FSCT,Primer en Anotar Touchdown [jugador]
2171,AMFO,ASCT,Anota Touchdown Durante el Partido [jugador]
2184,AMFO,NPTY,Método Próxima Anotación (X:Y)
2297,FOOT,MR12,Pago Anticipado
2300,GREY,DIVI,Ganador (Galgos & Caballos)
2300,HORS,DIVI,Ganador (Galgos & Caballos)
2310,AMFO,THPS,Team with highest scoring quarter
2312,BASK,WIM6,Margen de Victoria (6way)
2330,BASE,WMAR,Margen de Victoria
2351,FOOT,MOFQ,Cómo se Decide el Partido
2366,DART,TDLS,Total Dardos Ronda X
2370,DART,CHOC,Color Checkout
2403,FOOT,FGAW,Jugador|1er Goleador y Gana el Partido
2404,FOOT,FGAL,Jugador|1er Goleador y Pierde el Partido
2405,FOOT,POSO,Jugador|Más Goles que el Equipo Contrario
2406,FOOT,PSAL,Jugador|Anota y Pierde el Partido
2409,FOOT,PSBH,Jugador|Anota en Ambas Partes
2410,FOOT,PSXG,Jugador|Anota Exactamente X Goles
2411,FOOT,PSAD,Jugador|Anota y Empata el Partido
2412,FOOT,FGAD,Jugador|1er Goleador y Empata el Partido
2413,FOOT,TOPX,Campeon
2433,FOOT,CSMS,Resultado Final (Múltiple)
2443,AMFO,LTSG,Ultimo Equipo en Marcar
2443,BASE,LTSG,Ultimo Equipo en Marcar
2559,BASK,OUHO,Más/Menos Puntos Equipo
2560,BASK,OUAO,Más/Menos Puntos Equipo
2615,BASK,PLNP,Total Puntos Jugador
2615,ICEH,PLNP,Total Puntos Jugador
2616,BASK,PALA,Total Asistencias Jugador
2616,FOOT,PALA,Total Asistencias Jugador
2616,ICEH,PALA,Total Asistencias Jugador
2617,BASK,PALB,Total Tapones Jugador
2618,BASK,PLTR,Total Rebotes Jugador
2619,BASK,PLNS,Total Robos Jugador
2622,AMFO,PLPY,Total Yardas de Pase
2623,AMFO,PLPC,Total Pases Completos
2624,AMFO,PPTD,Total TDs por Pase Jugador
2625,AMFO,PALC,Total Intentos de Rushing
2627,AMFO,PLRY,Total Rushing Yards Jugador
2628,AMFO,PREY,Total Yardas Recepción Jugador
2630,AMFO,PALR,Total Recepciones Jugador
2632,FOOT,PALG,Total Goles Jugador
2633,FOOT,PALS,Total Tiros Jugador
2634,FOOT,PLST,Total Tiros a Puerta Jugador
2634,ICEH,PLST,Total Tiros a Puerta Jugador
2635,FOOT,PALP,Total Pases Jugador
2637,FOOT,PLTA,Total Entradas Jugador
2640,FOOT,NTCA,Proximo Equipo en Recibir Tarjeta
2648,FOOT,PNA1,¿Habrá Penalti? 1ª Parte
2650,FOOT,RCPN,Tarjeta Roja y Penalti Otorgado
2652,FOOT,BOTX,Ultimo Puesto del Torneo
2712,AMFO,TFGG,Mas/Menos Fieldgoals
2712,AMFO,TFGS,O/U Fieldgoals
2713,AMFO,TSCK,Mas/Menos Sacks
2730,ESPS,GTOU,Mapa|O/U Tiempo de Juego
2732,ESPS,TDNI,Equipo en Destruir el X Inhibidor
2733,ESPS,TSND,Mapa X - Siguiente Equipo en Matar un Dragón
2734,ESPS,TSNB,Mapa|Siguiente Equipo en Matar un Baron
2735,ESPS,TSNR,Mapa X Equipo en Matar X Roshan
2737,ESPS,RTXK,Mapa|Carrera a X Muertes
2741,FOOT,R03C,Carrera X Corners
2742,FOOT,R05C,Carrera X Corners
2743,FOOT,R07C,Carrera X Corners
2744,FOOT,R09C,Carrera X Corners
2757,FOOT,FKOU,Más/Menos Tiros Libres
2760,FOOT,TMFK,Equipo con Más Tiros Libres
2762,FOOT,FFKT,Primer Equipo Tiro Libre
2784,TENN,BPWS,Ambos Ganan un Set
2832,FOOT,OTCO,Más/Menos Corners Despues de X Minutos
2840,TENN,STR3,Set X Ganador a Primeros 3 Juegos
2843,TENN,P1W2,Gana Dos Sets Jugador
2844,TENN,P2W2,Gana Dos Sets Jugador
2845,TENN,SA2G,Resultado Después de 2 Juegos del Set X
2846,TENN,SA4G,Resultado Después de 4 Juegos del Set X
2847,TENN,SA6G,Resultado Después de 6 Juegos del Set X
2893,TENN,S1MS,Resultado Final Set 1 (Multiple)
2923,TENN,P1FB,Ganará Remontando un Set  Jugador
2924,TENN,P2FB,Ganará Remontando un Set Jugador
2926,TENN,OUDF,O/U Dobles Faltas
2927,TENN,DFMR,1X2|Dobles Faltas
2928,TENN,FACE,1º Jugador en Hacer un ACE
2929,TENN,OUTA,O/U Aces
2930,TENN,MACE,1X2|Aces
2933,FOOT,TOFF,O/U Fuera de Juegos
2933,FOOT,TOOU,Total de Fueras de Juego Más/Menos
2934,FOOT,TMOF,Equipo con Más Fueras de Juego
2935,FOOT,FOFT,Primer Equipo Fuera de Juego
2936,FOOT,HOOU,Más/Menos Fueras de Juego Equipo
2937,FOOT,AOOU,Más/Menos Fueras de Juego Equipo
2938,FOOT,1OOU,Más/Menos Fueras de Juego 1ª Mitad
2986,FOOT,TMGK,Equipo con Más Saques de Puerta
2988,FOOT,GKOU,Más/Menos Saques de Puerta
2990,FOOT,FGKT,Primer Equipo Saque de Puerta
2991,FOOT,TMTH,Equipo con Más Saques de Banda
2993,FOOT,THOU,Más/Menos Saques de Banda
2995,FOOT,TFIT,Primer Equipo Saque de Banda
3005,SNOO,DRSP,Doble Resultado
3024,FOOT,AWTC,Más/menos Córner Equipo
3059,AMFO,HOEO,Total Puntos Par/Impar Equipo
3059,BASK,HOEO,Equipo Local Par/Impar (Inc. Prórroga)
3060,AMFO,AOEO,Total Puntos Par/Impar Equipo
3060,BASK,AOEO,Equipo Visitante Par/Impar (Inc. Prórroga)
3072,TENN,P1TA,O/U Aces
3073,TENN,P2TA,O/U Aces
3074,TENN,P1DF,O/U Dobles Faltas
3075,TENN,P2DF,O/U Dobles Faltas
3224,BASK,P3OO,Jugador|O/U Tiros de 3 pts Anotados
3250,TENN,BPMA,Ambos Ganan un Set y Ganador del Partido
3252,TENN,GWMG,Margen de Victoria en Juegos
3254,TENN,STCA,Ganador de Cada Set
3256,TENN,MRTG,Ganador & O/U Juegos
3256,TENN,MWOU,Ganador y Más/Menos Juegos
3543,VOLL,P4PL,Más/Menos Sets
3544,VOLL,P5PL,Más/Menos Sets
3545,VOLL,HMW1,Sets Equipo
3546,VOLL,AWW1,Sets Equipo
3547,VOLL,HMW2,Sets Equipo
3548,VOLL,AWW2,Sets Equipo
3549,VOLL,HMWS,Sets Equipo
3550,VOLL,AWWS,Sets Equipo
3551,BASK,P3FG,Jugador|O/U Triples
3552,AMFO,PYOU,Total Yardas de Pase Jugador
3553,AMFO,PPTO,Total TDs por Pase Jugador
3559,AMFO,PRUY,Total Rushing Yards Jugador
3560,AMFO,RYOU,Total Yardas De Recepción Jugador
3562,AMFO,PCOU,Total Intentos Rushing Jugador
3563,AMFO,PTPC,Total Pases Completos Jugador
3564,BASE,PLHR,Total Home Runs Jugador
3565,BASE,PLNH,Total Hits Jugador
3566,BASE,PNSO,Total StrikeOuts Jugador
3567,BASE,PNTB,Total Bases Jugador
3568,ICEH,PLAP,Total Asistencias y Puntos Jugador
3569,ICEH,PLSG,Total Goles Jugador
3570,ICEH,PLSV,Total Paradas Jugador
3571,FOOT,POSG,Total Tiros/Tiros a Puerta/Goles Jugador
3572,FOOT,PSOG,Total Tiros a Puerta/Goles Jugador
3573,FOOT,PSOS,Total Tiros/Tiros a Puerta Jugador
3574,FOOT,PDSO,Total Tiros Jugador/Equipo Ganará
3575,FOOT,PDGO,Total Goles Jugador/Equipo Ganará
3576,FOOT,PSGO,Total Tiros a Puerta Jugador/Equipo Ganará
3577,FOOT,PASO,Total Pases Jugador
3578,BASK,BBRA,Total Rebotes y Asistencias Jugador
3579,BASK,BPRA,Total Puntos/Rebotes/Asistencias Jugador
3580,BASK,P3PG,Jugador|Total Triples
3581,BASK,PDFT,Total Triples y Ganador Partido Jugador
3582,BASK,PDPT,Total Puntos y Ganador Partido Jugador
3583,FOOT,LTGR,Jornada|Total de Goles [bandas]
3754,AMFO,PSHA,Hándicap y Más/Menos Puntos Mitad X
3755,AMFO,PSQT,Hándicap y Más/Menos Puntos Cuarto X
3759,FOOT,LHDE,Jornada|Total de Resultados Exactos
3760,FOOT,LHDR,Jornada|Total de Resultados [bandas]
3761,FOOT,TOP2,Top 2 del Torneo
3783,FOOT,TCOE,Total de Tarjetas Más/Menos en la Prórroga
3785,FOOT,WNNN,Ganar sin Portería a Cero
3786,BASK,HSPH,Cuarto con Mas Puntos Equipo
3787,BASK,HSPA,Cuarto con Mas Puntos Equipo
3788,BASK,WMXQ,Margen de Victoria Cuarto X (4way)
3789,BASK,1HTP,Total Puntos 1ª Mitad (4way)
3790,BASK,TPXQ,Total Puntos Cuarto X (4way)
3793,ESPS,TKOH,Más/Menos Muertes Mapa X Equipo
3794,ESPS,TKOA,Más/Menos Muertes Mapa X Equipo
3801,BASK,RX05,Carrera X Puntos Cuarto X (2way
3802,BASK,RX1Q,Carrera X Puntos Cuarto X (2way)
3803,BASK,RX15,Carrera X Puntos Cuarto X (2way)
3804,BASK,RX20,Carrera X Puntos Cuarto X (2way)
3805,BASK,2Q05,Carrera X Puntos Cuarto X (2way)
3806,BASK,2Q10,Carrera X Puntos Cuarto X (2way)
3807,BASK,2Q15,Carrera X Puntos Cuarto X (2way)
3808,BASK,2Q20,Carrera X Puntos Cuarto X (2way)
3809,BASK,3Q05,Carrera X Puntos Cuarto X (2way)
3810,BASK,3Q10,Carrera X Puntos Cuarto X (2way)
3811,BASK,3Q15,Carrera X Puntos Cuarto X (2way)
3812,BASK,3Q20,Carrera X Puntos Cuarto X (2way)
3813,BASK,4Q05,Carrera X Puntos Cuarto X (2way)
3814,BASK,4Q10,Carrera X Puntos Cuarto X (2way)
3815,BASK,4Q15,Carrera X Puntos Cuarto X (2way)
3816,BASK,4Q20,Carrera X Puntos Cuarto X (2way)
3833,FOOT,MRN5,1X2 en los Proximos 5 Minutos
3852,FOOT,MTCT,Minutos|Equipo con mas Corners [10 min]
3853,FOOT,NCOT,Minutos|Equipo|Proximo Corner [10 min]
3859,FOOT,TMC5,Equipo con mas Corners en los Proximos 5 Minutos
3871,FOOT,MCTT,Minutos|Equipo con mas Tarjetas [10 min]
3876,FOOT,MCT5,Equipo con mas Tarjetas en los Proximos 5 Minutos
3895,ESPS,CP2W,Equipo Local a Ganar
3896,ESPS,CP1W,Equipo Visitante a Ganar
3897,ESPS,ATTW,Algún equipo a Ganar
3908,BASE,3FIW,1X2 (1as 3 Entradas)
3909,BASE,7FIW,Ganador (1as 7 Entradas)
3914,FOOT,PSOA,Marca Gol Durante el Partido o Asiste
3982,AMFO,XQ12,1X2 Cuarto X
3983,AMFO,DNBO,Ganador sin Empate
3984,AMFO,XDNB,Ganador (2way) Cuarto X
3985,AMFO,XQH2,Handicap (2way) Cuarto X
3990,AMFO,TTOV,Total Turnovers
3991,AMFO,PROU,Total Recepciones Jugador
4000,FOOT,ATTC,Total Corner Par/Impar Equipo
4024,BASE,P18P,9na Entrada Completa
4025,BASE,THSI,Equipo con la Mayor Anotación Entrada X
4038,BASE,MCRE,Numero de Carreras Consecutivas por Equipo
4039,BASE,WWMD,Cuando se decide el partido
4047,BASE,XI2H,Handicap Entrada X
4048,BASE,XIHT,Mas/Menos Carreras Equipo X Entrada X
4049,BASE,XIAT,Mas/Menos Carreras Equipo X Entrada X
4050,BASE,XIHS,Anotara Equipo X (1ª Entrada)
4051,BASE,XIAS,Anotara Equipo X (1ª Entrada)
4052,BASE,XIBS,Ambos Equipos Anotaran Entrada X
4062,BASE,PTBO,Jugador|O/U Bases
4064,BASE,PERT,Jugador|O/U Carreras Permitidas
4065,BASE,THIE,Total Hits
4066,BASE,HTTH,Total Hits Equipo
4067,BASE,ATTH,Total Hits Equipo
4068,BASE,XITH,Total Hits (1ª Entrada)
4069,BASE,XIHH,Total Hits Equipo (1ª Entrada)
4070,BASE,XIHA,Total Hits Equipo (1ª Entrada)
4071,BASE,I1T5,Total Hits (1as 5 Entradas)
4072,BASE,I15H,Total Hits Equipo (1as 5 Entradas)
4073,BASE,I15A,Total Hits Equipo (1as 5 Entradas)
4100,BASE,THRE,Total Home Runs
4101,BASE,HHRS,Total Home Runs Equipo
4102,BASE,AHRS,Total Home Runs Equipo
4103,BASE,I2WN,Ganador (1ª Entrada)
4106,BASK,TPV3,Total Puntos (Intervalos)
4148,ESPS,OURM,Mas/Menos Rondas
4152,ESPS,ROUW,Ganador de la Ronda
4189,BASK,PRAB,Más/Menos Puntos/Rebotes/Asistencias Jugador
4190,BASK,PDAT,Total Asistencias y Ganador Partido Jugador
4191,BASK,PSRP,Jugador|Total Puntos/Rebotes
4192,BASK,PSAP,Total Asistencias y Puntos Jugador
4193,BASK,PAPR,Total Asistencias/Puntos/Rebotes Jugador
4199,FOOT,HTTC,Total Corner Par/Impar Equipo
4200,FOOT,ATTC,Total Corner Par/Impar Equipo
4201,FOOT,CRAN,Siguiente Corner
4202,FOOT,NHPS,Se Marcará el Siguiente Penalti Equipo
4203,FOOT,NAPS,Se Marcará el Siguiente Penalti Equipo
4204,FOOT,NHSS,Se Marcará el Siguiente Penalti Shoot-out Equipo
4205,FOOT,NASS,Se Marcará el Siguiente Penalti Shoot-out Equipo
4208,FOOT,GSM1,¿Se marcará gol en el próximo minuto? Desde minuto X.xx a X.xx
4209,FOOT,GSM5,¿Se marcará gol en los próximos 5 minutos? Desde minuto X.xx a X.xx
4210,FOOT,CAM1,¿Se concederá un córner en el próximo minuto? Desde minuto X.xx a X.xx
4211,FOOT,CAM5,¿Se concederá un córner en los próximos 5 minutos? Desde minuto X.xx a X.xx
4212,FOOT,CSM1,¿Se mostrará una tarjeta en el próximo minuto? Desde minuto X.xx a X.xx
4213,FOOT,CSM5,¿Se mostrará una tarjeta en los próximos 5 minutos? Desde minuto X.xx a X.xxx
4214,BASK,XQHT,Mas/Menos Puntos Equipo Cuarto X
4215,BASK,XQAT,Mas/Menos Puntos Equipo Cuarto X
4216,BASK,XQWM,Margen de Victoria Cuarto X
4240,BASK,1H15,¿Marcara  X Puntos Equipo Cuarto X?
4241,BASK,1H20,¿Marcara  X Puntos Equipo Cuarto X?
4242,BASK,1H25,¿Marcara  X Puntos Equipo Cuarto X?
4243,BASK,1H30,¿Marcara  X Puntos Equipo Cuarto X?
4244,BASK,1H35,¿Marcara  X Puntos Equipo Cuarto X?
4245,BASK,1A15,¿Marcara  X Puntos Equipo Cuarto X?
4246,BASK,1A20,¿Marcara  X Puntos Equipo Cuarto X?
4247,BASK,1A25,¿Marcara  X Puntos Equipo Cuarto X?
4248,BASK,1A30,¿Marcara  X Puntos Equipo Cuarto X?
4249,BASK,1A35,¿Marcara  X Puntos Equipo Cuarto X?
4250,BASK,2H15,¿Marcara  X Puntos Equipo Cuarto X?
4251,BASK,2H20,¿Marcara  X Puntos Equipo Cuarto X?
4252,BASK,2H25,¿Marcara  X Puntos Equipo Cuarto X?
4253,BASK,2H30,¿Marcara  X Puntos Equipo Cuarto X?
4254,BASK,2H35,¿Marcara  X Puntos Equipo Cuarto X?
4255,BASK,2A15,¿Marcara  X Puntos Equipo Cuarto X?
4256,BASK,2A20,¿Marcara  X Puntos Equipo Cuarto X?
4257,BASK,2A25,¿Marcara  X Puntos Equipo Cuarto X?
4258,BASK,2A30,¿Marcara  X Puntos Equipo Cuarto X?
4259,BASK,2A35,¿Marcara  X Puntos Equipo Cuarto X?
4260,BASK,3H15,¿Marcara  X Puntos Equipo Cuarto X?
4261,BASK,3H20,¿Marcara  X Puntos Equipo Cuarto X?
4262,BASK,3H25,¿Marcara  X Puntos Equipo Cuarto X?
4263,BASK,3H30,¿Marcara  X Puntos Equipo Cuarto X?
4264,BASK,3H35,¿Marcara  X Puntos Equipo Cuarto X?
4265,BASK,3A15,¿Marcara  X Puntos Equipo Cuarto X?
4266,BASK,3A20,¿Marcara  X Puntos Equipo Cuarto X?
4267,BASK,3A25,¿Marcara  X Puntos Equipo Cuarto X?
4268,BASK,3A30,¿Marcara  X Puntos Equipo Cuarto X?
4269,BASK,3A35,¿Marcara  X Puntos Equipo Cuarto X?
4270,BASK,4H15,¿Marcara  X Puntos Equipo Cuarto X?
4271,BASK,4H20,¿Marcara  X Puntos Equipo Cuarto X?
4272,BASK,4H25,¿Marcara  X Puntos Equipo Cuarto X?
4273,BASK,4H30,¿Marcara  X Puntos Equipo Cuarto X?
4274,BASK,4H35,¿Marcara  X Puntos Equipo Cuarto X?
4275,BASK,4A15,¿Marcara  X Puntos Equipo Cuarto X?
4276,BASK,4A20,¿Marcara  X Puntos Equipo Cuarto X?
4277,BASK,4A25,¿Marcara  X Puntos Equipo Cuarto X?
4278,BASK,4A30,¿Marcara  X Puntos Equipo Cuarto X?
4279,BASK,4A35,¿Marcara  X Puntos Equipo Cuarto X?
4283,FOOT,FCAP,Jugador|1ra Tarjeta
4284,FOOT,RCAP,Jugador|¿Recibira Tarjeta?
4305,AMFO,FHHT,Handicap y Mas/Menos Puntos 1ª Mitad
4341,FOOT,WMHT,Margen de Victoria 1ª Mitad
4342,FOOT,WM2H,Handicap (2way) 2ª Mitad
4343,BASK,MOLI,Ganador (2way)
4346,BASK,WM26,Margen de Victoria
4347,BASK,TPRH,Total Puntos (Intervalos) No OT Equipo
4348,BASK,TPRA,Total Puntos (Intervalos) No OT Equipo
4349,BASK,TPOR,Total Puntos (Intervalos) No OT
4350,ESPS,HTOM,Gana al Menos 1 Mapa Equipo
4351,ESPS,ATOM,Gana al Menos 1 Mapa Equipo
4352,ESPS,MPWO,Ganador Mapa X
4353,ESPS,MWO2,Ganador Mapa X
4354,ESPS,MWEO,Ganador Mapa X No OT
4355,ESPS,MWE2,Ganador Mapa X No OT
4356,ESPS,M1GO,Tiempo Extra  Mapa X
4357,ESPS,M2GO,Tiempo Extra  Mapa X
4358,ESPS,M1NR,Total Rondas Par/Impar Mapa X
4359,ESPS,M2NR,Total Rondas Par/Impar Mapa X
4527,ESPS,MCRS,Marcador Final No OT Mapa X
4529,ESPS,MCS2,Marcador Final No OT Mapa X
4530,ESPS,RT3R,Carrera X Rondas
4531,ESPS,RT5R,Carrera X Rondas
4532,ESPS,RT7R,Carrera X Rondas
4533,ESPS,2HM2,Resultado 2ª Mitad
4534,ESPS,PIS1,Ganador de la Ronda de Pistolas Mapa X
4535,ESPS,PIS2,Ganador de la Ronda de Pistolas Mapa X
4536,ESPS,1HM1,Ganador 1ª Mitad
4541,MMAF,WMDC,Metodo de la Victoria Doble Oportunidad
4553,ICEH,TPSS,Jugador|O/U Tiros
4579,FOOT,NCT5,Proximo Equipo en Recibir Tarjeta en los Proximos 5 Minutos
4580,FOOT,NTS5,Proximo Equipo en Anotar en los Proximos 5 Minutos
4581,BASK,PPOO,Jugador|O/U Puntos
4581,BASK,TPLP,Jugador|O/U Puntos
4581,ICEH,SPTS,Jugador|O/U Puntos
4582,BASK,PAOO,Jugador|O/U Asistencias
4582,BASK,TPLA,Jugador|O/U Asistencias
4582,ICEH,PTAS,Jugador|O/U Asistencias
4583,BASK,PROO,Jugador|O/U Rebotes
4583,BASK,TPLR,Jugador|O/U Rebotes
4584,BASK,PLSL,Jugador|O/U Robos
4585,BASK,PLTU,Jugador|O/U Perdidas
4586,BASK,PBOO,Jugador|O/U Tapones
4587,BASK,3POU,Jugador|O/U Triples
4588,BASK,PLDD,Jugador|Doble Doble
4589,BASK,PLTD,Jugador|Triple Doble
4590,BASK,PLPA,Jugador|O/U Puntos/Asistencias
4590,BASK,PPAO,Jugador|O/U Puntos/Asistencias
4591,BASK,BRAB,Jugador|O/U Puntos/Rebotes
4591,BASK,PPRO,Jugador|O/U Puntos/Rebotes
4592,BASK,PREA,Jugador|O/U Asistencias/Rebotes
4595,AMFO,PTPS,Jugador|O/U Yardas de Pase
4596,AMFO,TPTS,Jugador|O/U TDs por Pase
4597,AMFO,PTRS,Jugador|O/U Yardas de Recepcion
4598,AMFO,RCTP,Jugador|O/U TDs de Recepcion
4599,AMFO,PRYS,Jugador|O/U Rushing Yards
4600,AMFO,PRUS,Jugador|O/U TDs de Rushing
4601,AMFO,PTIS,Jugador|O/U Intercepciones
4602,AMFO,PTPA,Jugador|O/U Intentos de Pase
4603,AMFO,PTTS,Jugador|O/U Entradas
4604,AMFO,PRAS,Jugador|O/U Intentos Rushing
4605,AMFO,TPRS,Jugador|O/U Recepciones
4606,AMFO,PRRS,Jugador|O/U Yardas Rushing + Recepcion
4607,AMFO,PPCS,Jugador|O/U Pases Completos
4608,AMFO,PTKP,Jugador|O/U Puntos Patada
4609,AMFO,PLCS,Jugador|O/U Pase mas Largo Completado
4610,AMFO,PLRS,Jugador|O/U Recepcion mas Larga
4611,AMFO,PTSS,Jugador|O/U Sacks
4612,AMFO,PTPR,Jugador|O/U Yardas de Pase + Rushing
4638,BASK,PARO,Jugador|O/U Puntos/Asistencias/Rebotes
4638,BASK,SPAR,Jugador|O/U Puntos/Asistencias/Rebotes
4639,AMFO,PLRU,Jugador|O/U Rushing mas Largo
4640,BASE,POUS,Jugador|O/U StrikeOuts
4641,BASE,PSOU,Jugador|O/U Sencillos
4642,BASE,PDOU,Jugador|O/U Dobles
4643,BASE,PTTO,Jugador|O/U Triples
4644,BASE,PHRO,Jugador|O/U Home Runs
4645,BASE,PTHO,Jugador|O/U Hits
4646,BASE,PHAO,Jugador|O/U Hits Permitidos
4647,BASE,HRRT,Jugador|O/U Hits+Runs+RBIs
4648,BASE,POUT,Jugador|O/U Outs
4649,BASE,PRBI,Jugador|O/U RBIs
4650,BASE,PSBT,Jugador|O/U Bases Robadas
4651,BASE,PWTO,Jugador|O/U Bases por Bolas
4652,BASE,PIOT,Jugador|O/U InPlayOuts
4653,BASE,PBST,Jugador|O/U Bateador Strikeouts
4654,BASE,PBWT,Jugador|O/U Bateador Bases por Bolas
4655,ICEH,PTGS,Jugador|O/U Goles
4656,ICEH,PBSS,Jugador|O/U Tiros Bloqueados
4657,ICEH,PGAS,Jugador|O/U Goles en Contra
4658,ICEH,TSPS,Jugador|O/U Paradas
4659,ICEH,PPPS,Jugador|O/U Puntos Powerplay
4660,ICEH,PPMS,Jugador|O/U Plus/Minus
4675,ICEH,FGYN,Primer Goleador
4676,ICEH,LGYN,Ultimo Goleador
4691,BASE,PLNR,Jugador|Total Hits+Runs+RBIs
4692,BASE,XHHR,Jugador|Total Home Runs & Ganador Partido
4693,BASE,XHSO,Jugador|Total StrikeOuts & Ganador Partido
4694,BASE,XHTB,Jugador|Total Hits+Runs+RBIs & Ganador Partido
4695,TENN,TOUT,O/U Tiebreaks
4698,AMFO,LSCT,Ultimo en Anotar Touchdown [jugador]
4727,FOOT,NHSC,Equipo|Proximo Goleador [X:Y]
4728,FOOT,NASC,Equipo|Proximo Goleador [X:Y]
4731,FOOT,HWFB,Equipo|Gana por Remontada
4732,FOOT,AWFB,Equipo|Gana por Remontada
4764,TENN,FSVB,1º Servicio Break
4765,TENN,OUBR,O/U Breaks
4767,BASK,BAFS,Jugador|Anotara el 1º Punto
4768,BASK,PFMT,Jugador|Anotara el 1º Tiro Libre
4769,BASK,PFM2,Jugador|Anotara la 1ª Canasta de 2 pts
4770,BASK,PFM3,Jugador|Anotara el 1º Triple
4771,BASK,FTMA,Jugador|O/U Tiros Libres Anotados
4772,BASK,FTAT,Jugador|O/U Tiros Libres Intentados
4773,BASK,FGMA,Jugador|O/U Tiros de Campo Anotados
4774,BASK,FGAT,Jugador|O/U Tiros de Campo Intentados
4775,BASK,P2MA,Jugador|O/U Tiros de 2 pts Anotados
4775,BASK,TWMA,Jugador|O/U Tiros de 2 pts Anotados
4776,BASK,TATT,Jugador|O/U Tiros de 2 pts Intentados
4777,BASK,TTAT,Jugador|O/U Triples Intentados
4778,BASK,PEFO,Jugador|O/U Faltas Personales
4779,TABL,FAHP,Handicap [juegos]
4796,BASK,PFQP,Cuarto|Jugador|O/U Puntos
4797,BASK,PFQA,Cuarto|Jugador|O/U Asistencias
4798,BASK,PFQR,Cuarto|Jugador|O/U Rebotes
4800,TABL,SPWN,Punto|Ganador
4815,FOOT,HDOU,Parte|Doble Oportunidad & O/U Goles
4816,FOOT,NCTT,Minutos|Equipo|Proxima Tarjeta [10 min]
4817,FOOT,CM10,Minutos|¿Corner? [10 min]
4818,FOOT,CS10,Minutos|¿Tarjeta? [10 min]
4819,TENN,TBSS,Set|Break
4820,TENN,P1SS,Jugador|Ganara 2 Sets Seguidos
4821,TENN,P2SS,Jugador|Ganara 2 Sets Seguidos
4822,TENN,OUBH,Jugador|O/U Breaks
4824,TENN,OUBA,Jugador|O/U Breaks
4825,TENN,TB1S,Set|O/U Breaks
4826,TENN,TB1H,Set|Jugador|O/U Breaks
4827,TENN,TB1A,Set|Jugador|O/U Breaks
4829,FOOT,TWMS,Equipo con Mas Tiros
4830,FOOT,MTSH,O/U Tiros
4831,FOOT,HTTS,Equipo O/U Tiros
4832,FOOT,ATTS,Equipo O/U Tiros
4833,FOOT,MOST,Equipo con Mas Tiros a Puerta
4834,FOOT,TSON,O/U Tiros a Puerta
4835,FOOT,HSON,Equipo O/U Tiros a Puerta
4836,FOOT,ASON,Equipo O/U Tiros a Puerta
4837,TENN,PAH5,Set|Handicap [puntos]
4838,TENN,APCS,Set|Resultado Final
4839,FOOT,GKHO,Equipo|O/U Saques de Puerta
4840,FOOT,GKAO,Equipo|O/U Saques de Puerta
4841,FOOT,TWMF,Equipo con Mas Faltas
4842,FOOT,TOFU,O/U Faltas
4843,FOOT,HTTF,Equipo|O/U Faltas
4844,FOOT,ATTF,Equipo|O/U Faltas
4845,FOOT,HTHH,Equipo|O/U Saques de Banda
4846,FOOT,ATHH,Equipo|O/U Saques de Banda
4847,FOOT,MSAV,Equipo con Mas Paradas de Portero
4848,FOOT,MPAC,Equipo con Mas Tiros al Poste o Larguero
4849,FOOT,OUPC,O/U Tiros al Poste o Larguero
4850,FOOT,HTSA,Equipo|O/U Tiros al Poste o Larguero
4851,FOOT,ATSA,Equipo|O/U Tiros al Poste o Larguero
4852,FOOT,MVAR,O/U Revisiones por VAR
4853,AMFO,PBMK,MAXI
4853,ATHL,PBMK,MAXI
4853,AUFL,PBMK,MAXI
4853,BADM,PBMK,MAXI
4853,BASE,PBMK,MAXI
4853,BASK,PBMK,MAXI
4853,BCHS,PBMK,MAXI
4853,BCHV,PBMK,MAXI
4853,BOWL,PBMK,MAXI
4853,BOXI,PBMK,MAXI
4853,BSK3,PBMK,MAXI
4853,CURL,PBMK,MAXI
4853,CYCL,PBMK,MAXI
4853,DART,PBMK,MAXI
4853,ESPS,PBMK,MAXI
4853,FOOT,PBMK,MAXI
4853,FUTS,PBMK,MAXI
4853,GOLF,PBMK,MAXI
4853,GREY,PBMK,MAXI
4853,HAND,PBMK,MAXI
4853,HOCK,PBMK,MAXI
4853,HORS,PBMK,MAXI
4853,ICEH,PBMK,MAXI
4853,MMAF,PBMK,MAXI
4853,MOTO,PBMK,MAXI
4853,MTCY,PBMK,MAXI
4853,MUSI,PBMK,MAXI
4853,OLYM,PBMK,MAXI
4853,POLI,PBMK,MAXI
4853,RUGL,PBMK,MAXI
4853,RUGU,PBMK,MAXI
4853,SAIL,PBMK,MAXI
4853,SNOO,PBMK,MAXI
4853,SPEC,PBMK,MAXI
4853,SQUA,PBMK,MAXI
4853,TABL,PBMK,MAXI
4853,TENN,PBMK,MAXI
4853,TROT,PBMK,MAXI
4853,TVEN,PBMK,MAXI
4853,VOLL,PBMK,MAXI
4853,WTPL,PBMK,MAXI
4854,BASK,R20P,Carrera X Puntos
4861,BASK,PSBO,Jugador|O/U Robos/Tapones
4930,TENN,TOAC,Jugador|O/U Aces
4931,TENN,1STA,Set|Jugador|O/U Aces
4932,TENN,2STA,Set|Jugador|O/U Aces
4933,TENN,3STA,Set|Jugador|O/U Aces
4934,TENN,1S1G,Juego|Jugador|O/U Aces
4935,TENN,1S2G,Juego|Jugador|O/U Aces
4936,TENN,1S3G,Juego|Jugador|O/U Aces
4937,TENN,1S4G,Juego|Jugador|O/U Aces
4938,TENN,1S5G,Juego|Jugador|O/U Aces
4939,TENN,1S6G,Juego|Jugador|O/U Aces
4940,TENN,1S7G,Juego|Jugador|O/U Aces
4941,TENN,1S8G,Juego|Jugador|O/U Aces
4942,TENN,1S9G,Juego|Jugador|O/U Aces
4943,TENN,110G,Juego|Jugador|O/U Aces
4944,TENN,111G,Juego|Jugador|O/U Aces
4945,TENN,112G,Juego|Jugador|O/U Aces
4946,TENN,113G,Juego|Jugador|O/U Aces
4947,TENN,2S1A,Juego|Jugador|O/U Aces
4948,TENN,2S2A,Juego|Jugador|O/U Aces
4949,TENN,2S3A,Juego|Jugador|O/U Aces
4950,TENN,2S4A,Juego|Jugador|O/U Aces
4951,TENN,2S5A,Juego|Jugador|O/U Aces
4952,TENN,2S6A,Juego|Jugador|O/U Aces
4953,TENN,2S7A,Juego|Jugador|O/U Aces
4954,TENN,2S8A,Juego|Jugador|O/U Aces
4955,TENN,2S9A,Juego|Jugador|O/U Aces
4956,TENN,210G,Juego|Jugador|O/U Aces
4957,TENN,211G,Juego|Jugador|O/U Aces
4958,TENN,212G,Juego|Jugador|O/U Aces
4959,TENN,213G,Juego|Jugador|O/U Aces
4960,TENN,3S1G,Juego|Jugador|O/U Aces
4961,TENN,3S2G,Juego|Jugador|O/U Aces
4962,TENN,3S3G,Juego|Jugador|O/U Aces
4963,TENN,3S4G,Juego|Jugador|O/U Aces
4964,TENN,3S5G,Juego|Jugador|O/U Aces
4965,TENN,3S6G,Juego|Jugador|O/U Aces
4966,TENN,3S7G,Juego|Jugador|O/U Aces
4967,TENN,3S8G,Juego|Jugador|O/U Aces
4968,TENN,3S9G,Juego|Jugador|O/U Aces
4969,TENN,310G,Juego|Jugador|O/U Aces
4970,TENN,311G,Juego|Jugador|O/U Aces
4971,TENN,312G,Juego|Jugador|O/U Aces
4972,TENN,313G,Juego|Jugador|O/U Aces
4973,TENN,PTDF,Jugador|O/U Dobles Faltas
4974,TENN,1DFT,Set|Jugador|O/U Dobles Faltas
4975,TENN,2DFT,Set|Jugador|O/U Dobles Faltas
4976,TENN,3DFT,Set|Jugador|O/U Dobles Faltas
4977,TENN,1G1D,Juego|Jugador|O/U Dobles Faltas
4978,TENN,1G2D,Juego|Jugador|O/U Dobles Faltas
4979,TENN,1G3D,Juego|Jugador|O/U Dobles Faltas
4980,TENN,1G4D,Juego|Jugador|O/U Dobles Faltas
4981,TENN,1G5D,Juego|Jugador|O/U Dobles Faltas
4982,TENN,1G6D,Juego|Jugador|O/U Dobles Faltas
4983,TENN,1G7D,Juego|Jugador|O/U Dobles Faltas
4984,TENN,1G8D,Juego|Jugador|O/U Dobles Faltas
4985,TENN,1G9D,Juego|Jugador|O/U Dobles Faltas
4986,TENN,110D,Juego|Jugador|O/U Dobles Faltas
4987,TENN,111D,Juego|Jugador|O/U Dobles Faltas
4988,TENN,112D,Juego|Jugador|O/U Dobles Faltas
4989,TENN,113D,Juego|Jugador|O/U Dobles Faltas
4990,TENN,2G1D,Juego|Jugador|O/U Dobles Faltas
4991,TENN,2G2D,Juego|Jugador|O/U Dobles Faltas
4992,TENN,2G3D,Juego|Jugador|O/U Dobles Faltas
4993,TENN,2G4D,Juego|Jugador|O/U Dobles Faltas
4994,TENN,2G5D,Juego|Jugador|O/U Dobles Faltas
4995,TENN,2G6D,Juego|Jugador|O/U Dobles Faltas
4996,TENN,2G7D,Juego|Jugador|O/U Dobles Faltas
4997,TENN,2G8D,Juego|Jugador|O/U Dobles Faltas
4998,TENN,2G9D,Juego|Jugador|O/U Dobles Faltas
4999,TENN,210D,Juego|Jugador|O/U Dobles Faltas
5000,TENN,211D,Juego|Jugador|O/U Dobles Faltas
5001,TENN,212D,Juego|Jugador|O/U Dobles Faltas
5002,TENN,213D,Juego|Jugador|O/U Dobles Faltas
5003,TENN,3G1D,Juego|Jugador|O/U Dobles Faltas
5004,TENN,3G2D,Juego|Jugador|O/U Dobles Faltas
5005,TENN,3G3D,Juego|Jugador|O/U Dobles Faltas
5006,TENN,3G4D,Juego|Jugador|O/U Dobles Faltas
5007,TENN,3G5D,Juego|Jugador|O/U Dobles Faltas
5008,TENN,3G6D,Juego|Jugador|O/U Dobles Faltas
5009,TENN,3G7D,Juego|Jugador|O/U Dobles Faltas
5010,TENN,3G8D,Juego|Jugador|O/U Dobles Faltas
5011,TENN,3G9D,Juego|Jugador|O/U Dobles Faltas
5012,TENN,310D,Juego|Jugador|O/U Dobles Faltas
5013,TENN,311D,Juego|Jugador|O/U Dobles Faltas
5014,TENN,312D,Juego|Jugador|O/U Dobles Faltas
5015,TENN,313D,Juego|Jugador|O/U Dobles Faltas
5016,FOOT,PXSH,Jugador|Total Tiros
5017,FOOT,PXSO,Jugador|Total Tiros a Puerta
5018,FOOT,PXOB,Jugador|Total Tiros a Puerta Fuera del Area
5019,FOOT,PXRF,Jugador|Total Tiros a Puerta con el Pie Derecho
5020,FOOT,PXLF,Jugador|Total Tiros a Puerta con el Pie Izquierdo
5021,FOOT,PXHS,Jugador|Total Tiros a Puerta de Cabeza
5022,FOOT,PXTK,Jugador|Total Entradas
5023,FOOT,PXSV,Jugador|Total Paradas
5024,FOOT,PXOS,Jugador|Total Fueras de Juego
5025,FOOT,PXAS,Jugador|Total Asistencias
5026,FOOT,PXFL,Jugador|Total Faltas Cometidas
5027,FOOT,PXFW,Jugador|Total Faltas Recibidas
5157,TENN,4G1A,Juego|Jugador|O/U Aces
5158,TENN,4G2A,Juego|Jugador|O/U Aces
5159,TENN,4G3A,Juego|Jugador|O/U Aces
5160,TENN,4G4A,Juego|Jugador|O/U Aces
5161,TENN,4G5A,Juego|Jugador|O/U Aces
5162,TENN,4G6A,Juego|Jugador|O/U Aces
5163,TENN,4G7A,Juego|Jugador|O/U Aces
5164,TENN,4G8A,Juego|Jugador|O/U Aces
5165,TENN,4G9A,Juego|Jugador|O/U Aces
5166,TENN,410A,Juego|Jugador|O/U Aces
5167,TENN,411A,Juego|Jugador|O/U Aces
5168,TENN,412A,Juego|Jugador|O/U Aces
5169,TENN,413A,Juego|Jugador|O/U Aces
5170,TENN,5G1A,Juego|Jugador|O/U Aces
5171,TENN,5G2A,Juego|Jugador|O/U Aces
5172,TENN,5G3A,Juego|Jugador|O/U Aces
5173,TENN,5G4A,Juego|Jugador|O/U Aces
5174,TENN,5G5A,Juego|Jugador|O/U Aces
5175,TENN,5G6A,Juego|Jugador|O/U Aces
5176,TENN,5G7A,Juego|Jugador|O/U Aces
5177,TENN,5G8A,Juego|Jugador|O/U Aces
5178,TENN,5G9A,Juego|Jugador|O/U Aces
5179,TENN,510A,Juego|Jugador|O/U Aces
5180,TENN,511A,Juego|Jugador|O/U Aces
5181,TENN,512A,Juego|Jugador|O/U Aces
5182,TENN,513A,Juego|Jugador|O/U Aces
5183,TENN,4G1D,Juego|Jugador|O/U Dobles Faltas
5184,TENN,4G2D,Juego|Jugador|O/U Dobles Faltas
5185,TENN,4G3D,Juego|Jugador|O/U Dobles Faltas
5186,TENN,4G4D,Juego|Jugador|O/U Dobles Faltas
5187,TENN,4G5D,Juego|Jugador|O/U Dobles Faltas
5188,TENN,4G6D,Juego|Jugador|O/U Dobles Faltas
5189,TENN,4G7D,Juego|Jugador|O/U Dobles Faltas
5190,TENN,4G8D,Juego|Jugador|O/U Dobles Faltas
5191,TENN,4G9D,Juego|Jugador|O/U Dobles Faltas
5192,TENN,410D,Juego|Jugador|O/U Dobles Faltas
5193,TENN,411D,Juego|Jugador|O/U Dobles Faltas
5194,TENN,412D,Juego|Jugador|O/U Dobles Faltas
5195,TENN,413D,Juego|Jugador|O/U Dobles Faltas
5196,TENN,5G1D,Juego|Jugador|O/U Dobles Faltas
5197,TENN,5G2D,Juego|Jugador|O/U Dobles Faltas
5198,TENN,5G3D,Juego|Jugador|O/U Dobles Faltas
5199,TENN,5G4D,Juego|Jugador|O/U Dobles Faltas
5200,TENN,5G5D,Juego|Jugador|O/U Dobles Faltas
5201,TENN,5G6D,Juego|Jugador|O/U Dobles Faltas
5202,TENN,5G7D,Juego|Jugador|O/U Dobles Faltas
5203,TENN,5G8D,Juego|Jugador|O/U Dobles Faltas
5204,TENN,5G9D,Juego|Jugador|O/U Dobles Faltas
5205,TENN,510D,Juego|Jugador|O/U Dobles Faltas
5206,TENN,511D,Juego|Jugador|O/U Dobles Faltas
5207,TENN,512D,Juego|Jugador|O/U Dobles Faltas
5208,TENN,513D,Juego|Jugador|O/U Dobles Faltas
5209,TENN,4STA,Set|Jugador|O/U Aces
5210,TENN,5STA,Set|Jugador|O/U Aces
5211,TENN,4DFT,Set|Jugador|O/U Dobles Faltas
5212,TENN,5DFT,Set|Jugador|O/U Dobles Faltas
5214,FOOT,PSOB,Jugador|Marca Fuera del Area
5215,FOOT,PTSH,Jugador|Marca Fuera de Cabeza
5216,FOOT,FCHT,Equipo|Total Faltas
5217,FOOT,FCAT,Equipo|Total Faltas
5218,FOOT,SOTH,Equipo|Total Tiros a Puerta
5219,FOOT,SOTA,Equipo|Total Tiros a Puerta
5220,FOOT,TAHT,Equipo|Total Entradas
5221,FOOT,TAAT,Equipo|Total Entradas
5222,FOOT,TOHT,Equipo|Total Fueras de Juego
5223,FOOT,TOAT,Equipo|Total Fueras de Juego
5224,FOOT,TTSH,Equipo|Total Tiros
5225,FOOT,TTSA,Equipo|Total Tiros
5331,FOOT,PXSE,Jugador 1+ Tiros
5332,FOOT,PXSA,Jugador Marca Gol o Asiste 1+
5333,FOOT,FWHT,Equipo Total Faltas Recibidas
5334,FOOT,FWAT,Equipo Total Faltas Recibidas
5335,FOOT,PASE,Jugador 1+ Asistencias
5336,FOOT,FSPE,Jugador 1er Goleador
5337,FOOT,PS2E,Jugador 2 o Mas Goles
5338,FOOT,PSCA,Jugador Marca Gol
9333,BASK,BWM7,Margen de Victoria (7way)
9343,BASK,1HTP,Total Puntos 1ª Mitad (4way)
9353,BASK,1HAT,Mas/Menos Puntos Equipo 1ª Mitad
9363,BASK,1HHT,Mas/Menos Puntos Equipo 1ª Mitad
9915,BASK,WMTA,Margen de Victoria y Total Puntos Equipo
9916,BASK,WMTH,Margen de Victoria y Total Puntos Equipo
9999,FOOT,INGF,MAXI
10101,FUTS,FHMR,1X2 Handicap
50003,AMFO,TSNT,Proximo Equipo en Anotar TD
55555,FOOT,AHRF,Handicap Resto [X:Y]
"""

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query

# COMMAND ----------

values_list = []
for fields in csv.reader(raw_data.strip().splitlines()):
    if not fields or not "".join(fields).strip():
        continue  # salta lineas vacias
 
    game_type_code, sport_gebet_code, market_gebet_code, market_group_name = fields
    market_group_name_escaped = market_group_name.strip().replace("'", "''")
 
    values_list.append(
        f"({game_type_code.strip()}, '{sport_gebet_code.strip()}', "
        f"'{market_gebet_code.strip()}', '{market_group_name_escaped}')"
    )
 
values_block = ",\n ".join(values_list)
 
query = f"""
SELECT * FROM VALUES
 {values_block}
AS t(game_type_code, sport_gebet_code, market_gebet_code, market_group_name)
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

log.close()

# COMMAND ----------


