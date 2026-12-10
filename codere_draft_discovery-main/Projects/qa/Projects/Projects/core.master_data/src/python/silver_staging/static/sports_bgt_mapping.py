# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, LongType
from datetime import datetime
from utils.logs import Log
from utils import functions_util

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
DST_TABLE = "sports_bgt_mapping"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# TABLAS FUENTE - BGT TICKETS (extracción dinámica de sports)
TABLE_VICTORIA_TICKETS = f"{CATALOG_PREFIX}silver_staging.static.bgt_sports_bet_leg_tickets_victoria"
TABLE_VALENCIA_TICKETS = f"{CATALOG_PREFIX}silver_staging.static.bgt_sports_bet_leg_tickets_valencia"
TABLE_MADRID_TICKETS   = f"{CATALOG_PREFIX}silver_staging.static.bgt_sports_bet_leg_tickets_madrid"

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
# MAGIC ### Create DataFrame

# COMMAND ----------

try:
    log.info(f"START CREATE DATAFRAME FOR {DST_FULL_TABLE_NAME}")
    schema = StructType([
        StructField("sport_bgt_code", LongType(), False), 
        StructField("sport_bgt_name", StringType(), False),
        StructField("dim_sport_id", IntegerType(), True),
        StructField("dim_sport_name", StringType(), True),
        StructField("hash_code", StringType(), True),
        StructField("sport_cdon_type_code", StringType(), True),
        StructField("sport_playtech_code", StringType(), True),
        StructField("familia", StringType(), True)  # CAMPO AÑADIDO
    ])

    data = [
(0, '', 0, 'Desconocido', '2F97FACCA48F9D9FEB8C58106998AB7DF787FFF4', 'ADC', None, 'Otros'),
(113059, 'Basketball_PP', 1, 'Baloncesto', '3F06481F134634DFF1E55CF08A25E061ABA44BF2', 'ADC', 'BASK', 'Deporte'),
(3087781, 'Basketball', 1, 'Baloncesto', 'BC5BD6D536C824968C7D9D3E21EED533CD006CA5', 'ADC', 'BASK', 'Deporte'),
(3087782, 'Soccer', 2, 'Futbol', 'C1C23BBC62851934BE876EF839FEA25F50D58A26', 'ADC', 'FOOT', 'Deporte'),
(3087783, 'Baseball', 3, 'Beisbol', '7D8DA01003A0BDB6C0253DCE4B998B24ECA7D8DB', 'ADC', 'BASE', 'Deporte'),
(3087784, 'Handball', 4, 'Balonmano', '03BE75BC56F59886418F3BB74A2C8D3A742D495B', 'ADC', 'HAND', 'Deporte'),
(3087785, 'Volleyball', 5, 'Voleibol', 'CC982E68B40A59EB8CE2C5229141026833592A51', 'ADC', None, 'Deporte'),
(3087786, 'Tennis', 6, 'Tenis', '3E40ABCF6338F8FE569CB886CDD03A91E10C6222', 'ADC', 'TENN', 'Deporte'),
(3285699, 'Ice Hockey', 7, 'Hockey Hielo', '5A5428CC3740285B5E9B3D14EF95A5C56A75B893', 'ADC', 'ICEH', 'Deporte'),
(10000003, 'Fútbol', 2, 'Futbol', 'B2B719A91DEC0A69A7016B70AB653373B3EF6EEC', 'ADC', 'FOOT', 'Deporte'),
(10000004, 'Basketball', 1, 'Baloncesto', '830C8D24508A949A3E0A586D33BCFAD94FBFF278', 'ADC', 'BASK', 'Deporte'),
(10000009, 'Dardos', 23, 'Dardos', 'E381D627C551F2BCDE5324CD85C6D0DC48601E3E', 'ADC', None, 'Deporte'),
(10000012, 'Greyhound Racing', 8, 'Galgos', '62692C644415749A88194E973A7442A0FBE92FCA', 'AOC', 'GREY', 'Carreras'),
(10000013, 'Handball', 4, 'Balonmano', 'E03A4F32A8B4063321CB0A6C44B04E1BB46FD712', 'ADC', 'HAND', 'Deporte'),
(10000014, 'Horse Racing', 9, 'Caballos', '6D4E472E0A0B13A504792A91787000661D78D6EA', 'AHC', 'HORS', 'Carreras'),
(10000015, 'Ice Hockey', 7, 'Hockey Hielo', 'D4682B0C013D18160295788F62CA2CC522DC9F83', 'ADC', 'ICEH', 'Deporte'),
(10000017, 'Pelota', 10, 'Pelota', 'B2EE78377D1879BF249F938DBB10BD6017C3AAA9', 'ADC', None, 'Deporte'),
(10000022, 'Tennis', 6, 'Tenis', 'BA4924EDC80CD51AF8DADEBB5ED0260338D092CD', 'ADC', 'TENN', 'Deporte'),
(10000023, 'Volleyball', 5, 'Voleibol', '4923CE71B70128B80BAE82AB0A0FB5F02B1AD76D', 'ADC', None, 'Deporte'),
(10000026, 'Fútbol Americano', 13, 'Futbol Americano', 'C6306407C56898661A23A38CA393A5BDDEB99A26', 'ADC', 'AMFO', 'Deporte'),
(10000028, 'Rugby Betradar', 20, 'Rugby', 'FF89F87FC48575B7F716DC2BE629D5A3FDA7A175', 'ADC', None, 'Deporte'),
(10000034, 'Billar', 31, 'Billar', '79B72444501D27759D83B96232F5799368BA8304', 'ADC', None, 'Deporte'),
(10000043, 'Futsal', 11, 'Futbol Sala', 'ABD30E3F97E82776BB165111789A5E46EEEE37DB', 'ADC', None, 'Deporte'),
(10000048, 'Ciclismo', 14, 'Ciclismo', '5305DD15F3DDA71C2F807601B766957F106F22D7', 'ADC', None, 'Deporte'),
(10000054, 'JJ.OO. Londres 2012', 33, 'JJ.OO.', '73C5ABD4EFBEB6A0C2D846F52292C61C3D48FAE3', 'ADC', None, 'Deporte'),
(10000057, 'Voley Playa', 12, 'Voley Playa', 'BE269BFD2944AF9286077F4E0F675C23173411D8', 'ADC', None, 'Deporte'),
(10000065, 'Tennis', 6, 'Tenis', '3836560B147EAE10605FC632394AB6A75A51B018', 'ADC', 'TENN', 'Deporte'),
(10000066, 'Handball', 4, 'Balonmano', '9E679AFF50C105402746C54DFE70711E332C06D7', 'ADC', 'HAND', 'Deporte'),
(10000067, 'Basketball', 1, 'Baloncesto', 'F0C44530F64613BDF8AF52290F50CCC406370E80', 'ADC', 'BASK', 'Deporte'),
(10000068, 'Soccer', 2, 'Futbol', 'A7A64C23F107FBAFBF3F3045D78D6C349E6E1CE5', 'ADC', 'FOOT', 'Deporte'),
(10000069, 'Ice Hockey', 7, 'Hockey Hielo', '780ED2D238246A07012B75639D557A6299090658', 'ADC', 'ICEH', 'Deporte'),
(10000070, 'Volleyball', 5, 'Voleibol', '2235F9AC7520F533F42ECC78114F9D8FF2D662C8', 'ADC', None, 'Deporte'),
(10000071, 'Futsal', 11, 'Futbol Sala', 'B02132AAE226B446C679802EFBDD0CE61A8D220D', 'ADC', None, 'Deporte'),
(10000072, 'Fútbol Americano', 13, 'Futbol Americano', 'F0A83C25D71DDFC21990B5651A570C1D02BCF2A9', 'ADC', 'AMFO', 'Deporte'),
(10000073, 'Cycling', 14, 'Ciclismo', '1CB87B38EF0D9455E518F605F2210FB9FEC43B8C', 'ADC', None, 'Deporte'),
(10000074, 'Motor Sport', 15, 'Motor', '243020461301D1291315657A67B38177618C418E', 'ADC', None, 'Deporte'),
(10000075, 'Béisbol', 3, 'Beisbol', '84F4D40C4CDCFFB385BB8B27AB82AEBCBC0F7B7D', 'ADC', 'BASE', 'Deporte'),
(10000076, 'Fútbol de Reglas Australianas', 16, 'Futbol  Australiano', 'D37CCB248D0229C6461D8E704047C445E161F73F', 'ADC', None, 'Deporte'),
(10000078, 'Traineras', 17, 'Traineras', '17E52A525BC104ED3CAB70717EB3C40329046586', 'ADC', None, 'Deporte'),
(10000079, 'Boxeo', 18, 'Boxeo', '0903B4995A3CCB0C8266747F7FC8635DE3FC3367', 'ADC', None, 'Deporte'),
(10000080, 'Golf', 19, 'Golf', 'A98F6135DFC77330CB4FF6FBD3089ABF5C7B600E', 'ADC', None, 'Deporte'), 
(10000081, 'Rugby Union', 20, 'Rugby', '8C85893498C26AD622B03594AA308DEA1AE41FFD', 'ADC', None, 'Deporte'),
(10000082, 'Billar', 31, 'Billar', '8B2E127C69FA75C748F7256F177A96B9893200FD', 'ADC', None, 'Deporte'),
(10000083, 'Artes Marciales (UFC)', 22, 'Artes Marciales', 'FCA31EA39B8CB76E0906DD9DB267FEBD7F9ED701', 'ADC', None, 'Deporte'),
(10000084, 'Darts', 23, 'Dardos', '17D220DB59EEC9E8DAA32467683B50C86E80D21A', 'ADC', None, 'Deporte'),
(10000088, 'JJ.OO. Invierno Sochi 2014', 33, 'JJ.OO.', 'C790E11D662E40DE412BEC3A6AAAF181E9167906', 'ADC', None, 'Deporte'),
(10000091, 'Oscars 2014', 29, 'Premios Cine', '2C7E26467A5327F70757206A177685006003625E', 'AOC', None, 'Otros'),
(25314673, 'IceHockey (SPIN)', 7, 'Hockey Hielo', 'D0004AFF69F9111C74F1B090030F010E631B1A62', 'ADC', 'ICEH', 'Deporte'),
(25315466, 'Basketball NBA / NCAA', 24, 'Baloncesto NBA', 'A55C5DF81D04AB4CB0A503EFA1A7791533C2E00E', 'ADC', None, 'Deporte'),
(27530083, 'Ice Hockey', 7, 'Hockey Hielo', 'D7669543E664DE13DC92EB2F9526CF37EAFFA4D8', 'ADC', 'ICEH', 'Deporte'),
(27530084, 'Fútbol', 2, 'Futbol', 'E3BD3C8A92398DA4A9B7F5EDDA92D50F2204A6E3', 'ADC', 'FOOT', 'Deporte'),
(27530085, 'Handball', 4, 'Balonmano', 'A7302AA6673E5A7963056A82535AB7F0EFA7A0CD', 'ADC', 'HAND', 'Deporte'),
(27530086, 'Basketball', 1, 'Baloncesto', 'FA9F7F44164446503D0E09F9717906573DD2FFED', 'ADC', 'BASK', 'Deporte'),
(27530087, 'Volleyball', 5, 'Voleibol', 'E422A1AAC8D1802C130868529F90E6B340ED54C6', 'ADC', None, 'Deporte'),
(27530088, 'Futsal', 11, 'Futbol Sala', 'F9104234F62375BE1CBF0611D5BAA0136A6A4199', 'ADC', None, 'Deporte'),
(27530089, 'Tennis', 6, 'Tenis', '7237F37405806165C2D64A1EDC7668E7141B7FFF', 'ADC', 'TENN', 'Deporte'),
(27559838, 'Snooker', 31, 'Billar', '294273CDA321C151671F393192F18288CAAEF722', 'ADC', None, 'Deporte'),
(27580132, 'Darts', 23, 'Dardos', '8A0844089F50A93C72B7F9D64B23D17CEDD3898D', 'ADC', None, 'Deporte'),
(27593927, 'Rugby Union', 20, 'Rugby', '99A6AC8884BA26A221AF05D0B6959BC015A8CE76', 'ADC', None, 'Deporte'),
(27597988, 'Tennis', 6, 'Tenis', '3C27A75264527A78B7991BDDF02801DF53856B4B', 'ADC', 'TENN', 'Deporte'),
(27598023, 'Handball', 4, 'Balonmano', 'B166D444227D368AB8A2D60D159C6CE5C1EC1A1E', 'ADC', 'HAND', 'Deporte'),
(27598227, 'Soccer', 2, 'Futbol', '391C66F850BE00FBBFB2A0FE0982D1A16D523259', 'ADC', 'FOOT', 'Deporte'),
(27598365, 'Basketball', 1, 'Baloncesto', '4BB29165F0EF7408DFAE7B59643DBA3434768000', 'ADC', 'BASK', 'Deporte'),
(27598366, 'Fútbol sala', 11, 'Futbol Sala', '4A3023AB5B8CD09E2245D80CA1443EF44A27874A', 'ADC', None, 'Deporte'),
(27598991, 'Ice Hockey', 7, 'Hockey Hielo', 'DA6B41759B3B7CFE4A514FC74759CD5B684ADEF6', 'ADC', 'ICEH', 'Deporte'),
(27604883, 'Rugby', 20, 'Rugby', '5ED6ED6380A1F799695BB520BF19E26E3D46C2B1', 'ADC', None, 'Deporte'),
(27605755, 'Volleyball', 5, 'Voleibol', '10EDB7E0803AD171BB54079DC83AC25DC324E2B8', 'ADC', None, 'Deporte'),
(28079219, 'Snooker', 31, 'Billar', '14C9C3EA60796D72C0193BAFA0A2891EFFF2303D', 'ADC', None, 'Deporte'),
(28086494, 'Dardos', 23, 'Dardos', '91D59D07E576E98E8232AC5764D9956BBC088B39', 'ADC', None, 'Deporte'),
(28293688, 'Béisbol', 3, 'Beisbol', '1C76AA8B658DCDCB72DB2887FAA449507456B157', 'ADC', 'BASE', 'Deporte'),
(28296310, 'Motorsport', 15, 'Motor', 'C6D386C06FF780703BC071D2287CABA462CBC1FA', 'ADC', None, 'Deporte'),
(28567638, 'Fútbol australiano', 16, 'Futbol  Australiano', 'A92523815301F86130A1099606B1CB0D1ED3112B', 'ADC', None, 'Deporte'),
(28567639, 'Fútbol americano', 13, 'Futbol Americano', '6758E3CE184BC379C7A17601D0CEA9EF22FCFB01', 'ADC', 'AMFO', 'Deporte'),
(28910691, 'Voley Playa', 12, 'Voley Playa', '9395D8C0BEED5BB7BB491E8C6407AA7269929668', 'ADC', None, 'Deporte'),
(30351095, 'Béisbol', 3, 'Beisbol', '9F3F9CA6AC61DFBB72F5C8DACE07FC1EF5562D24', 'ADC', 'BASE', 'Deporte'),
(43605754, 'Béisbol MLB', 3, 'Beisbol', '2B0F2DDF21E90EF549BFC9305AA9BB439B043E85', 'ADC', 'BASE', 'Deporte'),
(48854597, 'Badminton', 25, 'Badminton', '2B7FE84C49AB56F60A7C4C02B96AFFF8627B5D23', 'ADC', None, 'Deporte'),
(48854601, 'Bádminton', 25, 'Badminton', '3158BFC032153D542D682637608FFC86471AF1AB', 'ADC', None, 'Deporte'),
(57269297, 'Basketball', 1, 'Baloncesto', '9C3CD8F091DE63D38875BDC3F2B050F1FA8C6928', 'ADC', 'BASK', 'Deporte'),
(57269298, 'Tennis', 6, 'Tenis', '5B6B4BD15025C22E9F79911B922DE1976B7EAE6E', 'ADC', 'TENN', 'Deporte'),
(57269299, 'Handball', 4, 'Balonmano', '8D9FDCB54B1EBC3D30015322630B38BCBBCDBF32', 'ADC', 'HAND', 'Deporte'),
(57269300, 'Soccer', 2, 'Futbol', '66BDEEE81F304C79F383E40C4979EA1A37E43FF0', 'ADC', 'FOOT', 'Deporte'),
(57269368, 'Volleyball', 5, 'Voleibol', '15B5DACF63D46089EB37C96BDBD3916525CD3C65', 'ADC', None, 'Deporte'),
(57269685, 'American Football', 13, 'Futbol Americano', '2A59A2C16FC47B4D40D59D4B749050730F808345', 'ADC', 'AMFO', 'Deporte'),
(57273149, 'Rugby', 20, 'Rugby', 'A563E6D399BE58D88D740899DAFC438E9BB8CB50', 'ADC', None, 'Deporte'),
(57294865, 'Ice Hockey', 7, 'Hockey Hielo', '93538F63D9AEAED474D68493929EE6A188FA59E3', 'ADC', 'ICEH', 'Deporte'),
(57917069, 'Snooker', 31, 'Billar', 'D74ECFFE9077A27997A42137DAF4DF6693AB1853', 'ADC', None, 'Deporte'),
(58585729, 'Rugby', 20, 'Rugby', '2302039A967B22D6E061B2C8A114306651C7D789', 'ADC', None, 'Deporte'),
(58783262, 'Badminton', 25, 'Badminton', '9785CBF8787B1D39B5FF4C3CC0C8EE2449621629', 'ADC', None, 'Deporte'),
(59330190, 'Fútbol americano', 13, 'Futbol Americano', 'D4A75D46981B9BE31823F7DEDC1215721D5ABC2C', 'ADC', 'AMFO', 'Deporte'),
(67661085, 'Fútbol americano NFL / NCAA', 13, 'Futbol Americano', '79D055A59D7D831702CD248C684FC762EA4B430E', 'ADC', 'AMFO', 'Deporte'),
(80350034, 'Caballos', 9, 'Caballos', 'FD492EB27BB30D5A4FC062302625493F9F43E783', 'AHC', 'HORS', 'Carreras'),
(80350913, 'Greyhounds Racing', 8, 'Galgos', '0EA6814168C8E16504DF374BC2544CCB1C0BAECC', 'AOC', 'GREY', 'Carreras'),
(87966094, 'Traineras', 17, 'Traineras', '1E6E6E52840A255CF657448104B1279AA09A984D', 'ADC', None, 'Deporte'),
(89110473, 'Pelota', 10, 'Pelota', '52C2866017C47305202DBE55C54C4B15FFBA5610', 'ADC', None, 'Deporte'),
(103842740, 'Volleyball', 5, 'Voleibol', 'CB0DFCF8F0CF27A2A9A4B4DB017F6DE14EBD0402', 'ADC', None, 'Deporte'),
(103842744, 'Ice Hockey BGI', 7, 'Hockey Hielo', '066F7B72CEF43A6B9A0356BBDB244BF4ADEC5EDD', 'ADC', 'ICEH', 'Deporte'),
(103843131, 'Basketball', 1, 'Baloncesto', 'D81253B300D495DAEF6161E21B3A6F33F8318E3C', 'ADC', 'BASK', 'Deporte'),
(103843409, 'Fútbol', 2, 'Futbol', '981C5CA3A7A94BBE33B0E332498DBBF81F121792', 'ADC', 'FOOT', 'Deporte'),
(103850025, 'Handball', 4, 'Balonmano', '702FA3BEAFCFE626563AE4D804019ABCAA3A6407', 'ADC', 'HAND', 'Deporte'),
(103860584, 'Fútbol Americano', 13, 'Futbol Americano', 'BBC5C33E69FC9E4FC11F54666C55B1B9698B3FD5', 'ADC', 'AMFO', 'Deporte'),
(104622725, 'Horse Racing', 9, 'Caballos', 'A23FB45C396916C19D1ABA5C77F95BC98B32DEA4', 'AHC', 'HORS', 'Carreras'),
(104622726, 'Greyhounds Racing', 8, 'Galgos', '156C4E22EA53B780C7C0A1BAE0903841812F3382', 'AOC', 'GREY', 'Carreras'),
(105631900, 'Darts', 23, 'Dardos', 'FD6C29F298A5E5D1BDF74D1C2F12BB6BA8499469', 'ADC', None, 'Deporte'),
(105638718, 'Rugby Union BGI', 20, 'Rugby', '1FEBE4D171159E034366709A6D011A324A536A3E', 'ADC', None, 'Deporte'),
(105640691, 'Snooker', 31, 'Billar', '7097525E03DDDD1F743DCC68DFC8B909A176813F', 'ADC', None, 'Deporte'),
(105844399, 'Tennis', 6, 'Tenis', '66E3E9D01FBEFF29D4A3CB140093A630BA90D051', 'ADC', 'TENN', 'Deporte'),
(110073694, 'Béisbol', 3, 'Beisbol', '46E8262F9580294A76375A69B62A55A0E80B3F80', 'ADC', 'BASE', 'Deporte'),
(110092182, 'Motor', 15, 'Motor', 'F8EA36FE0FCCB8DCE9519350766BC1D00D801B52', 'ADC', None, 'Deporte'),
(110796875, 'Boxing BGI', 18, 'Boxeo', '6F5B8F5A904614785FB8443975B563CD2ACF2060', 'ADC', None, 'Deporte'),
(112454275, 'Futsal', 11, 'Futbol Sala', '05F7CE5547E93C5EDB59A077147611FBD664CC28', 'ADC', None, 'Deporte'),
(112465864, 'Martial Arts/UFC BGI', 22, 'Artes Marciales', 'CED699F17EBD56392ECC1422D623225261080AA7', 'ADC', None, 'Deporte'),
(119783337, 'Cricket', 32, 'Cricket', '5E0B611F46094E0EF276D3935FC92D38842A6239', 'ADC', None, 'Deporte'),
(125458694, 'Fútbol Reglas Australianas', 16, 'Futbol  Australiano', '0A93B8FC46604928FC3A866FE83D4818CB694C59', 'ADC', None, 'Deporte'),
(126782949, 'Golf', 19, 'Golf', 'DBB840850B4B516D79D129F4FD016F6F8BD3AB14', 'ADC', None, 'Deporte'), 
(164020630, 'Boxing', 18, 'Boxeo', '247ECCE5D1F9F632D14288762BABA210DA013275', 'ADC', None, 'Deporte'),
(179708660, 'Fútbol', 2, 'Futbol', '910887E43C55E824091CE47BB68DB2DF44A6CAAE', 'ADC', 'FOOT', 'Deporte'),
(180856913, 'Cycling', 14, 'Ciclismo', '4F1BFFD926031643D78ED109BF885D551078494C', 'ADC', None, 'Deporte'),
(195042019, 'Test Mundial', -1, 'No es deporte', '83C941ED8372CEBC9C51ED5823C46686192CEDB4', None, None, 'Otros'),
(195156471, 'Apuestas Anticipadas', -1, 'No es deporte', 'C97C643C9FAF307B4199C654396540A78BD45FBA', 'ADC', None, 'Otros'),
(196014554, 'Apuestas Especiales', 39, 'Apuestas Especiales', 'DD99726F87186B0EB9D97DD6BD96D41219EEC43E', 'ADC', 'SPEC', 'Deporte'),
(208278125, 'Baseball [SPIN]', 3, 'Beisbol', '00AAD4ECF0043FD3883CA21DADE55BFA5A317725', 'ADC', 'BASE', 'Deporte'),
(250499237, 'Loterias', 26, 'Loterías', '2C2D9A22EB9A4D2B7F0084536332E7514EE41164', 'AOC', None, 'Otros'),
(255473898, 'Mejora la linea (backup)', -1, 'No es deporte', 'C766D299A3B0968C766FC2CEB45426A67823C09F', None, None, 'Otros'),
(268606253, 'Artes Marciales (UFC)', 22, 'Artes Marciales', '79C1FCA42F4D626193489F1378CA7F70375B9D36', 'ADC', None, 'Deporte'),
(307167577, 'Mejora tu premio', -1, 'No es deporte', 'FC7223B4B8928301AA8C15BAFAAD4BCFE2CC3632', None, None, 'Otros'),
(317418265, 'Basura', -1, 'No es deporte', 'ECCABE757A46AB47A52D1870178001A4FCE7D783', None, None, 'Otros'),
(317459113, 'Mejora la linea', -1, 'No es deporte', 'E8A625497544701AFA678342538441C0A5F03420', None, None, 'Otros'),
(330251714, 'Lotteries', 26, 'Loterías', '06B672E581457F81D7282B39D408CC79718DF645', 'AOC', None, 'Otros'),
(358476322, 'Fútbol', 2, 'Futbol', '5A4B9712F5C8FC455725AFE409E3F80231DB7082', 'ADC', 'FOOT', 'Deporte'),
(358491475, 'Tennis', 6, 'Tenis', '5622CA0441528DEEBB05BDC408DA45C0899AF8BA', 'ADC', 'TENN', 'Deporte'),
(358491733, 'Handball', 4, 'Balonmano', 'B77BB8315A610A2CD9939EF3D3C78C6CD4718228', 'ADC', 'HAND', 'Deporte'),
(358491795, 'Basketball', 1, 'Baloncesto', '3E54BEBE1AEED6A5FFB0AC2DCD97EDBC8D01EDCE', 'ADC', 'BASK', 'Deporte'),
# (358491926, 'Béisbol', 3, 'Beisbol', '812B84834F6F064020BEED535FD5F294492C7CC7', 'ADC', 'BASE', 'Deporte'),
(358491926, 'Béisbol ', 3, 'Beisbol', '2C730ECB076513771D204E4F7CB0F08BB95552DE', 'ADC', 'BASE', 'Deporte'),
(358492113, 'Fútbol Americano', 13, 'Futbol Americano', 'A54FA99967AB482B4316E89D9BCE2AB21DEA7AAC', 'ADC', 'AMFO', 'Deporte'),
(358492188, 'Ice Hockey', 7, 'Hockey Hielo', '3CBEC05612D2CAB249AF11B21E845681AF9D75EE', 'ADC', 'ICEH', 'Deporte'),
(358492244, 'Motorsport', 15, 'Motor', 'B181AB456653F7E2F9BC2B1EC1882D2E96E93D4B', 'ADC', None, 'Deporte'),
(358492274, 'Rugby Union', 20, 'Rugby', 'BC60FB4050125E857F2F044B29B69EE76CB3DBE5', 'ADC', None, 'Deporte'),
(358531177, 'Fútbol', 2, 'Futbol', 'C4A9AF572C60A84B9FCC8CA097EACB91B6708AB8', 'ADC', 'FOOT', 'Deporte'),
(377374333, 'Golf', 19, 'Golf', 'A770CD797E2C21FE60BD5BA0E7078EC7A4530C0B', 'ADC', None, 'Deporte'), 
(424395287, 'Ciclismo', 14, 'Ciclismo', '84C03D5746413E55BF411D75EA54BF5F60438EBE', 'ADC', None, 'Deporte'),
(431380307, 'E-Sports', 27, 'E-Sports', '1A7188EB7CDD00E984B4FEC90A99270B9834F1F8', 'AOC', 'ESPS', 'Deporte'),
(494817928, 'Football', 2, 'Futbol', '73CF3AFFB8D0CB97AD21E5B3F6487596F83B552A', 'ADC', 'FOOT', 'Deporte'),
(513709307, 'Boxing', 18, 'Boxeo', '21BF37BC188608B1A6A05E984C9F19E7E41B1D3A', 'ADC', None, 'Deporte'),
(531366636, 'Horse Racing', 9, 'Caballos', '471610A98799ECCE03C150C9255B9C0272ED5D52', 'AHC', 'HORS', 'Carreras'),
(554541200, 'Politics', 28, 'Politica', '990D44B3F5933404085420CFB8484FEA3E393B1B', 'AOC', None, 'Otros'),
(568866684, 'Basketball', 1, 'Baloncesto', '2482C9DC6E564AE624EADF511763475CC7573CC0', 'ADC', 'BASK', 'Deporte'),
(576754575, 'eSports', 27, 'E-Sports', 'F6E0F2AF3861A02A0C3EBB58BD93CA276DF30BC5', 'AOC', 'ESPS', 'Deporte'),
(600263679, 'MMA', 22, 'Artes Marciales', '1190EC46A00BE8237498CE81D2CABC6262937685', 'ADC', None, 'Deporte'),
(610916844, 'Futsal', 11, 'Futbol Sala', '5168A9BF427A3EABDE023F90D5A0CEC674746141', 'ADC', None, 'Deporte'),
(611540716, 'Entertainment', 29, 'Premios Cine', '2FE65309F9B7AA7DB53EA73A297F048C0F607DA5', 'AOC', None, 'Otros'),
(612326564, 'Música', 30, 'Musica', '1CF0F33F1954B036093D15804327C7F3EC570609', 'AOC', None, 'Otros'),
(630449954, 'Voley playa', 12, 'Voley Playa', 'F5B7A272BC609DB86803EBB53018B05CE62773C2', 'ADC', None, 'Deporte'),
(639546903, 'Bádminton', 25, 'Badminton', 'CAAB2875F522AADB6AE87FB58710E0F4B52246A3', 'ADC', None, 'Deporte'),
(687413374, 'Especiales de Caballos', 9, 'Caballos', '809040AFCDBE98D7724ED2750E062F026D05ECB6', 'AHC', 'HORS', 'Carreras'),
(728585336, 'NumbersBetting', 26, 'Loterías', '526C1F37FF14089ED1017E09F550E898DC97CC28', 'AOC', None, 'Otros'),
(748855001, 'Horse Race', 9, 'Caballos', 'C91A33DD40272CABA0C3ABC533A2C4784E5569D6', 'AHC', 'HORS', 'Carreras'),
(748855243, 'Greyhound Race', 8, 'Galgos', '2ABFC62659D891BF77CCB993862615E0C57CDD50', 'AOC', 'GREY', 'Carreras'),
(751537550, 'Mundial Atletismo 2022', 33, 'JJ.OO.', '08B7CDDAB9BB1A345658757629FD7E8525546B45', 'ADC', None, 'Deporte'),
(766312021, 'Voleibol', 5, 'Voleibol', 'E1CF44EC756A1CA3CAB33EA3DA2AFD09FF2F04BA', 'ADC', None, 'Deporte'),
(775900206, 'Tenis de mesa', 34, 'Tenis de mesa', '69359603E85C4AE64DA5FAAE8BC65450146444C2', 'ADC', 'TABL', 'Deporte'),
(953107375, 'Especiales de Caballos', 9, 'Caballos', 'E45580CBD38100A2895D53A74EEBF363059AF029', 'AHC', 'HORS', 'Carreras'),
(973767643, 'Béisbol', 3, 'Beisbol', '3CF76EDD20156624AE18671F545A7203CEAB2C92', 'ADC', 'BASE', 'Deporte'),
(976498133, 'Basketball', 1, 'Baloncesto', '43F048B0CD8786941512D20576A806259620656A', 'ADC', 'BASK', 'Deporte'),
(1019145263, 'NumbersBetting', 26, 'Loterías', '526C1F37FF14089ED1017E09F550E898DC97CC28', 'AOC', None, 'Otros'),
(1025083526, 'Fútbol Americano', 13, 'Futbol Americano', 'B075C6FCE0D385FC47B913C11BD018EB035A3E11', 'ADC', 'AMFO', 'Deporte'),
(1161025470, 'World Lottery', 26, 'Loterías', '025DE85E75E6983C44197F73AA92CE1E691E6AE3', 'AOC', None, 'Otros'),
(1167879600, 'Ice Hockey', 7, 'Hockey Hielo', '6CDA9FBB74BB9EC2AD3ED9F6463C747196C4E3DF', 'ADC', 'ICEH', 'Deporte'),
(1205228440, 'Snooker', 31, 'Billar', 'AB0834FABC55A172A104B384B38F208DF96CE92F', 'ADC', None, 'Deporte'),
(1209527664, 'Especiales JJ.OO Pyeongchang 2018', 33, 'JJ.OO.', 'D7F803AEC39973468B3E9B8347F4947EEC3C72B8', 'ADC', None, 'Deporte'),
(1210297879, 'Bádminton', 25, 'Badminton', 'CFA68805D361B953C5A5159BF141C49D9F8B7C23', 'ADC', None, 'Deporte'),
(1216752696, 'Caballos Virtuales', 35, 'Caballos Virtuales', 'FD621E42D7690D391C369C424B7A2858DBF99F9D', None, None, 'Carreras'),
(1216752698, 'Galgos Virtuales', 37, 'Galgos Virtuales', '8BB9876D5CFE28BC6C3B53A5AFFD4A9D547E754D', None, None, 'Carreras'),
(1216752704, 'Virtual Football', 36, 'Fútbol Virtual', 'B4DED34D9DD5529ABB20B3664F425E749309A269', None, None, 'Deporte'),
(1403151398, 'Baloncesto 3x3', 1, 'Baloncesto', '057E666E8DF62CDAE49A8DDA6F4B4D4A41BA5B91', 'ADC', 'BSK3', 'Deporte'),
(1528799824, 'eSports', 27, 'E-Sports', '6C23695A81F76A1ACF7B870C9E2D4A0F7811DE65', 'AOC', 'ESPS', 'Deporte'),
(1585403422, 'Horse Racing', 9, 'Caballos', 'CA6BD2E0C2C6B27D9F87EEE276B5A568B4C14980', 'AHC', 'HORS', 'Carreras'),
(1585403530, 'Greyhounds Racing', 8, 'Galgos', 'E206554DB3D4C786E2D60D366FFFB4D14E11CD1B', 'AOC', 'GREY', 'Carreras'),
(1653988042, 'Tir de Fona', 38, 'Tir de Fona', 'C0B5231F544E56AF2B641020BC5B7BDED7B2AF54', 'ADC', None, 'Deporte'),
(1658687528, 'RugbyUnion', 20, 'Rugby', 'B8F6E3DB8081DF754587A396E6A1843914972B66', 'ADC', None, 'Deporte'),
(1677154934, 'Darts', 23, 'Dardos', '2D6D62D41E6BC234B8B53D987B9D886DD533FA13', 'ADC', None, 'Deporte'),
(1692838445, 'Pelota', 10, 'Pelota', '118D83B2A41408CDE5A1BCF1AB5464FA4350C55F', 'ADC', None, 'Deporte'),
(1712685562, 'Dardos', 23, 'Dardos', '69D7773F6AD5B6E082A0523F00E6D984A7DE3E36', 'ADC', None, 'Deporte'),
(1844138800, 'Cuotas Especiales', 40, 'Cuotas Especiales', '80001CD0CB4DC007CA0DAC183FAC30B9D8E46AD6', 'ADC', None, 'Deporte'),
(2053080510, 'Martial Arts (UFC/MMA)', 22, 'Artes Marciales', 'F674EBC282DC77F6D506B042CDA31AEA6B95E5FC', 'ADC', None, 'Deporte'),
(2332587053, 'Greyhounds SIS', 8, 'Galgos', 'DF56B224C450B0921C61F791C211B6756D37783D', 'ADC', 'GREY', 'Carreras'),
# (2332587053, 'Greyhounds (SIS)', 8, 'Galgos', '58CEC57E4BC744B37D1F4DD1DBE9995FFC5E3C8F', 'ADC', 'GREY', 'Carreras'),
(2332822764, 'Horse Racing (SIS)', 9, 'Caballos', '17D9B0055FF7F7E9F12C2C804554905279D3444F', 'ADC', 'HORS', 'Carreras'),
(2334959444, 'MixedMartialArts', 22, 'Artes Marciales', 'A845CE331DDEB6AC3CDDFA6AF14303D43BFB8CF3', 'ADC', None, 'Deporte'),
(2694535064, 'Rugby League', 20, 'Rugby', '89A4E80BD3C88F1D3049390458538B0E447C5E73', 'ADC', None, 'Deporte'),
(2694818492, 'Tenis de mesa', 34, 'Tenis de mesa', '17865779CF811E8A83D34F6BFDBB68C54F60A90A', 'ADC', 'TABL', 'Deporte'),
(2695141165, 'Bowls', 41, 'Bolos', 'DF64BF310F07842CF71684431B2DAFAC18B23A4B', 'ADC', None, 'Deporte'),
(2697533971, 'Baloncesto', 1, 'Baloncesto', 'CA6C146E1530B58E1DA2E8AD1FA9F8E9F1E8C2BB', 'ADC', 'BASK', 'Deporte'),
(2701201094, 'Tenis de mesa', 34, 'Tenis de mesa', '95A8199F9C9E4F4AE532B91666F3C03B67E5FB6B', 'ADC', 'TABL', 'Deporte'),
(2718484659, 'eSports FIFA', 27, 'E-Sports', '781B445CA75A91312A7FB69E93CECD69EC8B140A', 'AOC', 'ESPS', 'Deporte'),
(2727238200, 'FIFA', 27, 'E-Sports', '794BA4F94477D8E408A4D70BC8BAB1EF6B96A07A', 'AOC', 'ESPS', 'Deporte'),
(2747149647, 'Squash', 46, 'Squash', '0', 'ADC', None, 'Deporte'),
(2817453298, 'Fútbol N3', 2, 'Futbol', '9D27ACA04274572D6909275AD86506B18BC72D7B', 'ADC', 'FOOT', 'Deporte'),
(2819729850, 'Fútbol Americano', 13, 'Futbol Americano', 'C64C6488B3C58BAEBE6EEF619CA98F773659879D', 'ADC', 'AMFO', 'Deporte'),
(2819832394, 'Badminton', 25, 'Badminton', '1F988611B374A20049D0DCCDF0B26B62691B8CD2', 'ADC', 'BADM', 'Deporte'),
(2819833156, 'Béisbol', 3, 'Beisbol', '1E1343787CA8C4F0DEA0E05A3393E33DC3A20BC2', 'ADC', 'BASE', 'Deporte'),
(2819833466, 'Basketball', 1, 'Baloncesto', '459DE749B973FCD2A04AE1F624480DE1FA0498C5', 'ADC', 'BASK', 'Deporte'),
(2819834083, 'Fútbol Playa', 45, 'Futbol Playa', '46B3C1FF8315999B7F80A771E74D83FD278E2B05', 'ADC', None, 'Deporte'),
(2819834383, 'Bolos', 41, 'Bolos', '0', 'ADC', 'BOWL', 'Deporte'),
(2819834727, 'Boxing', 18, 'Boxeo', '226A6BA0C7B07AB59612AC5C3AE8E9098432DC8A', 'ADC', 'BOXI', 'Deporte'),
(2819835481, 'Curling', 50, 'Curling', 'A21845224733AC7782DE217DA6D114233AC1AC8C', 'ADC', 'CURL', 'Deporte'),
(2819835976, 'Cycling', 14, 'Ciclismo', '3C1DE7F4F7DA29244AB64BBA0C68AD4358F15C9C', 'ADC', 'CYCL', 'Deporte'),
(2819836513, 'Darts', 23, 'Dardos', '5B5B2A002F4A9E6EAD422833A1638C132FA2088E', 'ADC', 'DART', 'Deporte'),
(2819839149, 'Futsal', 11, 'Futbol Sala', '4F587FFE4D82F7721892143F1EAB0D676FCFD8E4', 'ADC', 'FUTS', 'Deporte'),
# (2819839150, 'Golf', 19, 'Golf', 'FA708AF60F39D8B9588BE1C7F4318CCC4ED9EF88', 'ADC', 'LF', 'Deporte'),
(2819839150, 'Golf', 19, 'Golf', 'FA708AF60F39D8B9588BE1C7F4318CCC4ED9EF88', 'ADC', 'GOLF', 'Deporte'),
(2819843470, 'Handball', 4, 'Balonmano', '5D8CDA6C825117E3DD39F759D6DFCB6B56F41D19', 'ADC', 'HAND', 'Deporte'),
(2819844476, 'Hockey Hierba', 43, 'Hockey Hierba', '74C0F3D070D74BDA4066E31975931562D1597428', 'ADC', None, 'Deporte'),
(2819844477, 'Ice Hockey', 7, 'Hockey Hielo', 'B993D1AA23738BDC136196D42497F4A5F8648DB6', 'ADC', 'ICEH', 'Deporte'),
(2819844672, 'MMA', 22, 'Artes Marciales', 'DF1E5AE84BB4948CBCA9217940DFC1145768FCDC', 'ADC', 'MMAF', 'Deporte'),
(2819844959, 'Rugby League', 20, 'Rugby', '98A75809B4497D16581AAA814ECE95D85D88B7F9', 'ADC', None, 'Deporte'),
(2819845283, 'Rugby Union CMO', 20, 'Rugby', '68A7783504602063055195151F299C14ED8686A1', 'ADC', 'RUGU', 'Deporte'),
(2819845644, 'Snooker', 31, 'Billar', '7A773942133095A6345EA7C1AC7F9C4571B2E5E6', 'ADC', 'SNOO', 'Deporte'),
(2819846080, 'Squash', 46, 'Squash', 'E513C59B0E983AF7798B7CAECE332C9DFF1E1B01', 'ADC', None, 'Deporte'),
# (2819846300, 'Tenis de mesa', 34, 'Tenis de mesa', 'E1D769A3BD1EEE32EC2558B88AA0A9C12BA13CCB', 'ADC', 'TABL', 'Deporte'),
(2819846300, 'Tenis de Mesa', 34, 'Tenis de mesa', 'DEE73CED465CF43B728C3745B112517DB4445891', 'ADC', 'TABL', 'Deporte'),
(2819846742, 'Tennis', 6, 'Tenis', '01FD0FC622098D2E5B78D2294EE5113A4AC24919', 'ADC', 'TENN', 'Deporte'),
(2819853525, 'Volleyball', 5, 'Voleibol', '5C4400C9B09A2AEA0C9F20F06BC0CF27528C3FA0', 'ADC', 'VOLL', 'Deporte'),
(2819853962, 'Waterpolo CMO', 44, 'WaterPolo', 'D3D84E50429B9223AAF1E12CD91119B24CA9F828', 'ADC', None, 'Deporte'),
(2886166039, 'Voley Playa', 12, 'Voley Playa', 'B28D4E0BC7F7AD80B617DCCCC88DF8BE508F66B8', 'ADC', 'BCHV', 'Deporte'),
(2886167181, 'Motor Sport', 15, 'Motor', 'C228FD656370EFD836266DB56A889914B66375B0', 'ADC', 'MOTO', 'Deporte'),
(2886176645, 'Fútbol Reglas Australianas', 16, 'Futbol  Australiano', '29835AD1B674ADC44237F71078ACE8A4748C985E', 'ADC', 'AUFL', 'Deporte'),
(2886177137, 'eSports', 27, 'E-Sports', '72D34EC01DF5430DE869EB41DA3D2346C51ED63F', 'ADC', 'ESPS', 'Deporte'),
(3029551222, 'Pelota', 10, 'Pelota', '0', 'ADC', 'PELO', 'Deporte'),
(3066752408, 'Atletismo', 49, 'Atletismo', '8D501680FE8430E999A211408F6C8B870401B674', 'ADC', 'ATHL', 'Deporte'),
# (3066752522, 'Entertainment', 29, 'Premios Cine', '3F972538EBA4ACC0C1F322999BC28825ED5C66A8', 'AOC', None, 'Otros'),
(3066752522, 'Entretenimiento', 29, 'Premios Cine', 'CCC6EEAFB3227327A706D504598FD549E8E7AA43', 'AOC', 'TVEN', 'Otros'),
# (3066752588, 'Politica', 28, 'Politica', '07293ACC5350C5D37271828AA0E3AFC76F3AC93C', 'ADC', 'POLI', 'Otros'),
(3066752588, 'Política', 28, 'Politica', '92B61AE47846B97B38A91BAC8EAF4D2D743133E7', 'ADC', 'POLI', 'Otros'),
(3066759412, 'JJ.OO. París 2024', 33, 'JJ.OO.', 'DA7DE356A6BFDEC53FBD95A148565D3A9827C1D2', 'ADC', None, 'Deporte'),
(3066759674, 'Special Bets', 39, 'Apuestas Especiales', '87F2191FB2E1677CF5D61CA364DAF239DE2D585D', None, None, 'Deporte'),
(3167808091, 'Ajedrez', 42, 'Ajedrez', '0', 'ADC', None, 'Deporte'),
(3167818937, 'Música', 30, 'Musica', 'F147B95972697A86BC0DF3B8993F7F18D89B6E9F', 'ADC', 'MUSI', 'Otros'),
(3167819591, 'Vela', 48, 'Vela', '0', 'ADC', None, 'Deporte'),
(3167819880, 'Natación', 51, 'Natación', '7E7C014FCEA9BB79AB4A19873F6B49579A7424BD', 'ADC', 'SWIM', 'Deporte'),
(3167820488, 'Premios Oscars', 29, 'Premios Cine', '0', 'AOC', 'TVEN', 'Otros'),
(3186032667, 'eSports Sports', 27, 'E-Sports', 'AEB64B123EE9A04A15D244309CA0D78D6DA44B54', None, 'ESPS', 'Deporte'),
(3327732891, 'Basketball 3x3', 1, 'Baloncesto', 'AE92BD96E01D38759B54660D3E96D35F140E430E', 'ADC', 'BASK', 'Deporte'),
(3498978456, 'Greyhounds (XBnet ES)', 8, 'Galgos', '2DA66C875F7E5027A3030F6E2A4A7C9DC6CC78D7', None, None, 'Carreras'),
(3498979617, 'Horse Racing (XBnet ES)', 9, 'Caballos', '224EC3C0B801F36F4FD90DF54BF05F4FE2BBF35E', 'AHC', 'HORS', 'Carreras'),
(3498979889, 'Horse Racing (ARC)', 9, 'Caballos', '546C4156E8BFC5F36119CE25ED0AAEB40E737728', 'AHC', 'HORS', 'Carreras'),
(3498980385, 'Greyhounds (ARC)', 8, 'Galgos', 'B34DA45FF47127E2893544E6F46ADEAFC1E5C2A4', 'AOC', 'GREY', 'Carreras'),
(3933957981, 'Pádel', 47, 'Padel', '1B3030713C89D876D06A3B34C34413B35B1B5258', 'ADC', None, 'Deporte'),
(4408363621, 'Snooker', 21, 'Snooker', '54CF81CD8A78305F5AF7AAF856B237C917064395', 'ADC', None, 'Deporte'),
(6587332242, 'Cine/TV', 29, 'Premios Cine', '034AB940E319A71F6DA2286BE782CE875AA33DAF', 'AOC', 'TVEN', 'Otros'),
(7359648652, 'GTS Matchday', 36, 'Fútbol Virtual', '806A5914CCA3069C808B85252D4B702C2FFE520D', None, None, 'Deporte'),
(7393461212, 'eSports Deportes', 27, 'E-Sports', 'F94EFD74DC97A31ED475ABC93E0A2E425FC1E236', 'AOC', 'ESPS', 'Deporte'),
(7711256644, 'Fútbol Virtual', 36, 'Fútbol Virtual', '10CA8765BD7AB480C02D182E980A428E0B52CD94', None, None, 'Deporte'),
(7711281996, 'e-Basket', 27, 'E-Sports', 'C9B534BDEBDAC42ACA1CC185A9C5209CF00636FF', 'AOC', 'ESPS', 'Deporte'),
(9165958470, 'Pádel', 47, 'Padel', '508623B283C287CEC72BFC80C216DF9B1B0EE93D', 'ADC', 'PADE', 'Deporte'),
(9547776447, 'Fútbol N1', 2, 'Futbol', 'D044B5660BB5150ED27F32A05E9E7B46863060CB', 'ADC', 'FOOT', 'Deporte'),
(9553177903, 'Fútbol N2', 2, 'Futbol', 'A914EDC00E38724A778BBD017694E7731C14253D', 'ADC', 'FOOT', 'Deporte'),
# (9553233117, 'Fútbol NX', 2, 'Futbol', '4B5D26D61D70694ECBDDDA75D6F5B4F54A9035E2', None, None, 'Deporte'),
(9553233117, 'Fútbol Outrights (+ NX)', 2, 'Futbol', 'F5C3AA52C9AC12525556157DAE23614955EFBD83', None, None, 'Deporte'),
(9612775584, 'Baloncesto N1', 1, 'Baloncesto', '9D9ED89865FC6F46CAB1869983B1698B828C8514', 'ADC', None, 'Deporte'),
(10043800914, 'Horse Racing (NB)', 9, 'Caballos', '2C35568F587FEEDE8967057130FD20F910429E8C', 'AHC', 'HORS', 'Carreras'),
(4327077813, 'Greyhounds (TOTE)', 8, 'Galgos', 'ADC4E3DA4DC4E946F0E714B075F4D13D63B65C4D', 'ADC', 'GREY', 'Carreras'),
# (4327078293, 'Horse Racing (TOTE)', 9, 'Caballos', 'F66F958393E607D95851743D30C05F752AF6E7CF', 'AHC', 'HORS', 'Carreras'),
(4327078293, 'Horse Racing (TOTE)', 9, 'Caballos', 'F66F958393E607D95851743D30C05F752AF6E7CF', 'ADC', 'HORS', 'Carreras'),

# Valores en traduccionsports pero no en sports_bgt_mapping 03-07-2026:
(11364018177, 'Football', None, None, '57F2B815AB292A09FA6156E941D95F12FE13AD79', None, None, 'Otros'), 
(13219174024, 'World Lottery', 26, 'Loterías', '5DE80B792B27743BCD2C7B930F8EA129838B543D', 'ADC', None, 'Otros'), 
    ]

    df = spark.createDataFrame(data, schema=schema)
    log.info(f"FINISH CREATE DATAFRAME FOR {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Destination Table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE FOR {DST_FULL_TABLE_NAME}")
    
    df.write \
    .mode("overwrite") \
    .saveAsTable(f"{DST_FULL_TABLE_NAME}")

    log.info(f"FINISH CREATE TABLE FOR {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR CREATING TABLE FOR {DST_FULL_TABLE_NAME}  --> {ex}")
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
    log.info("## PROCESS COMPLETED (STATIC ONLY) - SPORTS_BGT_MAPPING ##")
    log.close()
    dbutils.notebook.exit("Day 0: source tables not available yet. Static data loaded successfully.")

log.info("All source ticket tables found — proceeding with dynamic extraction")

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 3: Extraer sports de las tablas BGT de tickets

# COMMAND ----------

try:
    log.info("START - Extracting sports from BGT ticket tables")

    tickets_union_sql = " UNION ALL ".join([
        f"SELECT cod_sport, sport FROM {table}"
        for table in BGT_TICKET_TABLES
    ])

    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW sports_from_tickets AS
        SELECT
            CAST(cod_sport AS BIGINT) AS sport_bgt_code,
            MAX(sport)               AS sport_bgt_name
        FROM ({tickets_union_sql}) x
        GROUP BY cod_sport
    """)

    has_tickets = bool(spark.sql("SELECT 1 FROM sports_from_tickets LIMIT 1").take(1))
    log.info(f"Sports extracted from BGT tables: {'SI' if has_tickets else 'NO'}")

except Exception as ex:
    log.error(f"Error extracting sports from BGT tables: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 4: LEFT JOIN con la tabla estática — separar NUEVOS vs EXISTENTES

# COMMAND ----------

try:
    log.info("START - Joining BGT sports with static mapping")

    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW sports_joined AS
        SELECT
            t.sport_bgt_code,
            t.sport_bgt_name,
            s.sport_bgt_code  AS sport_bgt_code_dst,
            s.sport_bgt_name  AS sport_bgt_name_dst
        FROM sports_from_tickets t
        LEFT JOIN {DST_FULL_TABLE_NAME} s
            ON t.sport_bgt_code = s.sport_bgt_code
    """)

    # NUEVOS: sports en tickets que NO están en el estático
    spark.sql("""
        CREATE OR REPLACE TEMPORARY VIEW sports_new AS
        SELECT sport_bgt_code, sport_bgt_name
        FROM sports_joined
        WHERE sport_bgt_code_dst IS NULL
    """)

    # EXISTENTES: sports que ya están y pueden haber cambiado de nombre
    spark.sql("""
        CREATE OR REPLACE TEMPORARY VIEW sports_update AS
        SELECT sport_bgt_code, sport_bgt_name
        FROM sports_joined
        WHERE sport_bgt_code_dst IS NOT NULL
          AND sport_bgt_name <> sport_bgt_name_dst
    """)

    new_count = spark.sql("SELECT COUNT(*) AS cnt FROM sports_new").collect()[0]["cnt"]
    upd_count = spark.sql("SELECT COUNT(*) AS cnt FROM sports_update").collect()[0]["cnt"]
    log.info(f"New sports to insert: {new_count} | Existing sports with name change: {upd_count}")

except Exception as ex:
    log.error(f"Error joining BGT sports with static mapping: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 5: Insertar sports NUEVOS en la tabla destino

# COMMAND ----------

try:
    if new_count > 0:
        log.info(f"START - Inserting {new_count} new sports into {DST_FULL_TABLE_NAME}")

        spark.sql(f"""
            INSERT INTO {DST_FULL_TABLE_NAME}
                (sport_bgt_code, sport_bgt_name, dim_sport_id, dim_sport_name,
                 hash_code, sport_cdon_type_code, sport_playtech_code, familia)
            SELECT
                sport_bgt_code,
                sport_bgt_name,
                NULL AS dim_sport_id,
                NULL AS dim_sport_name,
                NULL AS hash_code,
                NULL AS sport_cdon_type_code,
                NULL AS sport_playtech_code,
                NULL AS familia
            FROM sports_new
        """)

        log.info(f"FINISH - {new_count} new sports inserted into {DST_FULL_TABLE_NAME}")
    else:
        log.info("No new sports to insert")

except Exception as ex:
    log.error(f"Error inserting new sports: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 6: Actualizar sport_bgt_name de sports EXISTENTES (si cambió)

# COMMAND ----------

try:
    if upd_count > 0:
        log.info(f"START - Updating sport_bgt_name for {upd_count} sports in {DST_FULL_TABLE_NAME}")

        spark.sql(f"""
            MERGE INTO {DST_FULL_TABLE_NAME} AS dst
            USING sports_update AS src
                ON dst.sport_bgt_code = src.sport_bgt_code
            WHEN MATCHED THEN
                UPDATE SET dst.sport_bgt_name = src.sport_bgt_name
        """)

        log.info(f"FINISH - sport_bgt_name updated for {upd_count} sports")
    else:
        log.info("No existing sports with name change to update")

except Exception as ex:
    log.error(f"Error updating existing sports: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 7: Cleanup vistas temporales

# COMMAND ----------

try:
    log.info("Cleaning up temporary views")
    spark.sql("DROP VIEW IF EXISTS sports_from_tickets")
    spark.sql("DROP VIEW IF EXISTS sports_joined")
    spark.sql("DROP VIEW IF EXISTS sports_new")
    spark.sql("DROP VIEW IF EXISTS sports_update")
    log.info("Temporary views cleaned successfully")
except Exception as ex:
    log.warning(f"Error cleaning temporary views: {ex}")

# COMMAND ----------

log.close()
