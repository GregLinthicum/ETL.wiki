import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F
from pyspark.sql.functions import regexp_replace as rg12
from awsglue.dynamicframe import DynamicFrame
from datetime import datetime
from pytz import timezone



## @params: [JOB_NAME]
args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)


TTS = datetime.now( timezone('EST')).strftime( '%Y-%m-%dT%H:%M:%S.%f000Z')
print( TTS)


datasource0 = glueContext.create_dynamic_frame.from_catalog(database = "oracleoffcloud", table_name = "gdp_vpes_etab_sdp_original_540_rows_csv", transformation_ctx = "datasource0")


applymapping1 = ApplyMapping.apply(frame = datasource0, mappings = [("no_etab", "long", "no_etab", "long"), ("nom_etab", "string", "nom_etab", "string"), ("nom_abrege_etab", "string", "nom_abrege_etab", "string"), ("type_etablissement", "string", "type_etablissement", "string"), ("statut_etablissement", "string", "statut_etablissement", "string"), ("adresse_etab", "string", "adresse_etab", "string"), ("nom_mun_etab", "string", "nom_mun_etab", "string"), ("code_postal_etab", "string", "code_postal_etab", "string"), ("nom_csss_etab", "string", "nom_csss_etab", "string"), ("nom_clsc_etab", "string", "nom_clsc_etab", "string"), ("nom_mrc_etab", "string", "nom_mrc_etab", "string"), ("nom_cel_etab", "string", "nom_cel_etab", "string"), ("no_regadm_etab", "long", "no_regadm_etab", "long"), ("nom_regadm_etab", "string", "nom_regadm_etab", "string"), ("nb_compo", "long", "nb_compo", "long"), ("nb_places_permis_poupon", "long", "nb_places_permis_poupon", "long"), ("nb_places_permis_enfant", "long", "nb_places_permis_enfant", "long"), ("nb_places_permis_total", "long", "nb_places_permis_total", "long"), ("nb_pl_eng_recv_rsg", "long", "nb_pl_eng_recv_rsg", "long"), ("sommaire_pl_subv_rsg", "string", "sommaire_pl_subv_rsg", "string"), ("nb_pl_de_rsg", "string", "nb_pl_de_rsg", "string"), ("nb_projet", "long", "nb_projet", "long"), ("nb_pro_recupere", "long", "nb_pro_recupere", "long"), ("nb_pro_retourne", "long", "nb_pro_retourne", "long"), ("date_dern_modif", "string", "date_dern_modif", "string"), ("som_pl_loctem", "long", "som_pl_loctem", "long"), ("som_pl_loctem_poupon", "long", "som_pl_loctem_poupon", "long")], transformation_ctx = "applymapping1")
applymapping2 = applymapping1.toDF()

print( '*****  3  ***** ' )
applymapping3 = applymapping2.withColumn(   'id',  F.concat( F.col('NO_ETAB').substr(1, 4), F.lit("-"), F.col('NO_ETAB').substr(5, 4))  )  \
                                   .withColumn('Nom', F.col('NOM_ABREGE_ETAB')) \
                                   .withColumn('Numero', F.lit('NULL' )) \
                                   .withColumn('Rue',  F.coalesce(F.col('ADRESSE_ETAB'), F.lit('NULL')) ) \
                                   .withColumn('Ville' ,  F.coalesce(F.col('NOM_MUN_ETAB'), F.lit('NULL')) ) \
                                   .withColumn('Province' , F.lit('Québec') ) \
                                   .withColumn('CodePostal' , F.when( F.length( F.trim(F.col('CODE_POSTAL_ETAB') ) ) >= 6 ,  F.concat( F.col('CODE_POSTAL_ETAB').substr(1, 3), F.lit("-"), F.col('CODE_POSTAL_ETAB').substr(4, 3))  ).otherwise(F.col('CODE_POSTAL_ETAB') )) \
                                   .withColumn('Adresse' ,  F.coalesce(F.col('ADRESSE_ETAB'), F.lit('Address TO DO plus SOM_PL_LOCTEM_ENFANT')) ) \
                                   .withColumn('PlacesPermis', F.coalesce(F.col('NB_PLACES_PERMIS_TOTAL'), F.lit(0))  ) \
                                   .withColumn('PlacesPermisEnfants', F.coalesce(F.col('NB_PLACES_PERMIS_ENFANT'), F.lit(0))  ) \
                                   .withColumn('PlacesPermisPoupons', F.coalesce(F.col('NB_PLACES_PERMIS_POUPON'), F.lit(0))  ) \
                                   .withColumn('nbInstallations' , F.coalesce(F.col('NB_COMPO'), F.lit(0)) ) \
                                   .withColumn('ProjetsEnRealisation'  , F.coalesce(F.col('NB_PROJET'), F.lit(0))) \
                                   .withColumn('ProjetsEnRecuperation' , F.coalesce(F.col('NB_PRO_RECUPERE'), F.lit(0))) \
                                   .withColumn('ProjetsEnRetour',  F.coalesce(F.col('NB_PRO_RETOURNE'), F.lit(0))) \
                                   .withColumn('PlacesPermisTemporaire',  F.coalesce(F.col('SOM_PL_LOCTEM'), F.lit('NULL')) ) \
                                   .withColumn('PlacesPermisTemporaireEnfants'  ,  F.coalesce(F.col('SOM_PL_LOCTEM_POUPON'), F.lit('NULL')) ) \
                                   .withColumn('PlacesPermisTemporairePoupons'  ,  F.coalesce(F.col('SOM_PL_LOCTEM_POUPON'), F.lit('NULL')) ) \
                                   .withColumn('Etat', F.when(F.col('NB_PROJET').isNotNull(), F.lit('EN_COURS') ).otherwise(F.when(F.col('NB_PRO_RECUPERE').isNotNull(), F.lit('EN_RECUPERATION')).otherwise(F.when(F.col('NB_PRO_RETOURNE').isNotNull(), F.lit('EN_RETOUR')).otherwise(F.lit('default'))) ) )  \
                                   .withColumn("DateMAJ", F.concat( rg12( F.current_timestamp(), " ", "T") , F.lit( "082000Z") )   )

print( '*****  4  ***** ' )

applymapping4 = applymapping3.withColumn(   'id',  F.concat( F.col('NO_ETAB').substr(1, 4), F.lit("-"), F.col('NO_ETAB').substr(5, 4))  )  \
                                   .withColumn('Nom', F.col('NOM_ABREGE_ETAB')) \
                                   .withColumn('Numero', F.lit('NULL' )) \
                                   .withColumn('Rue',  F.coalesce(F.col('ADRESSE_ETAB'), F.lit('NULL')) ) \
                                   .withColumn('Ville' ,  F.coalesce(F.col('NOM_MUN_ETAB'), F.lit('NULL')) ) \
                                   .withColumn('Province' , F.lit('Québec') ) \
                                   .withColumn('CodePostal' , F.when( F.length(F.col('CODE_POSTAL_ETAB') ) >= 6 ,  F.concat( F.col('CODE_POSTAL_ETAB').substr(1, 3), F.lit("-"), F.col('CODE_POSTAL_ETAB').substr(4, 3))  ).otherwise(F.col('CODE_POSTAL_ETAB') )) \
                                   .withColumn('Adresse' , F.concat( F.coalesce(F.col('ADRESSE_ETAB'), F.lit(' ')), F.lit(', '), F.coalesce(F.col('NOM_MUN_ETAB'), F.lit(' ')), F.lit(', '), F.coalesce(F.col('Province'), F.lit(' ')), F.lit(', '), F.coalesce(F.col('CodePostal'), F.lit(' ')) )   ) \
                                   .withColumn('PlacesPermis', F.coalesce(F.col('NB_PLACES_PERMIS_TOTAL'), F.lit(0))  ) \
                                   .withColumn('PlacesPermisEnfants', F.coalesce(F.col('NB_PLACES_PERMIS_ENFANT'), F.lit(0))  ) \
                                   .withColumn('PlacesPermisPoupons', F.coalesce(F.col('NB_PLACES_PERMIS_POUPON'), F.lit(0))  ) \
                                   .withColumn('nbInstallations' , F.coalesce(F.col('NB_COMPO'), F.lit(0)) ) \
                                   .withColumn('ProjetsEnRealisation'  , F.coalesce(F.col('NB_PROJET'), F.lit(0))) \
                                   .withColumn('ProjetsEnRecuperation' , F.coalesce(F.col('NB_PRO_RECUPERE'), F.lit(0))) \
                                   .withColumn('ProjetsEnRetour',  F.coalesce(F.col('NB_PRO_RETOURNE'), F.lit(0))) \
                                   .withColumn('PlacesPermisTemporaire',  F.coalesce(F.col('SOM_PL_LOCTEM'), F.lit(None)) ) \
                                   .withColumn('PlacesPermisTemporaireEnfants'  ,  F.coalesce(F.col('SOM_PL_LOCTEM_POUPON'), F.lit(None)) ) \
                                   .withColumn('PlacesPermisTemporairePoupons'  ,  F.coalesce(F.col('SOM_PL_LOCTEM_POUPON'), F.lit(None)) ) \
                                   .withColumn('Etat', F.when(F.col('NB_PROJET')  > '0', F.lit('EN_COURS') ).otherwise(F.when(F.col('NB_PRO_RECUPERE')  > '0', F.lit('EN_RECUPERATION')).otherwise(F.when(F.col('NB_PRO_RETOURNE')  > '0', F.lit('EN_RETOUR')).otherwise(F.lit('NULL'))) ) )  \
                                   .withColumn("DateMAJ", F.lit(TTS)  )

print( '*****  2204  ***** ' )

applymapping4 =applymapping4.select([ 'id' ,'Nom' ,'Numero' ,'Rue' ,'Ville' ,'Province' ,'CodePostal' ,'Adresse' ,'PlacesPermis' ,'PlacesPermisEnfants' ,'PlacesPermisPoupons' ,'NbInstallations' ,'ProjetsEnRealisation' ,'ProjetsEnRecuperation' ,'ProjetsEnRetour' ,'PlacesPermisTemporaire' ,'PlacesPermisTemporaireEnfants' ,'PlacesPermisTemporairePoupons' ,'Etat' ,'DateMAJ'])


applymapping4.show(truncate=False)

print( '*****  5  ***** ' )

applymapping5 =  DynamicFrame.fromDF(applymapping4, glueContext, 'applymapping4').coalesce(1)

print( '*****  6 ***** ' )

datasink2 = glueContext.write_dynamic_frame.from_options(frame = applymapping5, connection_type = "s3", connection_options = {"path": "s3://bobgrossavecglue/ServiceGarde_json"}, format = "json", transformation_ctx = "datasink2")

applymapping4.show(truncate=False)

print( '*****  7  ***** ' )

job.commit()