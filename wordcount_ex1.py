import os
import sys

# Tell Spark to use the Python of the virtual environment (fixes the Windows error)
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("WordCountListe") \
    .master("local[*]") \
    .getOrCreate()
sc = spark.sparkContext

phrases = [
    "spark est rapide",
    "spark traite de grands volumes de donnees",
    "pyspark est l api python de spark"
]

rdd_phrases = sc.parallelize(phrases)                              # one line per sentence
rdd_mots = rdd_phrases.flatMap(lambda ligne: ligne.split(" "))     # one word per element
rdd_paires = rdd_mots.map(lambda mot: (mot, 1))                    # (word, 1)
rdd_comptage = rdd_paires.reduceByKey(lambda a, b: a + b)          # (word, total)

resultat = rdd_comptage.collect()                                  # runs the computation

for mot, total in sorted(resultat, key=lambda x: -x[1]):
    print(f"{mot:12s} -> {total}")

spark.stop()