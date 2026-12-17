import json, urllib.request
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("fedora-ops").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = "ts string, tag string, prio int, msg string"

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "ops-kafka:9092")
       .option("subscribe", "ops-events")
       .option("startingOffsets", "latest")
       .load())

ev = (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("e")).select("e.*")
      .where(F.col("ts").isNotNull())
      .withColumn("rc", F.regexp_extract("msg", r"rc=(\d+)", 1).cast("int"))
      .withColumn("klass",
          F.when((F.col("tag") == "bash-cmd") & F.col("rc").isNotNull() & (~F.col("rc").isin(0, 130)), "command_failed")
           .when(F.col("tag") == "bash-cmd", "command")
           .when(F.lower("msg").rlike("authentication failure|incorrect password|failed password|failed login|invalid user|authentication failed"), "login_failed")
           .when(F.col("prio") <= 3, "system_error")
           .otherwise("warning")))

def push(batch, batch_id):
    rows = batch.select("ts", "tag", "msg", "klass").collect()
    if not rows:
        return
    streams = {}
    for r in rows:
        line = r["msg"] if r["tag"] == "bash-cmd" else "[%s] %s" % (r["tag"], r["msg"])
        streams.setdefault(r["klass"], []).append([r["ts"], line])
    body = {"streams": [{"stream": {"job": "fedora-ops", "class": k}, "values": sorted(v)}
                        for k, v in streams.items()]}
    req = urllib.request.Request("http://ops-loki:3100/loki/api/v1/push",
                                 data=json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json"}, method="POST")
    urllib.request.urlopen(req)
    print("batch", batch_id, "->", len(rows), "events", flush=True)

(ev.writeStream.foreachBatch(push)
   .option("checkpointLocation", "/tmp/ckpt-ops")
   .trigger(processingTime="5 seconds")
   .start().awaitTermination())
