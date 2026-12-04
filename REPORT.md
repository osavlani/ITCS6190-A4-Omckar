# Assignment #4: Report

**Name:** Omckar Savlani    
**Student ID:** 801497440
**Email:** osavlani@charlotte.edu

---

## Seed and commands

Seed used for `datagen.py`: 801497440

The commands you ran, in order:

```bash
python3 datagen.py 801497440

docker compose -f docker-compose.codespaces.yml up -d

docker cp datagen.py spark-master:/opt/spark/work-dir/shared/
docker exec spark-master python3 /opt/spark/work-dir/shared/datagen.py 801497440 \
  /opt/spark/work-dir/shared

docker cp main.py spark-master:/opt/spark/work-dir/
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/work-dir/main.py part1a /opt/spark/work-dir/shared 801497440 2>&1 | tee part1a.log

for c in spark-master spark-worker-1 spark-worker-2; do docker exec -u root $c pip3 install -U numpy; done
# to install numpy inside docker

docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/work-dir/main.py part1a /opt/spark/work-dir/shared 801497440 2>&1 | tee part1a.log
# part 1a

docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/work-dir/main.py part1b /opt/spark/work-dir/shared 801497440 2>&1 | tee part1b.log
# part 1b

docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/work-dir/main.py part2 /opt/spark/work-dir/shared 801497440 2>&1 | tee part2.log
# part 2

docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/work-dir/main.py part3 /opt/spark/work-dir/shared 801497440 2>&1 | tee part3.log
# part 3

ls shared-folder/output/part1a                               # one Parquet part per emitting batch
cat shared-folder/output/part1b/*.csv | grep -v ride_id | sort
cat shared-folder/output/part2/metrics/*.csv
cat shared-folder/output/part3/*.csv | grep -v ride_id | sort -t, -k9 -n -r | head
find shared-folder/models/fare -maxdepth 2
# to get metrics 

python3 datagen.py 801497440 shared-folder /tmp/truth.csv
# truth file with the planted anomalies

comm -12 /tmp/flagged.txt /tmp/truth_ids.txt | wc -l
# planted anomalies that part 3 flagged

cat shared-folder/output/part3/*.csv | grep -F -f /tmp/fp.txt | awk -F, '$4!=0' | sort -t, -k9 -n -r
# false alarms that are not zero distance, biggest deviation first

grep -h R00636 shared-folder/stream/*.jsonl
# the planted anomaly part 3 missed

docker compose down

```

---

## Part 1a: trips and revenue per zone per window

The micro-batch summary (batches, watermark, state rows):

```
batch input rows            watermark state rows
    0         36                    -         23
    1         37  2026-10-27 07:57:50         31
    2         44  2026-10-27 07:58:58         33
    3         43  2026-10-27 07:59:49         34
    4         42  2026-10-27 08:00:52         25
    5         43  2026-10-27 08:01:55         40
    6         35  2026-10-27 08:02:56         46
    7         37  2026-10-27 08:03:56         49
    8         44  2026-10-27 08:04:59         50
    9         36  2026-10-27 08:05:52         25
   10         41  2026-10-27 08:06:46         45
   11         45  2026-10-27 08:07:53         47
   12         37  2026-10-27 08:08:46         49
   13         42  2026-10-27 08:09:54         50
   14         43  2026-10-27 08:10:49         25
   15         43  2026-10-27 08:11:52         42
   16         39  2026-10-27 08:12:55         48
   17         36  2026-10-27 08:13:57         48
   18         37  2026-10-27 08:14:51         49
   19         45  2026-10-27 08:15:48         25
   20         44  2026-10-27 08:16:53         43
   21         44  2026-10-27 08:17:52         48
   22         39  2026-10-27 08:18:45         49
   23         35  2026-10-27 08:19:41         49
   24         38  2026-10-27 08:20:52         24
   25         40  2026-10-27 08:21:55         42
   26         38  2026-10-27 08:22:56         47
   27         41  2026-10-27 08:23:51         49
   28         40  2026-10-27 08:24:42         49
   29         36  2026-10-27 08:25:43         25
   30          0  2026-10-27 08:26:47         25
```

Which 5-minute windows did the stream write, and which are missing compared with the batch
table printed after the query? For one window that was written, compare its trips with the
batch value: where did the difference come from (look at how `datagen.py` makes the late
events)? Why does `state rows` drop every five batches?

The stream wrote six windows, 07:55 to 08:25, 133 rows in all.
The batch table has seven windows and 158 rows. The window the stream does not have is
08:25 to 08:30, all 25 zones and 176 trips. Its end is 08:30 and the last watermark was
08:26:47, so Spark never saw it as closed, and in append mode a window is written only after
the watermark passes its end. It was still in state when the query stopped, which is the 25
state rows on the last line. Over the whole run the stream has 1,004 trips and the batch has
1,200, so 196 are missing: 176 in that open window and 20 in windows that were written.

Take the 08:05 to 08:10 window, zone 1: the stream wrote 23 trips and 568.80 of revenue, the
batch gives 25 trips and 605.41. When one of them shows up, the watermark is already past the end of its window, the
window has been written and dropped from state, and Spark discards the ride. The 62 rides
that are only 1 to 2 minutes late are inside the 3 minute watermark and are counted. The 20
missing trips in written windows should fit the 23 very late rides.

state rows drops to 25 at some batches because the watermark passes the
end of a window every 5 minutes of event time, and the files are one minute each. At that
point the window is written and removed from state, and what is left is the 25 zone rows of
the window that is still open. In between the state holds the open window plus the previous
one, waiting for the watermark, which is why it climbs to about 50.


## Part 1b: alerts

How many alerts, of which kind, and the first five lines of the output:

```
18 alerts, all zero_distance (no high_fare):
ride_id,event_time,pickup_zone,distance_km,duration_min,fare,reason
R00097,2026-10-27 08:01:50,21,0.0,16.0,21.17,zero_distance
R00108,2026-10-27 08:02:22,8,0.0,20.9,27.53,zero_distance
R00112,2026-10-27 08:01:37,7,0.0,7.8,12.98,zero_distance
R00189,2026-10-27 08:04:16,12,0.0,9.3,12.87,zero_distance
R00264,2026-10-27 08:06:00,23,0.0,15.8,22.75,zero_distance
```

This query has no watermark and no state. Why is that correct here, and what would change if
you also wanted "more than three alerts for the same driver in ten minutes"?

There are 18 alerts and all of them are zero distance. No ride in my stream has a fare above 150, so there are no high fare alerts: the fares the generator inflated are wrong for their trip.

Each alert depends on one ride only, so the query does not
need to remember anything from earlier rides and has no state. For
"more than three alerts for the same driver in ten minutes" the query would have to count
alerts per driver_id per 10 minute window of event time, so it needs a groupBy with a window,
state per driver and window, and a watermark to let that state go.


---

## Part 2: the fare model

The three lines printed by evaluate(), the
"tuned" line with the best parameters, and the "best model" line:

```
seed 801497440: 47823 training rows, 12177 test rows
baseline   RMSE   3.71   R2  0.854
full       RMSE   1.71   R2  0.969
tuned best parameters: numTrees=40, maxDepth=8
tuned      RMSE   2.34   R2  0.942
best model: full
```

Your tuned model: which estimator, which parameters in the grid and why those, how many fits
the CrossValidator ran, and how long part 2 took. Did the tuning beat the full linear
pipeline? If not, what does that tell you about the data?

The tuned model is a RandomForestRegressor on the index columns (zone, payment type and hour
indexed by StringIndexer) plus distance and duration. The grid has numTrees in [20, 40] and
maxDepth in [6, 8], so 4 combinations, and with 3 folds that is 12 fits, plus one refit of
the best combination on the whole training set, 13 in total. The best one was 40 trees with
depth 8, the largest of both, so a bigger grid might have gone further. I picked those two parameters
because the number of trees and the depth are what control how well a forest fits, and I
kept the values small so that the run stays short on the cluster. Part 2 took 2 min 39 s.

It did not beat the full linear pipeline: 2.34 against 1.71, and the baseline with distance
only is 3.71. So the fare in this data is mostly a linear function of distance and duration
with a fixed extra for each zone, hour and payment type, and a linear model with one-hot
columns suits that better than a forest, which has to approximate a straight line with
steps. A bigger grid might get the forest closer, but I do not expect it to win here, and I
did not try it.


Why is `hour` turned into a string before `StringIndexer` (see `features_of`) instead of
being used as a number?


`hour` is turned into a string because it is a category and not a quantity: the fare does not
grow with the hour, it is higher at some times of day and lower at others, and 23 is not
more than 0. As a number the linear model would get one coefficient for the whole day, a
straight line from 0 to 23. As a string, StringIndexer and OneHotEncoder give each hour its
own coefficient.


---

## Part 3: scoring the stream

The threshold used, the number of rides flagged, the ten rides with the largest deviation
and the per-window counts:

```
saved model: full, test RMSE 1.71; flagging rides with deviation > 6.84

=== part3: 68 rides flagged ===
+-------+-------------------+-----------+-----------+------------+------------+-----+----------+---------+
|ride_id|event_time         |pickup_zone|distance_km|duration_min|payment_type|fare |prediction|deviation|
+-------+-------------------+-----------+-----------+------------+------------+-----+----------+---------+
|R00181 |2026-10-27 08:03:53|5          |7.78       |30.5        |app         |96.24|39.17     |57.07    |
|R00015 |2026-10-27 07:59:54|3          |7.67       |29.2        |card        |81.94|29.54     |52.4     |
|R00574 |2026-10-27 08:13:52|1          |5.15       |16.6        |app         |75.19|23.24     |51.95    |
|R00187 |2026-10-27 08:04:00|3          |8.17       |34.2        |app         |78.36|32.2      |46.16    |
|R00734 |2026-10-27 08:18:42|12         |10.48      |32.9        |app         |81.16|35.42     |45.74    |
|R00082 |2026-10-27 08:02:02|5          |3.94       |17.1        |app         |73.38|27.88     |45.5     |
|R00924 |2026-10-27 08:21:50|3          |6.63       |26.0        |app         |69.02|26.64     |42.38    |
|R00802 |2026-10-27 08:19:40|5          |3.06       |14.5        |card        |66.33|25.49     |40.84    |
|R00961 |2026-10-27 08:23:14|16         |0.0        |66.0        |app         |69.01|30.16     |38.85    |
|R00144 |2026-10-27 08:03:36|5          |2.55       |12.4        |app         |62.59|23.85     |38.74    |
+-------+-------------------+-----------+-----------+------------+------------+-----+----------+---------+

+-------------------+-----+
|       window_start|count|
+-------------------+-----+
|2026-10-27 07:55:00|    1|
|2026-10-27 08:00:00|   16|
|2026-10-27 08:05:00|   10|
|2026-10-27 08:10:00|   13|
|2026-10-27 08:15:00|    8|
|2026-10-27 08:20:00|   14|
|2026-10-27 08:25:00|    6|
+-------------------+-----+
```

Run `python3 datagen.py <seed> shared-folder /tmp/truth.csv` (the third argument writes the
list of planted anomalies, which the generator does not reveal otherwise) and compare it with
your flagged rides: how many of the planted anomalies did you catch, and how many flagged
rides were not planted? Look at the false positives: what do they have in common, and what
would you change in part 2 to reduce them?



Why is there no `fit()` in part 3, and what would happen if you tried one on the stream?
Which stages of the loaded model are fitted models, and what did each one learn from the
training data?

The threshold is 4 times the test RMSE of the saved model, 6.84. The job flagged
68 rides. Against the truth file it caught 40 and missed 1, and 28
flagged rides were not planted. That is 97.6% of the planted ones found, but
only 58.8% of the flags are real, so a fraud team would be looking at more false alarms than
real ones.

The 28 false positives are of two kinds. 13 have distance 0: the model only sees 0 km and
prices them low while the fare is normal for the trip, so the deviation is big. The other 15
are long trips (13 to 33 km). In all 15 the fare is above the prediction, so they are only a little over the 6.84 line. 
My guess is that the model is a bit low on long, expensive rides and that the error is larger when the
fare is larger, so a single threshold of 6.84 for every ride is too tight for them. 

In part 2 I would first look at the linear model itself. Its fit ended with the Cholesky and
LBFGS warnings (see Problems and fixes), so it may not be fully converged, and a small
regParam would avoid the singular matrix. I would also try a feature that helps the long
trips, and in part 3 a threshold relative to the predicted fare instead of a flat 6.84.

There is no `fit()` in part 3 because the model has to be fixed and trained on the history.
Fitting needs the whole data set, several passes over it, and a stream never ends, so Spark
refuses to run it on a streaming DataFrame. Even if it could, the model would learn from the
anomalies it is supposed to find. The loaded model has four stages: a StringIndexerModel
(fitted: it learned the list of zones, payment types and hours in the training data and the
index of each), a OneHotEncoderModel (fitted: it learned how many categories each column
has), the VectorAssembler (a plain transformer, nothing learned, it only puts the columns
into one vector) and a LinearRegressionModel (fitted: one coefficient per feature and the
intercept).


---

## Design: this pipeline in production

One paragraph. The platform runs this for real: thousands of rides a minute from Kafka, a
model retrained every night on the trips of the last month, anomalies sent to a fraud team.
Where do the training job, the scoring job, the checkpoint and the model live, how does a
new model reach the running scoring job without losing events, and what would you monitor
to know that the model has gone stale?

The scoring job would be a long running Structured Streaming query on the cluster reading
the rides from Kafka, with its checkpoint on shared storage that survives a restart (S3 or
HDFS), because the checkpoint holds the Kafka offsets and that is what
stops it from losing or repeating events. The training job is a separate batch job
that reads the last month of trips from the data lake or warehouse, fits the same pipeline,
checks its RMSE on a held out part and writes the PipelineModel to object storage under a
version number, with the metrics next to it. The scoring job does not stop to get the new
model: inside foreachBatch it looks at which version is the latest between two micro-batches
and loads it if it changed, so the query, its checkpoint and its offsets stay the same and
no event is skipped. A new model is only published if it is not worse than the current one.
To know the model has gone stale I would watch the RMSE of the model on yesterday's
rides, the share of rides flagged per hour compared with the usual, the mean of fare minus prediction, 
how many rides have a zone or payment type the model never saw, and, 
from the fraud team, how many of the flags they confirm.

---

## Problems and fixes

What went wrong and how you fixed it, with the actual error messages. If nothing went wrong,
say so.


1. The first part 1a run stopped at the import in main.py:

```
  File "/opt/spark/python/lib/pyspark.zip/pyspark/ml/param/__init__.py", line 32, in <module>
ModuleNotFoundError: No module named 'numpy'
```

The Spark image has no numpy. I installed it in the master and in
both workers with `docker exec -u root <container> pip3 install -U numpy` (numpy 2.2.6).

2. Part 2 prints 'ERROR LBFGS: Failure! Resetting history: breeze.optimize.FirstOrderException:
Line search zoom failed' and 'Failure again! Giving up and returning`, after
`Cholesky solver failed due to singular covariance matrix. Retrying with Quasi-Newton
solver'. The one-hot columns of each category add up to 1 for every row, the same as the
intercept, so the matrix is singular and Spark switched to the other solver, which also
stopped early.