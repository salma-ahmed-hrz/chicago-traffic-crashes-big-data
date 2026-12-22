HADOOP MAPREDUCE PROJECT
=======================

1. PROJECT OBJECTIVE
--------------------
Count the number of road crashes for each
PRIM_CONTRIBUTORY_CAUSE using Hadoop MapReduce
with Python Hadoop Streaming.

2. PROJECT STRUCTURE
--------------------
crashes_project/
|
|-- mapper.py
|-- reducer.py
|-- README.txt
|-- job_counters_summary.txt
|
|-- samples/
|   |-- sample_25/sample_25.csv
|   |-- sample_50/sample_50.csv
|   |-- sample_100/sample_100.csv
|
|-- results/
    |-- sample_25.txt
    |-- sample_50.txt
    |-- sample_100.txt

3. REQUIREMENTS
---------------
- Hadoop 3.4.3
- HDFS and YARN running
- Java 17
- Python 3
- Hadoop Streaming JAR

4. HADOOP ENVIRONMENT
---------------------
Example environment variables:

export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export HADOOP_HOME=$HOME/hadoop
export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
export HADOOP_MAPRED_HOME=$HADOOP_HOME
export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin

Streaming JAR:
$HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-3.4.3.jar

5. IMPLEMENTATION
-----------------
Mapper:
- Reads each contributory cause.
- Skips the CSV header and empty lines.
- Emits (cause, 1).

Combiner:
- Performs local aggregation using the Reducer logic.

Reducer:
- Receives sorted causes and their counts.
- Calculates the total count for each cause.

Number of reducers: 1

6. INPUT PREPARATION
--------------------
Start HDFS and YARN before running the jobs.

Create HDFS input directories:

hdfs dfs -mkdir -p /user/$USER/crashes_project/input/sample_25
hdfs dfs -mkdir -p /user/$USER/crashes_project/input/sample_50
hdfs dfs -mkdir -p /user/$USER/crashes_project/input/sample_100

Upload the CSV files from the project directory:

hdfs dfs -put samples/sample_25/sample_25.csv /user/$USER/crashes_project/input/sample_25/

hdfs dfs -put samples/sample_50/sample_50.csv /user/$USER/crashes_project/input/sample_50/

hdfs dfs -put samples/sample_100/sample_100.csv /user/$USER/crashes_project/input/sample_100/

7. RUNNING HADOOP STREAMING
---------------------------
Run commands from the crashes_project directory.

For the 25% sample:

hadoop jar "$HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-3.4.3.jar" \
-files mapper.py,reducer.py \
-D mapreduce.job.reduces=1 \
-input /user/$USER/crashes_project/input/sample_25 \
-output /user/$USER/crashes_project/output/sample_25 \
-mapper mapper.py \
-combiner reducer.py \
-reducer reducer.py

For the 50% sample, use:

-input /user/$USER/crashes_project/input/sample_50
-output /user/$USER/crashes_project/output/sample_50

For the 100% sample, use:

-input /user/$USER/crashes_project/input/sample_100
-output /user/$USER/crashes_project/output/sample_100

IMPORTANT:
- Each output directory must not already exist.
- If rerunning a job, choose a new output directory or remove
  the previous output directory intentionally.
- Replace $USER with the appropriate HDFS username if needed.
- Ensure the Python scripts are executable:
  chmod +x mapper.py reducer.py

8. VALIDATING RESULTS
---------------------
Example for the 25% sample:

hdfs dfs -cat /user/$USER/crashes_project/output/sample_25/part-00000

Calculate total records and unique causes:

hdfs dfs -cat /user/$USER/crashes_project/output/sample_25/part-00000 | awk -F '\t' '{sum += $NF; groups++} END {print "Total crashes:", sum; print "Unique causes:", groups}'

Repeat for the other samples by changing sample_25
to sample_50 or sample_100.

9. EXPERIMENTAL RESULTS
-----------------------
Sample 25%:
Records processed: 280,688
Unique causes: 40
Map tasks: 2
Reduce tasks: 1
CPU time: 5,660 ms
Failed shuffles: 0

Sample 50%:
Records processed: 560,725
Unique causes: 40
Map tasks: 2
Reduce tasks: 1
CPU time: 6,330 ms
Failed shuffles: 0

Sample 100%:
Records processed: 1,120,574
Unique causes: 40
Map tasks: 2
Reduce tasks: 1
CPU time: 8,170 ms
Failed shuffles: 0

All three jobs completed successfully.

NOTE:
The Map input records counter includes the CSV header.
The records processed values above exclude the header.
CPU time is a Hadoop job counter and is not the same
as total wall-clock execution time.

10. OUTPUT FILES
----------------
The results/ directory contains the final output files
for all three samples.

The job_counters_summary.txt file contains the
execution counters collected from the Hadoop jobs.
