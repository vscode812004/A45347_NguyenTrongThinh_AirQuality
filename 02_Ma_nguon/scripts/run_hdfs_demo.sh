#!/usr/bin/env bash
# Khởi động HDFS pseudo-distributed và đưa dữ liệu mẫu lên tầng Raw.
# Biến môi trường cần có: JAVA_HOME, HADOOP_HOME. Chạy từ thư mục gốc dự án.
set -euo pipefail
HADOOP_DATA="${HADOOP_DATA:-$HOME/hadoop_data}"
mkdir -p "$HADOOP_DATA/namenode" "$HADOOP_DATA/datanode"
cat > "$HADOOP_HOME/etc/hadoop/core-site.xml" <<EOF
<?xml version="1.0"?>
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://localhost:9000</value></property>
</configuration>
EOF
cat > "$HADOOP_HOME/etc/hadoop/hdfs-site.xml" <<EOF
<?xml version="1.0"?>
<configuration>
  <property><name>dfs.replication</name><value>1</value></property>
  <property><name>dfs.namenode.name.dir</name><value>file://$HADOOP_DATA/namenode</value></property>
  <property><name>dfs.datanode.data.dir</name><value>file://$HADOOP_DATA/datanode</value></property>
</configuration>
EOF
cat > "$HADOOP_HOME/etc/hadoop/mapred-site.xml" <<'EOF'
<?xml version="1.0"?>
<configuration>
  <property><name>mapreduce.framework.name</name><value>local</value></property>
</configuration>
EOF
grep -q "JAVA_HOME" "$HADOOP_HOME/etc/hadoop/hadoop-env.sh" || \
  echo "export JAVA_HOME=$JAVA_HOME" >> "$HADOOP_HOME/etc/hadoop/hadoop-env.sh"
# Chỉ format khi chưa có metadata (format lại sẽ mất dữ liệu cũ).
if [ ! -d "$HADOOP_DATA/namenode/current" ]; then
  hdfs namenode -format -force
fi
hdfs --daemon start namenode || true
hdfs --daemon start datanode || true
sleep 5
jps
hdfs dfsadmin -report | head -20
hdfs dfs -mkdir -p /user/student/air_quality/raw
hdfs dfs -put -f data/sample/*.csv /user/student/air_quality/raw/
hdfs dfs -ls -h /user/student/air_quality/raw
hdfs fsck /user/student/air_quality/raw/air.csv -files -blocks -locations
