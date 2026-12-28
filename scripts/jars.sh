#!/bin/bash
set -eu
mkdir -p .jars
cd .jars
for spec in io/delta/delta-{spark_2.13,storage}:4.0.0 org/apache/spark/spark-{sql,token-provider}-kafka-0-10_2.13:4.0.1 org/apache/kafka/kafka-clients:3.9.1 org/apache/commons/commons-pool2:2.12.0; do
  path=${spec%:*}
  version=${spec#*:}
  file=${path##*/}-$version.jar
  url=https://repo.maven.apache.org/maven2/$path/$version/$file
  if [ ! -f "$file" ]; then
    curl -fsSL --retry 3 "$url" -o "$file.part"
    echo "$(curl -fsSL "$url.sha1")  $file.part" | sha1sum -c -
    mv "$file.part" "$file"
  fi
done
