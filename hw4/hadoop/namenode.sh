#!/bin/sh
set -eu

if [ ! -f /hdfs/name/current/VERSION ]; then
    hdfs namenode -format -nonInteractive
fi

exec hdfs namenode
