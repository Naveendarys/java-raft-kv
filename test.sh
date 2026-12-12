#!/bin/sh
set -e
rm -rf out
javac -d out src/raft/*.java test/*.java
java -cp out RaftTest
