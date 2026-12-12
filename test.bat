@echo off
if exist out rmdir /s /q out
javac -d out src\raft\*.java test\*.java || exit /b 1
java -cp out RaftTest
