#!/bin/sh

go build main.go
./main 0 100 &
./main 1 200 &
sleep 10
pkill main
