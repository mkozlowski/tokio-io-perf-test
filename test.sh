#!/bin/bash

echo "" > plot.txt

OPTS="-j 192 -d 5"

for i in $(seq 1 1 32); do
	cargo run -r -- -m a -t $i $OPTS  >> plot.txt
done

for i in $(seq 1 1 32); do
	cargo run -r -- -m b -t $i $OPTS >> plot.txt
done

