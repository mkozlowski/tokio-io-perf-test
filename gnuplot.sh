#!/bin/bash

set -xe

cat plot.txt | grep result: | awk '{ print $11 }' | awk '
NR <= 32 { A[NR] = $0 }
NR > 32 && NR <= 64 { B[NR-32] = $0 }
END {
  for (i = 1; i <= 32; i++)
    print i, A[i], B[i]
}' > plot.dat

gnuplot << EOF
set terminal pngcairo size 1024,768 enhanced font 'Arial,12'
set output 'plot.png'
set title "tokio io perf test"
set xlabel "threads"
set ylabel "k msgs / s"
set autoscale y
set grid

plot "plot.dat" using 1:2 with linespoints title "A", \
     "plot.dat" using 1:3 with linespoints title "B"
EOF

exo-open plot.png
