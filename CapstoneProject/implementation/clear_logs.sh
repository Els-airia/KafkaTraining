#!/bin/bash

# Clear all log files in the logs/ directory
# This empties the files but keeps them (so consumers can write to them)

echo "🧹 Clearing all log files..."

# Clear all .log files
for logfile in logs/*.log; do
    if [ -f "$logfile" ]; then
        > "$logfile"
    fi
done

# Clear consumer PIDs file
if [ -f "logs/consumer_pids.txt" ]; then
    > "logs/consumer_pids.txt"
fi

echo "✓ All logs cleared!"
echo ""
echo "Log directory status:"
ls -lh logs/ | grep -E "\.log|\.txt" | awk '{print "  " $9, "(" $5 ")"}'
echo ""
echo "Total size: $(du -sh logs/ | awk '{print $1}')"
