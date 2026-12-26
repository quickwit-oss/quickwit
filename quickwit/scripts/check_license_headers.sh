#!/bin/bash

RESULT=0

for file in $(git ls-files | \
    grep "build\|src\|proto" | \
    grep -e "\.proto$" -e "\.rs\|\.ts" | \
    grep -v "quickwit-proto/protos/third-party" | \
    grep -v "quickwit-proto/src" | \
    grep -v "/codegen/" \
)
do
    if [ ! -e "$file" ]; then
        continue
    fi
    diff <(sed 's/{\\d+}/2021/' .license_header.txt) <(head -n 14 $file) > /dev/null
    DIFFRESULT=$?
    if [ $DIFFRESULT -ne 0 ]; then
        grep -q -i 'begin quickwit-codegen' $file
        GREPRESULT=$?
        if [ $GREPRESULT -ne 0 ]; then
            echo "Incomplete or missing license header in $file"
            RESULT=1
        fi
    fi
done

exit $RESULT
