#!/bin/bash
# night2.sh: elapsed time of the cases at size 1,024
exec bash ${PROTO:?}/night-run.sh night-cases "scan[;join;LIMIT" 7
