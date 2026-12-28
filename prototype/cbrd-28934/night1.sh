#!/bin/bash
# night1.sh: elapsed time of the TPC-H statements, the corrected loop beside the old one, 7 rounds
exec bash ${PROTO:?}/night-run.sh night-tpch "TPC" 7
