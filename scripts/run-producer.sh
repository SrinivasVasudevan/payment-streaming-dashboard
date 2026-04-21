#!/usr/bin/env bash
set -e

cd producer
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python producer.py