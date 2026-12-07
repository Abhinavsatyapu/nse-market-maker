#!/bin/sh
# Decrypt the ML dataset: STATE_KEY=<your key> sh decrypt_data.sh   → creates data/<day>/*.csv.gz
mkdir -p data
for f in *.tar.enc; do
  openssl enc -d -aes-256-cbc -pbkdf2 -pass env:STATE_KEY -in "$f" | tar -xz -C data && echo "ok $f"
done
