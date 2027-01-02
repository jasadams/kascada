#!/usr/bin/env bash
# Download Apache Kafka into a directory, check it against its published checksum and
# print where it was unpacked. Usage: ci/fetch-kafka.sh DIR
set -euo pipefail

version=4.4.0
sha512=f5ceba8a265ab6bb2d68362b1f6859a95e15d60ef92ba83b43fdf065b557dc18e98d6383c15b9977320e25b3a2c8b6f11decb17b0fa6c0f163423793a0eb95cb
name=kafka_2.13-$version
dir=$1

mkdir -p "$dir"
if [ ! -d "$dir/$name" ]; then
  curl -sSfL -o "$dir/$name.tgz" "https://archive.apache.org/dist/kafka/$version/$name.tgz"
  echo "$sha512  $dir/$name.tgz" | shasum -a 512 -c - >&2
  tar -xzf "$dir/$name.tgz" -C "$dir"
fi
echo "$dir/$name"
