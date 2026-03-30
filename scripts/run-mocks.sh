#!/usr/bin/env bash
cargo run --bin vidmock &
cargo run --bin telemock &

wait
