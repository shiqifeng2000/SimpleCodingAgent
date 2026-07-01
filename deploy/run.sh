cur_dir=$(cd "$(dirname "$0")"; pwd)

pkill node
pkill rust
pkill cargo
pkill qproxy

cd /data/workspace/rust_playground/qproxy
nohup cargo run > test.log &

cd /data/workspace/rust_playground/temp/temp
# rm -rf *
# cp ../temp0/* ./

cd /data/workspace/rust_playground/temp/temp1
rm -rf *
cp ../temp0/* ./

rm -rf /data/workspace/rust_playground/JiaBroAgent/agent/log/app.log
rm -rf /data/workspace/rust_playground/JiaBroAgent/log/app.log

cd /data/workspace/boe/JiaBroAgent/

rm -rf log/*
# rm -rf .jiabro log/*
# cargo run --bin jiabro -- --workspace /data/workspace/rust_playground/temp/temp --memory jiabro.md --token e3f5425405fa4f53b52bd08f9dee636b
# cargo run --bin jiabro -- --id c369dbe8-fc8a-41ca-a559-11032f3167b2 --workspace /data/workspace/rust_playground/temp/temp --mode 0 --token 93a58740cfe843ad86d871d6b82c2840 --custom-header="platform:VS Code,org:common,develop-version:3.1.1,ide-version:3.1.1,pVersion:VS Code 1.107.1,osVersion:Windows_NT 10.0.19045"
cargo run --bin agent
# -- --workspace /data/workspace/rust_playground/temp/temp --mode 1 --token b3268484782e40078af905176970ac8b
# cargo run --bin agent
