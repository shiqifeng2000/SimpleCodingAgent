cur_dir=$(cd "$(dirname "$0")"; pwd)

pkill node
pkill rust
pkill cargo
pkill qproxy

cd /data/workspace/rust_playground/qproxy
nohup cargo run > test.log &

cd ./temp
rm -rf *
rm -rf log/app.log
rm -rf log/app.log

cd $cur_dir

rm -rf jiabro.md
docker run -v ./.env:/app/.env \
    -v ./log:/app/log \
    -v ./log4rs.yaml:/app/log4rs.yaml \
    -v ./temp:/app/temp \
    -it --init jiabro:v0.1 \
    /app/jiabro --workspace /app/temp --memory jiabro.md --token b3268484782e40078af905176970ac8b
# cargo run --bin jiabro -- --workspace /data/workspace/rust_playground/temp/temp --memory jiabro.md --token e3f5425405fa4f53b52bd08f9dee636b
# cargo run --bin jiabro -- --workspace /data/workspace/rust_playground/temp/temp --memory jiabro.md --token b3268484782e40078af905176970ac8b
