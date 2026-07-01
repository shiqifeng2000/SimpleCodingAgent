cur_dir=$(cd "$(dirname "$0")"; pwd)

cd /data/workspace/boe/JiaBroAgent/

cargo doc --package agent --no-deps --release 

rm -rf win_dst/static/doc

cp -r target/doc win_dst/static/
cp -r target/doc ./static/

cd $cur_dir