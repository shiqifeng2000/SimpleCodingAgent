cur_dir=$(cd "$(dirname "$0")"; pwd)
cd /data/workspace/boe/JiaBroAgent/

mv /data/workspace/agent.tar ./win_dst/
cd win_dst
tar -xvf agent.tar
rm -rf agent.tar

cd $cur_dir
