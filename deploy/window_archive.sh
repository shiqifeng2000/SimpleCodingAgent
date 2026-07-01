cur_dir=$(cd "$(dirname "$0")"; pwd)
# zip -r agent.zip ./agent ./common ./crates ./Cargo.*
cd /data/workspace/boe/JiaBroAgent/ 

zip -r agent.zip ./agent

mv agent.zip /data/workspace/

cd $cur_dir

