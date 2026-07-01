## 请执行如下命令以启动命令行
```
./jiabro --workspace 您的工作目录 --memory 记忆文件.md --token b3268484782e40078af905176970ac8b
```
### Docker版本
```
docker run -v ./.env:/app/.env \
    -v ./log:/app/log \
    -v ./log4rs.yaml:/app/log4rs.yaml \
    -v ./temp:/app/temp \
    -it --init jiabro:v0.1 \
    /app/jiabro --workspace /app/temp --memory jiabro.md --token b3268484782e40078af905176970ac8b
```

### 请留意工作目录是否有重要文件，如果有请移动至其他位置，jiabro工具不保证不会修改这些文件