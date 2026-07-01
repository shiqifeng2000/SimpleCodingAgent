docker run -v ./.env:/app/.env \
    -v ./log:/app/log \
    -v ./log4rs.yaml:/app/log4rs.yaml \
    -it jiabro:v0.1 \
    /app/jiabro --workspace /app/temp --memory jiabro.md --token b3268484782e40078af905176970ac8b