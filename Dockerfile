# ARG DEBIAN_FRONTEND=noninteractive
# ENV NVIDIA_DRIVER_CAPABILITIES=compute,utility,video
# From ubuntu:18.04 as ffnc
From docker.m.daocloud.io/ubuntu:20.04 as ffnc
ENV TZ=Asia/Shanghai
RUN ln -snf /usr/share/zoneinfo/$TZ /etc/localtime && echo $TZ > /etc/timezone

# WORKDIR /
COPY ./deploy/sources.list /etc/apt/sources.list
RUN apt-get update; exit 0
RUN apt-get install -y libssl-dev openssl 

WORKDIR /app

COPY --from=jiabro:builder /app/target/release/jiabro /app/jiabro
COPY --from=jiabro:builder /app/log4rs.yaml /app/log4rs.yaml
COPY --from=jiabro:builder /app/.env /app/.env
COPY --from=jiabro:builder /app/log /app/log

CMD ["/app/jiabro"]