FROM python:3.12-alpine
WORKDIR /app
# v2.8.10：hosts 公版化——容器内直接 SSH 路由器（连接信息全从设置读）
# 需要 sshpass（非交互密码）+ openssh-client（ssh 客户端本体；alpine 默认不带）
RUN apk add --no-cache sshpass openssh-client
# v3.24：CD2 API（gRPC）通道——115 的列目录/移动/删除走这个通道，不再用 WebDAV。
# 版本与宿主机 /root/.hermes/tools/cd2api/.venv 对齐（pb2 生成物按此版本编译）。
RUN pip install --no-cache-dir grpcio==1.86.0 protobuf==7.36.2
COPY monitor.py .
COPY static/ static/
COPY cd2api/ cd2api/
ENV PYTHONUNBUFFERED=1
EXPOSE 8620
CMD ["python", "-u", "monitor.py"]
