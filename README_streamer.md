# udp_pcm - 视频流共享服务（示例实现）

说明：本示例实现一个独立的"视频流共享服务"。摄像头由单一进程打开并读取帧，多客户端（或微服务）可以通过 WebSocket 订阅同一帧流，服务端会对每个订阅者分发最新的 JPEG 帧。

目录结构（建议）:
- app/
  - main.py         # FastAPI 应用（WebSocket + /status）
  - capture.py      # 摄像头读取线程，将帧编码为 JPEG bytes
  - manager.py      # StreamManager，管理订阅者与帧广播
- scripts/
  - test_client.py  # 测试客户端
- requirements.txt

快速开始
1. 安装依赖（推荐使用虚拟环境）
   pip install -r requirements.txt

2. 启动服务
   在仓库根目录运行：
   python -m app.main

   默认监听 0.0.0.0:8000。可用环境变量调整摄像头参数：
   - CAM_DEVICE (默认 0)
   - CAM_FPS (默认 20)
   - CAM_W CAM_H (默认 640x480)

3. 订阅测试（WebSocket）
   你可以用 WebSocket 客户端（例如 Python 的 websockets，或浏览器 JS）连接：
   ws://<server>:8000/ws?service=myservice

   每次服务器发送的是 JPEG 二进制帧，你需要把它解码后显示或保存：
   - Python 客户端可用 OpenCV: np.frombuffer -> cv2.imdecode
   - 浏览器端可将二进制转成 Blob 并设置为 <img> 的 src（URL.createObjectURL）

扩展点（可按需实现）
- 支持 MJPEG over HTTP（/mjpeg）
- 支持转发到 RTMP/RTSP（用 FFmpeg 子进程）
- 支持鉴权（Token、API Key）
- 支持按服务做不同分辨率/码率（服务订阅时带参数）
- 支持统计、日志、限流

注意事项
- 如果摄像头是网络摄像头（RTSP 等），请按照设备要求调整 VideoCapture 的参数与重连策略。
- 用于生产时建议加上鉴权、TLS（HTTPS/WSS）、更稳健的错误/重连处理与监控。
