# FastAPI 应用：提供 WebSocket 接口和状态接口
import asyncio
import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Query
from fastapi.responses import JSONResponse
from typing import Optional
from app.manager import StreamManager
from app.capture import CameraCapture
import os

app = FastAPI(title="视频流共享服务 - udp_pcm/streamer")

# 下面实现 start/stop camera 的回调，注意要在主线程的 event loop 中调度 StreamManager.broadcast_frame
def frame_callback_wrapper(frame_bytes: bytes):
    """线程安全地将帧发送到 asyncio loop"""
    try:
        loop = asyncio.get_running_loop()
        asyncio.run_coroutine_threadsafe(manager.broadcast_frame(frame_bytes), loop)
    except RuntimeError:
        # 如果没有运行中的 loop，忽略
        pass

def start_camera():
    # 启动 camera_capture（线程）
    global camera
    if camera is None:
        camera = CameraCapture(frame_callback=frame_callback_wrapper,
                               device=int(os.environ.get("CAM_DEVICE", "0")),
                               fps=float(os.environ.get("CAM_FPS", "20")),
                               width=int(os.environ.get("CAM_W", "640")),
                               height=int(os.environ.get("CAM_H", "480")))
    camera.start()
    print("摄像头已启动")

def stop_camera():
    global camera
    if camera:
        camera.stop()
        camera = None
    print("摄像头已停止")

# 创建 manager 单例
camera = None
manager = StreamManager(start_camera_cb=start_camera, stop_camera_cb=stop_camera)

@app.get("/status")
async def status():
    """
    返回当前订阅者数量和摄像头状态
    """
    cnt = await manager.get_subscriber_count()
    cam_running = camera is not None
    return JSONResponse({"subscribers": cnt, "camera_running": cam_running})

@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket, service: Optional[str] = Query(None)):
    """
    WebSocket 订阅接口
    - service: 可选参数，用于标识订阅者（例如服务名）
    连接后服务端会不断向客户端发送 JPEG binary 帧
    客户端也可以发送控制消息（占位）
    """
    # 确保接受 WebSocket
    await ws.accept()
    sid = service or f"anonymous-{id(ws)}"
    # 将订阅者添加到 manager，获取队列
    q = await manager.subscribe(sid)
    print(f"新订阅: {sid}")
    try:
        while True:
            # 等待最新一帧（超时以便检测 ping/pong 或关闭）
            try:
                # 我们使用 timeout 以便能及时响应断连等
                frame_bytes = await asyncio.wait_for(q.get(), timeout=30.0)
            except asyncio.TimeoutError:
                # 超时后继续等待（也可发送心跳）
                # 也可以检查 ws.client_state 或 ping/pong
                continue
            # 发送二进制帧到 WebSocket 客户端
            try:
                await ws.send_bytes(frame_bytes)
            except Exception:
                # 发送失败则认为客户端断开
                break
    except WebSocketDisconnect:
        pass
    finally:
        # 确保取消订阅并关闭 ws
        await manager.unsubscribe(sid)
        try:
            await ws.close()
        except Exception:
            pass
        print(f"已取消订阅: {sid}")

if __name__ == "__main__":
    # 以 uvicorn 启动
    uvicorn.run("app.main:app", host="0.0.0.0", port=8000, reload=False)
