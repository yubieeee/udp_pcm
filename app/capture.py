# Camera capture 线程：打开摄像头、循环读取帧并调用回调
import threading
import time
import cv2
import asyncio
from typing import Callable, Optional

class CameraCapture:
    """
    使用独立线程进行摄像头读取，并把编码后的帧通过回调发送回 asyncio loop。
    设计要点：
    - 提供 start() / stop()，start 会在新线程里读取摄像头
    - 每读取一帧就编码为 JPEG bytes，然后通过 async 回调将帧交给 StreamManager
    """
    def __init__(self, frame_callback: Callable[[bytes], None], device=0, fps: float = 20.0, width: int = 640, height: int = 480):
        """
        frame_callback: 一个同步或异步回调（但这里我们在读取线程中使用 loop.call_soon_threadsafe 封装）
        device: 摄像头设备索引（0 或者 rtsp/url）
        """
        self.device = device
        self.frame_callback = frame_callback
        self.width = width
        self.height = height
        self.fps = fps
        self._running = False
        self._thread: Optional[threading.Thread] = None
        self._cap = None

    def _open_camera(self):
        # 这里使用 OpenCV VideoCapture；可以扩展为 rtsp/usb 等
        cap = cv2.VideoCapture(self.device)
        # 设置分辨率（视摄像头支持情况）
        cap.set(cv2.CAP_PROP_FRAME_WIDTH, self.width)
        cap.set(cv2.CAP_PROP_FRAME_HEIGHT, self.height)
        # 注意：对网络流可能需要额外参数
        return cap

    def start(self):
        if self._running:
            return
        self._running = True
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self):
        self._running = False
        if self._thread:
            self._thread.join(timeout=2.0)
            self._thread = None
        # 释放 cap
        try:
            if self._cap:
                self._cap.release()
                self._cap = None
        except Exception:
            pass

    def _run(self):
        # 打开摄像头
        self._cap = self._open_camera()
        if not self._cap or not self._cap.isOpened():
            print("CameraCapture: 无法打开摄像头，请检查设备或路径:", self.device)
            self._running = False
            return
        # 读取循环
        interval = 1.0 / max(1.0, self.fps)
        while self._running:
            ret, frame = self._cap.read()
            if not ret:
                # 读取失败，稍等后重试
                time.sleep(0.1)
                continue
            # 将帧编码为 JPEG bytes（较小的数据便于网络传输）
            ret2, buf = cv2.imencode('.jpg', frame, [int(cv2.IMWRITE_JPEG_QUALITY), 80])
            if not ret2:
                continue
            frame_bytes = buf.tobytes()
            # 调用回调（可能需要线程安全地调度至 asyncio loop）
            try:
                # 如果回调是被封装在 loop.call_soon_threadsafe，则这里直接调用
                self.frame_callback(frame_bytes)
            except Exception:
                # 忽略回调错误，继续循环
                pass
            time.sleep(interval)
