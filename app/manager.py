# StreamManager: 管理订阅者和帧分发
import asyncio
from typing import Dict, Any, Optional, Callable

class StreamManager:
    """
    单例式的流管理器（可以在 app 启动时创建一个实例）
    - subscribers: 存放订阅者的队列和 metadata
    - start_camera_cb / stop_camera_cb: 回调，用于懒加载/停止摄像头采集
    """
    def __init__(self, start_camera_cb: Callable[[], None], stop_camera_cb: Callable[[], None]):
        # key -> {"queue": asyncio.Queue, "meta": ...}
        self.subscribers: Dict[str, Dict[str, Any]] = {}
        self.lock = asyncio.Lock()
        self.start_camera_cb = start_camera_cb
        self.stop_camera_cb = stop_camera_cb

    async def subscribe(self, subscriber_id: str) -> asyncio.Queue:
        """
        添加订阅者，返回该订阅者的队列用于接收帧（bytes）
        subscriber_id: 唯一标识（例如服务名+uuid）
        """
        async with self.lock:
            if subscriber_id in self.subscribers:
                return self.subscribers[subscriber_id]["queue"]
            # 每个订阅者维护一个队列，maxsize=1 保证只保留最新一帧
            q: asyncio.Queue = asyncio.Queue(maxsize=1)
            self.subscribers[subscriber_id] = {"queue": q}
            # 如果这是第一个订阅者，触发摄像头启动
            if len(self.subscribers) == 1:
                # 可能是同步回调，放到 loop 里执行
                self.start_camera_cb()
            return q

    async def unsubscribe(self, subscriber_id: str):
        """
        取消订阅并清理
        """
        async with self.lock:
            if subscriber_id in self.subscribers:
                # 尝试清理队列
                try:
                    q = self.subscribers[subscriber_id]["queue"]
                    while not q.empty():
                        q.get_nowait()
                except Exception:
                    pass
                del self.subscribers[subscriber_id]
                # 如果没有订阅者了，停止摄像头
                if len(self.subscribers) == 0:
                    self.stop_camera_cb()

    async def broadcast_frame(self, frame_bytes: bytes):
        """
        将一帧广播给所有订阅者；采用覆盖策略：如果队列已满则丢弃旧帧并放入新帧
        """
        async with self.lock:
            # 使用 list(self.subscribers.items()) 以防在循环中被修改
            for sid, info in list(self.subscribers.items()):
                q: asyncio.Queue = info["queue"]
                # 非阻塞放入最新帧：如果队列满则先取出旧值再放
                try:
                    if q.full():
                        try:
                            q.get_nowait()
                        except Exception:
                            pass
                    q.put_nowait(frame_bytes)
                except asyncio.QueueFull:
                    # 极端情况下仍然满，忽略该订阅者这一帧
                    pass

    async def get_subscriber_count(self) -> int:
        async with self.lock:
            return len(self.subscribers)
