# 测试客户端：连接 WebSocket，接收 JPEG bytes 并显示
import asyncio
import websockets
import numpy as np
import cv2

async def run(uri):
    async with websockets.connect(uri) as ws:
        print("已连接", uri)
        try:
            while True:
                b = await ws.recv()
                if isinstance(b, str):
                    # 如果服务端发来文本，忽略或打印
                    print("recv text:", b)
                    continue
                arr = np.frombuffer(b, dtype=np.uint8)
                img = cv2.imdecode(arr, cv2.IMREAD_COLOR)
                if img is not None:
                    cv2.imshow("frame", img)
                    if cv2.waitKey(1) & 0xFF == ord('q'):
                        break
        except Exception as e:
            print("连接异常:", e)

if __name__ == '__main__':
    uri = "ws://localhost:8000/ws?service=test_client"
    asyncio.run(run(uri))
