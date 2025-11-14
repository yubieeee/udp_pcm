#!/usr/bin/env python3
"""
UDP音视频流推送客户端 (PCM音频版本)
使用OpenCV捕获摄像头视频，PyAudio录制PCM音频，通过UDP发送
"""

import socket
import threading
import time
import cv2
import numpy as np
import logging
import struct
from queue import Queue, Empty, Full
from typing import Optional, Tuple
from dataclasses import dataclass

try:
    import pyaudio
    AUDIO_AVAILABLE = True
except ImportError:
    AUDIO_AVAILABLE = False
    logging.warning("PyAudio not available, audio will be disabled")

# 配置日志
logger = logging.getLogger(__name__)
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)

# 帧类型
class FrameType:
    JPEG_VIDEO = 0
    OPUS_AUDIO = 1
    PCM_AUDIO = 2   # PCM格式
    H264_VIDEO = 3

@dataclass
class UDPFrameHeader:
    """UDP帧头结构（28字节）"""
    frame_id: int
    packet_id: int
    total_packets: int
    data_size: int
    timestamp_ms: int
    frame_type: int
    reserved: bytes = b'\x00\x00\x00'
    
    def to_bytes(self) -> bytes:
        # 结构体大小：4+4+4+4+8+1+3 = 28字节
        return struct.pack('=IIIIQB3s', 
                          self.frame_id, 
                          self.packet_id, 
                          self.total_packets, 
                          self.data_size, 
                          self.timestamp_ms, 
                          self.frame_type, 
                          self.reserved)


class VideoCapturer:
    """摄像头视频捕获器"""
    
    def __init__(self, camera_id=0, width=640, height=480, fps=30, quality=80):
        self.camera_id = camera_id
        self.width = width
        self.height = height
        self.fps = fps
        self.quality = quality
        
        self.cap = None
        self.running = False
        self.capture_thread = None
        self.frame_queue = Queue(maxsize=10)
        
    def start(self):
        """启动视频捕获"""
        try:
            self.cap = cv2.VideoCapture(self.camera_id)
            
            if not self.cap.isOpened():
                logger.error(f"Cannot open camera {self.camera_id}")
                return False
            
            # 设置摄像头参数
            self.cap.set(cv2.CAP_PROP_FRAME_WIDTH, self.width)
            self.cap.set(cv2.CAP_PROP_FRAME_HEIGHT, self.height)
            self.cap.set(cv2.CAP_PROP_FPS, self.fps)
            
            # 获取实际参数
            actual_width = int(self.cap.get(cv2.CAP_PROP_FRAME_WIDTH))
            actual_height = int(self.cap.get(cv2.CAP_PROP_FRAME_HEIGHT))
            actual_fps = self.cap.get(cv2.CAP_PROP_FPS)
            
            self.running = True
            self.capture_thread = threading.Thread(target=self._capture_loop, daemon=True)
            self.capture_thread.start()
            
            logger.info(f"✓ Video capture started: {actual_width}x{actual_height}@{actual_fps}fps, quality={self.quality}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to start video capture: {e}")
            return False
    
    def _capture_loop(self):
        """视频捕获循环"""
        frame_interval = 1.0 / self.fps
        last_time = time.time()
        
        while self.running:
            try:
                ret, frame = self.cap.read()
                if not ret:
                    logger.warning("Failed to read frame")
                    continue
                
                # 控制帧率
                current_time = time.time()
                elapsed = current_time - last_time
                if elapsed < frame_interval:
                    time.sleep(frame_interval - elapsed)
                
                # 编码为JPEG
                encode_params = [cv2.IMWRITE_JPEG_QUALITY, self.quality]
                ret, jpeg_data = cv2.imencode('.jpg', frame, encode_params)
                
                if ret:
                    timestamp = int(time.time() * 1000)
                    try:
                        self.frame_queue.put_nowait((jpeg_data.tobytes(), timestamp))
                    except Full:
                        # 丢弃最老的帧
                        try:
                            self.frame_queue.get_nowait()
                            self.frame_queue.put_nowait((jpeg_data.tobytes(), timestamp))
                        except:
                            pass
                
                last_time = time.time()
                
            except Exception as e:
                logger.error(f"Video capture error: {e}")
    
    def get_frame(self, timeout=0.1) -> Optional[Tuple[bytes, int]]:
        """获取视频帧"""
        try:
            return self.frame_queue.get(timeout=timeout)
        except Empty:
            return None
    
    def stop(self):
        """停止视频捕获"""
        self.running = False
        
        if self.capture_thread:
            self.capture_thread.join(timeout=1.0)
        
        if self.cap:
            self.cap.release()
            self.cap = None
        
        logger.info("Video capture stopped")


class AudioRecorder:
    """PCM音频录制器"""
    
    def __init__(self, sample_rate=16000, channels=1, chunk_size=320):
        self.sample_rate = sample_rate
        self.channels = channels
        self.chunk_size = chunk_size  # 20ms @ 16kHz
        
        self.pyaudio = None
        self.stream = None
        self.running = False
        self.record_thread = None
        self.audio_queue = Queue(maxsize=50)
        
        if not AUDIO_AVAILABLE:
            logger.warning("PyAudio not available")
            return
    
    def start(self):
        """启动音频录制"""
        if not AUDIO_AVAILABLE:
            return False
            
        try:
            self.pyaudio = pyaudio.PyAudio()
            
            self.stream = self.pyaudio.open(
                format=pyaudio.paInt16,
                channels=self.channels,
                rate=self.sample_rate,
                input=True,
                frames_per_buffer=self.chunk_size
            )
            
            self.running = True
            self.record_thread = threading.Thread(target=self._record_loop, daemon=True)
            self.record_thread.start()
            
            logger.info(f"✓ Audio recording started: {self.sample_rate}Hz, {self.channels}ch (PCM)")
            return True
            
        except Exception as e:
            logger.error(f"Failed to start audio recording: {e}")
            return False
    
    def _record_loop(self):
        """音频录制循环"""
        while self.running:
            try:
                if self.stream and self.stream.is_active():
                    pcm_data = self.stream.read(self.chunk_size, exception_on_overflow=False)
                    timestamp = int(time.time() * 1000)
                    
                    try:
                        self.audio_queue.put_nowait((pcm_data, timestamp))
                    except Full:
                        # 丢弃最老的音频数据
                        try:
                            self.audio_queue.get_nowait()
                            self.audio_queue.put_nowait((pcm_data, timestamp))
                        except:
                            pass
                            
            except Exception as e:
                logger.error(f"Audio recording error: {e}")
    
    def get_audio(self, timeout=0.1) -> Optional[Tuple[bytes, int]]:
        """获取音频数据"""
        try:
            return self.audio_queue.get(timeout=timeout)
        except Empty:
            return None
    
    def stop(self):
        """停止音频录制"""
        self.running = False
        
        if self.record_thread:
            self.record_thread.join(timeout=1.0)
        
        if self.stream:
            self.stream.stop_stream()
            self.stream.close()
            self.stream = None
        
        if self.pyaudio:
            self.pyaudio.terminate()
            self.pyaudio = None
        
        logger.info("Audio recording stopped")


class UDPPCMStreamSender:
    """UDP音视频流推送器（PCM音频版本）"""
    
    def __init__(self, target_host='127.0.0.1', target_port=9001, 
                 max_packet_size=1400, enable_audio=True,
                 camera_id=0, video_width=640, video_height=480, video_fps=30, video_quality=80,
                 audio_sample_rate=16000, audio_channels=1):
        
        self.target_host = target_host
        self.target_port = target_port
        self.max_packet_size = max_packet_size
        self.enable_audio = enable_audio and AUDIO_AVAILABLE
        
        self.udp_socket = None
        self.running = False
        
        # 线程
        self.video_send_thread = None
        self.audio_send_thread = None
        self.stop_event = threading.Event()
        
        # 视频捕获器
        self.video_capturer = VideoCapturer(
            camera_id=camera_id,
            width=video_width,
            height=video_height,
            fps=video_fps,
            quality=video_quality
        )
        
        # 音频录制器
        self.audio_recorder = None
        if self.enable_audio:
            self.audio_recorder = AudioRecorder(
                sample_rate=audio_sample_rate,
                channels=audio_channels
            )
        
        # 帧计数器
        self.video_frame_id = 0
        self.audio_frame_id = 0
        
        # 统计信息
        self.stats = {
            'video_frames_sent': 0,
            'video_packets_sent': 0,
            'video_bytes_sent': 0,
            'audio_frames_sent': 0,
            'audio_packets_sent': 0,
            'audio_bytes_sent': 0,
            'send_errors': 0
        }
        
        logger.info(f"UDP PCM Sender initialized: {target_host}:{target_port}, audio={'enabled' if self.enable_audio else 'disabled'}")
    
    def _init_socket(self) -> bool:
        """初始化UDP套接字"""
        try:
            self.udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            self.udp_socket.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 2 * 1024 * 1024)
            
            logger.info(f"✓ UDP socket initialized for {self.target_host}:{self.target_port}")
            return True
        except Exception as e:
            logger.error(f"Socket init failed: {e}")
            return False
    
    def _send_frame_data(self, frame_data: bytes, frame_type: int, frame_id: int, timestamp: int):
        """发送帧数据（支持分包）"""
        try:
            # 计算需要的包数
            max_payload_size = self.max_packet_size - 28  # 减去头部大小
            total_packets = (len(frame_data) + max_payload_size - 1) // max_payload_size
            
            for packet_id in range(total_packets):
                start_pos = packet_id * max_payload_size
                end_pos = min(start_pos + max_payload_size, len(frame_data))
                payload = frame_data[start_pos:end_pos]
                
                # 创建帧头
                header = UDPFrameHeader(
                    frame_id=frame_id,
                    packet_id=packet_id,
                    total_packets=total_packets,
                    data_size=len(payload),
                    timestamp_ms=timestamp,
                    frame_type=frame_type
                )
                
                # 发送数据包
                packet_data = header.to_bytes() + payload
                self.udp_socket.sendto(packet_data, (self.target_host, self.target_port))
                
                if frame_type == FrameType.JPEG_VIDEO:
                    self.stats['video_packets_sent'] += 1
                    self.stats['video_bytes_sent'] += len(packet_data)
                elif frame_type == FrameType.PCM_AUDIO:
                    self.stats['audio_packets_sent'] += 1
                    self.stats['audio_bytes_sent'] += len(packet_data)
            
            return True
            
        except Exception as e:
            logger.error(f"Send frame error: {e}")
            self.stats['send_errors'] += 1
            return False
    
    def _video_send_loop(self):
        """视频发送循环"""
        logger.info("Video send thread started")
        
        while not self.stop_event.is_set():
            try:
                frame_data = self.video_capturer.get_frame(timeout=0.1)
                if frame_data:
                    jpeg_data, timestamp = frame_data
                    
                    if self._send_frame_data(jpeg_data, FrameType.JPEG_VIDEO, self.video_frame_id, timestamp):
                        self.stats['video_frames_sent'] += 1
                        
                        if self.video_frame_id % 30 == 0:
                            logger.info(f"[VIDEO] Sent frame #{self.video_frame_id} @ {timestamp}ms ({len(jpeg_data)} bytes)")
                    
                    self.video_frame_id += 1
                    
            except Exception as e:
                logger.error(f"Video send error: {e}")
        
        logger.info("Video send thread stopped")
    
    def _audio_send_loop(self):
        """音频发送循环"""
        if not self.enable_audio or not self.audio_recorder:
            return
            
        logger.info("Audio send thread started")
        
        while not self.stop_event.is_set():
            try:
                audio_data = self.audio_recorder.get_audio(timeout=0.1)
                if audio_data:
                    pcm_data, timestamp = audio_data
                    
                    if self._send_frame_data(pcm_data, FrameType.PCM_AUDIO, self.audio_frame_id, timestamp):
                        self.stats['audio_frames_sent'] += 1
                        
                        if self.audio_frame_id % 50 == 0:
                            logger.info(f"[AUDIO] Sent frame #{self.audio_frame_id} @ {timestamp}ms ({len(pcm_data)} bytes)")
                    
                    self.audio_frame_id += 1
                    
            except Exception as e:
                logger.error(f"Audio send error: {e}")
        
        logger.info("Audio send thread stopped")
    
    def start(self):
        """启动推流"""
        if not self._init_socket():
            return False
        
        # 启动视频捕获
        if not self.video_capturer.start():
            logger.error("Failed to start video capture")
            return False
        
        # 启动音频录制
        if self.enable_audio and self.audio_recorder:
            if not self.audio_recorder.start():
                logger.warning("Audio failed, continuing video-only")
                self.enable_audio = False
        
        self.running = True
        self.stop_event.clear()
        
        # 启动发送线程
        self.video_send_thread = threading.Thread(target=self._video_send_loop, daemon=True)
        self.video_send_thread.start()
        
        if self.enable_audio:
            self.audio_send_thread = threading.Thread(target=self._audio_send_loop, daemon=True)
            self.audio_send_thread.start()
        
        logger.info("✓✓✓ UDP PCM stream sender started ✓✓✓")
        return True
    
    def stop(self):
        """停止推流"""
        logger.info("Stopping sender...")
        
        self.running = False
        self.stop_event.set()
        
        # 停止捕获器
        self.video_capturer.stop()
        if self.audio_recorder:
            self.audio_recorder.stop()
        
        # 等待线程结束
        if self.video_send_thread:
            self.video_send_thread.join(timeout=1.0)
        if self.audio_send_thread:
            self.audio_send_thread.join(timeout=1.0)
        
        # 关闭套接字
        if self.udp_socket:
            try:
                self.udp_socket.close()
            except:
                pass
        
        logger.info("Sender stopped")
    
    def get_stats(self) -> dict:
        """获取统计信息"""
        return self.stats.copy()
    
    def is_running(self) -> bool:
        """检查是否正在运行"""
        return self.running and (
            (self.video_send_thread and self.video_send_thread.is_alive()) or
            (self.audio_send_thread and self.audio_send_thread.is_alive())
        )


# 测试代码
if __name__ == "__main__":
    print("=== UDP PCM Audio/Video Stream Sender ===")
    print("Press Ctrl+C to stop\n")
    
    # 创建推流器
    sender = UDPPCMStreamSender(
        target_host='127.0.0.1',  # 目标主机
        target_port=9001,         # 目标端口
        enable_audio=True,        # 启用音频
        camera_id=0,              # 摄像头ID
        video_width=640,          # 视频宽度
        video_height=480,         # 视频高度
        video_fps=30,             # 视频帧率
        video_quality=80,         # JPEG质量
        audio_sample_rate=16000,  # 音频采样率
        audio_channels=1          # 音频声道数
    )
    
    if not sender.start():
        print("Failed to start sender")
        exit(1)
    
    print(f"Streaming to {sender.target_host}:{sender.target_port}")
    print("Make sure the receiver is running...")
    
    try:
        start_time = time.time()
        last_stats_time = start_time
        
        while True:
            time.sleep(1)
            
            current_time = time.time()
            if current_time - last_stats_time >= 5:  # 每5秒显示统计
                stats = sender.get_stats()
                elapsed = current_time - start_time
                
                print(f"\n=== Stats (Running {elapsed:.1f}s) ===")
                print(f"Video: {stats['video_frames_sent']} frames, {stats['video_packets_sent']} packets, {stats['video_bytes_sent']/1024:.1f}KB")
                if sender.enable_audio:
                    print(f"Audio: {stats['audio_frames_sent']} frames, {stats['audio_packets_sent']} packets, {stats['audio_bytes_sent']/1024:.1f}KB")
                print(f"Errors: {stats['send_errors']}")
                
                last_stats_time = current_time
                
    except KeyboardInterrupt:
        print("\nInterrupted")
    finally:
        sender.stop()
        print("Sender stopped")