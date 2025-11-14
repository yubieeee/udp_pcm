#!/usr/bin/env python3
"""
UDP音视频流接收客户端 (PCM音频版本)
不需要opuslib，直接播放PCM数据
"""

import socket
import threading
import time
import cv2
import numpy as np
import logging
import struct
from queue import Queue, Empty, Full
from typing import Optional, Dict, Tuple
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
    reserved: bytes
    
    @classmethod
    def from_bytes(cls, data: bytes):
        # 结构体大小：4+4+4+4+8+1+3 = 28字节
        if len(data) < 28:
            raise ValueError(f"Invalid header size: {len(data)}")
        unpacked = struct.unpack('=IIIIQB3s', data[:28])
        return cls(*unpacked)


class PCMAudioPlayer:
    """PCM音频播放器"""
    
    def __init__(self, sample_rate=16000, channels=1):
        self.sample_rate = sample_rate
        self.channels = channels
        self.pyaudio = None
        self.stream = None
        self.running = False
        self.audio_queue = Queue(maxsize=100)
        self.play_thread = None
        
        if not AUDIO_AVAILABLE:
            logger.warning("PyAudio not available")
            return
        
    def start(self):
        """启动音频播放"""
        if not AUDIO_AVAILABLE:
            return False
            
        try:
            self.pyaudio = pyaudio.PyAudio()
            
            self.stream = self.pyaudio.open(
                format=pyaudio.paInt16,
                channels=self.channels,
                rate=self.sample_rate,
                output=True,
                frames_per_buffer=320  # 20ms @ 16kHz
            )
            
            self.running = True
            self.play_thread = threading.Thread(target=self._play_loop, daemon=True)
            self.play_thread.start()
            
            logger.info(f"✓ Audio player started: {self.sample_rate}Hz, {self.channels}ch (PCM)")
            return True
            
        except Exception as e:
            logger.error(f"Failed to start audio: {e}")
            return False
    
    def _play_loop(self):
        """播放循环"""
        while self.running:
            try:
                pcm_data, timestamp = self.audio_queue.get(timeout=0.1)
                
                if self.stream and self.stream.is_active():
                    self.stream.write(pcm_data)
                    
            except Empty:
                continue
            except Exception as e:
                logger.error(f"Audio play error: {e}")
    
    def put_audio(self, pcm_data: bytes, timestamp: int):
        """添加PCM数据到播放队列"""
        try:
            self.audio_queue.put_nowait((pcm_data, timestamp))
        except Full:
            try:
                self.audio_queue.get_nowait()
                self.audio_queue.put_nowait((pcm_data, timestamp))
            except:
                pass
    
    def stop(self):
        """停止播放"""
        self.running = False
        
        if self.play_thread:
            self.play_thread.join(timeout=1.0)
        
        if self.stream:
            self.stream.stop_stream()
            self.stream.close()
            self.stream = None
        
        if self.pyaudio:
            self.pyaudio.terminate()
            self.pyaudio = None
        
        logger.info("Audio player stopped")


class UDPPCMStreamReader:
    """UDP音视频流接收器（PCM音频版本）"""
    
    def __init__(self, listen_port: int = 9001, buffer_size: int = 30, 
                 enable_audio: bool = True, audio_sample_rate: int = 16000, audio_channels: int = 1):
        self.listen_port = listen_port
        self.buffer_size = buffer_size
        self.enable_audio = enable_audio and AUDIO_AVAILABLE
        
        self.udp_socket = None
        self.connected = False
        
        self.receive_thread = None
        self.video_decode_thread = None
        self.stop_event = threading.Event()
        
        self.video_frame_queue = Queue(maxsize=buffer_size)
        self.video_data_queue = Queue(maxsize=buffer_size)
        
        self.video_buffers: Dict[int, Dict[int, bytes]] = {}
        self.video_info: Dict[int, Tuple] = {}
        
        self.audio_buffers: Dict[int, Dict[int, bytes]] = {}
        self.audio_info: Dict[int, Tuple] = {}
        
        self.audio_player = None
        if self.enable_audio:
            self.audio_player = PCMAudioPlayer(sample_rate=audio_sample_rate, channels=audio_channels)
        
        self.stats = {
            'video_packets': 0,
            'video_frames': 0,
            'video_dropped': 0,
            'video_errors': 0,
            'audio_packets': 0,
            'audio_frames': 0,
            'audio_dropped': 0,
        }
        
        self.base_timestamp = None
        self.last_video_ts = 0
        self.last_audio_ts = 0
        
        logger.info(f"UDP PCM Reader initialized: port={listen_port}, audio={'enabled' if self.enable_audio else 'disabled'}")
    
    def _init_socket(self) -> bool:
        try:
            self.udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            self.udp_socket.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 2 * 1024 * 1024)
            self.udp_socket.bind(('0.0.0.0', self.listen_port))
            self.udp_socket.settimeout(0.5)
            
            self.connected = True
            logger.info(f"✓ UDP socket bound to port {self.listen_port}")
            return True
        except Exception as e:
            logger.error(f"Socket init failed: {e}")
            return False
    
    def _receive_loop(self):
        logger.info("UDP receive thread started")
        
        while not self.stop_event.is_set():
            try:
                data, addr = self.udp_socket.recvfrom(65535)
                
                if len(data) < 28:  # 头部大小是28字节
                    continue
                
                header = UDPFrameHeader.from_bytes(data[:28])
                payload = data[28:28 + header.data_size]  # 从第28字节开始是payload
                
                if self.base_timestamp is None:
                    self.base_timestamp = header.timestamp_ms
                
                if header.frame_type == FrameType.JPEG_VIDEO:
                    self.stats['video_packets'] += 1
                    self._process_video_packet(header, payload)
                elif header.frame_type == FrameType.PCM_AUDIO:
                    self.stats['audio_packets'] += 1
                    self._process_audio_packet(header, payload)
                    
            except socket.timeout:
                continue
            except Exception as e:
                if not self.stop_event.is_set():
                    logger.error(f"Receive error: {e}")
        
        logger.info("UDP receive thread stopped")
    
    def _process_video_packet(self, header, payload):
        frame_id = header.frame_id
        packet_id = header.packet_id
        total_packets = header.total_packets
        
        if frame_id not in self.video_buffers:
            if len(self.video_buffers) > 10:
                old_frames = sorted(self.video_buffers.keys())[:-10]
                for old_id in old_frames:
                    del self.video_buffers[old_id]
                    if old_id in self.video_info:
                        del self.video_info[old_id]
                    self.stats['video_dropped'] += 1
            
            self.video_buffers[frame_id] = {}
            self.video_info[frame_id] = (total_packets, header.timestamp_ms)
        
        self.video_buffers[frame_id][packet_id] = payload
        
        if len(self.video_buffers[frame_id]) == total_packets:
            frame_data = bytearray()
            for i in range(total_packets):
                if i in self.video_buffers[frame_id]:
                    frame_data.extend(self.video_buffers[frame_id][i])
                else:
                    del self.video_buffers[frame_id]
                    del self.video_info[frame_id]
                    return
            
            try:
                self.video_data_queue.put_nowait((bytes(frame_data), header.timestamp_ms))
                self.stats['video_frames'] += 1
                self.last_video_ts = header.timestamp_ms
                
                if frame_id % 30 == 0:
                    logger.info(f"[VIDEO] Frame #{frame_id} @ {header.timestamp_ms}ms ({len(frame_data)} bytes)")
            except Full:
                try:
                    self.video_data_queue.get_nowait()
                    self.video_data_queue.put_nowait((bytes(frame_data), header.timestamp_ms))
                except:
                    pass
            
            del self.video_buffers[frame_id]
            del self.video_info[frame_id]
    
    def _process_audio_packet(self, header, payload):
        if not self.enable_audio or not self.audio_player:
            return
        
        frame_id = header.frame_id
        packet_id = header.packet_id
        total_packets = header.total_packets
        
        if frame_id not in self.audio_buffers:
            if len(self.audio_buffers) > 20:
                old_frames = sorted(self.audio_buffers.keys())[:-20]
                for old_id in old_frames:
                    del self.audio_buffers[old_id]
                    if old_id in self.audio_info:
                        del self.audio_info[old_id]
                    self.stats['audio_dropped'] += 1
            
            self.audio_buffers[frame_id] = {}
            self.audio_info[frame_id] = (total_packets, header.timestamp_ms)
        
        self.audio_buffers[frame_id][packet_id] = payload
        
        if len(self.audio_buffers[frame_id]) == total_packets:
            audio_data = bytearray()
            for i in range(total_packets):
                if i in self.audio_buffers[frame_id]:
                    audio_data.extend(self.audio_buffers[frame_id][i])
                else:
                    del self.audio_buffers[frame_id]
                    del self.audio_info[frame_id]
                    return
            
            # 直接播放PCM数据
            self.audio_player.put_audio(bytes(audio_data), header.timestamp_ms)
            self.stats['audio_frames'] += 1
            self.last_audio_ts = header.timestamp_ms
            
            if frame_id % 50 == 0:
                logger.info(f"[AUDIO] Frame #{frame_id} @ {header.timestamp_ms}ms ({len(audio_data)} bytes)")
            
            del self.audio_buffers[frame_id]
            del self.audio_info[frame_id]
    
    def _video_decode_loop(self):
        logger.info("Video decode thread started")
        
        while not self.stop_event.is_set():
            try:
                frame_data, timestamp = self.video_data_queue.get(timeout=0.5)
                
                img_array = np.frombuffer(frame_data, dtype=np.uint8)
                frame = cv2.imdecode(img_array, cv2.IMREAD_COLOR)
                
                if frame is None or frame.size == 0:
                    self.stats['video_errors'] += 1
                    continue
                
                try:
                    self.video_frame_queue.put_nowait((frame, timestamp))
                except Full:
                    try:
                        self.video_frame_queue.get_nowait()
                        self.video_frame_queue.put_nowait((frame, timestamp))
                    except:
                        pass
            except Empty:
                continue
            except Exception as e:
                logger.error(f"Decode error: {e}")
        
        logger.info("Video decode thread stopped")
    
    def start(self):
        if not self._init_socket():
            return False
        
        if self.enable_audio and self.audio_player:
            if not self.audio_player.start():
                logger.warning("Audio failed, continuing video-only")
        
        self.stop_event.clear()
        
        self.receive_thread = threading.Thread(target=self._receive_loop, daemon=True)
        self.receive_thread.start()
        
        self.video_decode_thread = threading.Thread(target=self._video_decode_loop, daemon=True)
        self.video_decode_thread.start()
        
        logger.info("✓✓✓ UDP PCM stream reader started ✓✓✓")
        return True
    
    def get_frame(self, timeout: float = 0.1) -> Optional[Tuple]:
        try:
            return self.video_frame_queue.get(timeout=timeout)
        except Empty:
            return None
    
    def stop(self):
        logger.info("Stopping reader...")
        
        self.stop_event.set()
        self.connected = False
        
        if self.audio_player:
            self.audio_player.stop()
        
        if self.udp_socket:
            try:
                self.udp_socket.close()
            except:
                pass
        
        if self.video_decode_thread:
            self.video_decode_thread.join(timeout=1.0)
        if self.receive_thread:
            self.receive_thread.join(timeout=1.0)
        
        logger.info("Reader stopped")
    
    def get_stats(self) -> dict:
        stats = self.stats.copy()
        stats['last_video_ts'] = self.last_video_ts
        stats['last_audio_ts'] = self.last_audio_ts
        stats['av_sync_diff'] = abs(self.last_video_ts - self.last_audio_ts)
        return stats
    
    def is_running(self) -> bool:
        return (self.receive_thread and self.receive_thread.is_alive()) or \
               (self.video_decode_thread and self.video_decode_thread.is_alive())


# 测试代码
if __name__ == "__main__":
    print("=== UDP PCM Audio/Video Stream Reader ===")
    print("Press 'q' to quit\n")
    
    reader = UDPPCMStreamReader(listen_port=9001, enable_audio=True, audio_sample_rate=16000, audio_channels=1)
    
    if not reader.start():
        print("Failed to start")
        exit(1)
    
    print("Waiting for streams...")
    
    try:
        while True:
            result = reader.get_frame(timeout=1.0)
            
            if result:
                frame, timestamp = result
                
                display = frame.copy()
                cv2.putText(display, f"TS: {timestamp}ms", (10, 30),
                           cv2.FONT_HERSHEY_SIMPLEX, 0.7, (0, 255, 0), 2)
                
                cv2.imshow('UDP PCM Stream', display)
                
                if cv2.waitKey(1) & 0xFF == ord('q'):
                    break
            else:
                stats = reader.get_stats()
                print(f"Waiting... V:{stats['video_frames']} A:{stats['audio_frames']}")
                    
    except KeyboardInterrupt:
        print("\nInterrupted")
    finally:
        reader.stop()
        cv2.destroyAllWindows()

