#!/usr/bin/env python3
"""
QUIC 파일 전송 서버 (속도 측정)
Windows에서 실행 (수신자)
"""

import asyncio
import time
import os
from typing import Dict, Optional
from aioquic.asyncio import QuicConnectionProtocol, serve
from aioquic.quic.configuration import QuicConfiguration
from aioquic.quic.events import QuicEvent, StreamDataReceived, ConnectionTerminated
from aioquic.tls import SessionTicket
import logging

# 로깅 설정
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class FileReceiver:
    """파일 수신 및 속도 측정 클래스"""
    
    def __init__(self):
        self.data = bytearray()
        self.start_time = None
        self.end_time = None
        self.total_bytes = 0
        self.filename = "received_file"
        
    def start(self):
        """수신 시작"""
        self.start_time = time.time()
        self.data.clear()
        self.total_bytes = 0
        
    def add_data(self, data: bytes):
        """데이터 추가"""
        if self.start_time is None:
            self.start()
        self.data.extend(data)
        self.total_bytes += len(data)
        
    def finish(self) -> Dict:
        """수신 완료 및 통계 계산"""
        self.end_time = time.time()
        elapsed_time = self.end_time - self.start_time
        
        # 파일 저장
        output_path = f"received_{int(time.time())}_{self.filename}"
        with open(output_path, 'wb') as f:
            f.write(self.data)
        
        # 통계 계산
        speed_mbps = (self.total_bytes * 8) / (elapsed_time * 1_000_000)  # Mbps
        speed_mbytes = self.total_bytes / (elapsed_time * 1_024 * 1_024)  # MB/s
        
        stats = {
            'filename': output_path,
            'total_bytes': self.total_bytes,
            'elapsed_time': elapsed_time,
            'speed_mbps': speed_mbps,
            'speed_mbytes': speed_mbytes
        }
        
        return stats


class FileTransferServerProtocol(QuicConnectionProtocol):
    """QUIC 서버 프로토콜"""
    
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.receivers: Dict[int, FileReceiver] = {}
        
    def quic_event_received(self, event: QuicEvent):
        """QUIC 이벤트 처리"""
        
        if isinstance(event, StreamDataReceived):
            # 스트림 데이터 수신
            stream_id = event.stream_id
            
            # 새 스트림이면 FileReceiver 생성
            if stream_id not in self.receivers:
                self.receivers[stream_id] = FileReceiver()
                logger.info(f"새 파일 전송 시작 (스트림 {stream_id})")
            
            receiver = self.receivers[stream_id]
            receiver.add_data(event.data)
            
            # 스트림 종료 (fin) 처리
            if event.end_stream:
                stats = receiver.finish()
                
                # 통계 출력
                logger.info("=" * 60)
                logger.info(f"파일 수신 완료!")
                logger.info(f"  파일: {stats['filename']}")
                logger.info(f"  크기: {stats['total_bytes']:,} 바이트 ({stats['total_bytes'] / 1_024 / 1_024:.2f} MB)")
                logger.info(f"  전송 시간: {stats['elapsed_time']:.3f} 초")
                logger.info(f"  전송 속도: {stats['speed_mbps']:.2f} Mbps")
                logger.info(f"  전송 속도: {stats['speed_mbytes']:.2f} MB/s")
                logger.info("=" * 60)
                
                # 응답 전송
                response = f"OK|{stats['total_bytes']}|{stats['elapsed_time']:.3f}|{stats['speed_mbps']:.2f}".encode()
                self._quic.send_stream_data(stream_id, response, end_stream=True)
                
                # FileReceiver 제거
                del self.receivers[stream_id]
                
        elif isinstance(event, ConnectionTerminated):
            logger.info(f"연결 종료: error_code={event.error_code}")


async def run_server(host: str = "0.0.0.0", port: int = 4433, cert_file: str = "cert.pem", key_file: str = "key.pem"):
    """QUIC 서버 실행"""
    
    # QUIC 설정
    configuration = QuicConfiguration(
        is_client=False,
        max_datagram_frame_size=65536,
        max_stream_data=1024 * 1024 * 1024,  # 1GB
        max_data=1024 * 1024 * 1024,  # 1GB
        alpn_protocols=["file-transfer"],  # ALPN 프로토콜 추가
    )
    
    # 인증서 로드
    configuration.load_cert_chain(cert_file, key_file)
    
    logger.info(f"QUIC 파일 전송 서버 시작: {host}:{port}")
    logger.info(f"인증서: {cert_file}")
    logger.info("파일 수신 대기 중...")
    
    # 서버 시작
    await serve(
        host,
        port,
        configuration=configuration,
        create_protocol=FileTransferServerProtocol,
    )
    
    # 무한 대기
    await asyncio.Future()


def main():
    """메인 함수"""
    import argparse
    
    parser = argparse.ArgumentParser(description='QUIC 파일 전송 서버')
    parser.add_argument('--host', default='0.0.0.0', help='호스트 주소 (기본: 0.0.0.0)')
    parser.add_argument('--port', type=int, default=4433, help='포트 번호 (기본: 4433)')
    parser.add_argument('--cert', default='cert.pem', help='인증서 파일 (기본: cert.pem)')
    parser.add_argument('--key', default='key.pem', help='개인키 파일 (기본: key.pem)')
    
    args = parser.parse_args()
    
    # 인증서 파일 확인
    if not os.path.exists(args.cert) or not os.path.exists(args.key):
        logger.error(f"인증서 파일을 찾을 수 없습니다: {args.cert}, {args.key}")
        logger.info("다음 명령으로 인증서를 생성하세요:")
        logger.info("  python generate_certs.py")
        return
    
    try:
        asyncio.run(run_server(args.host, args.port, args.cert, args.key))
    except KeyboardInterrupt:
        logger.info("\n서버 종료")


if __name__ == "__main__":
    main()