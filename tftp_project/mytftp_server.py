# -*- coding: utf-8 -*-
"""
단순 TFTP 서버 구현 (로컬 테스트용)
127.0.0.1:69 포트에서 동작
"""
import socket
import struct
import os
import time

# TFTP Opcodes
OPCODE_RRQ = 1  # Read Request
OPCODE_WRQ = 2  # Write Request
OPCODE_DATA = 3 # Data
OPCODE_ACK = 4  # Acknowledge
OPCODE_ERROR = 5 # Error

# Constants
TFTP_PORT = 69
BLOCK_SIZE = 512
SERVER_ROOT = os.path.dirname(os.path.abspath(__file__)) # 현재 스크립트가 실행되는 폴더를 루트로 사용

def create_data_packet(block_num, data):
    """DATA (3) 패킷 생성"""
    return struct.pack('>HH', OPCODE_DATA, block_num) + data

def create_ack_packet(block_num):
    """ACK (4) 패킷 생성"""
    return struct.pack('>HH', OPCODE_ACK, block_num)

def create_error_packet(error_code, error_message):
    """ERROR (5) 패킷 생성"""
    encoded_message = error_message.encode('ascii', errors='ignore')
    format_string = f'>HH{len(encoded_message)}sB'
    return struct.pack(format_string, OPCODE_ERROR, error_code, encoded_message, 0)

def handle_rrq(filename, mode, client_address, sock):
    """Read Request (RRQ, 클라이언트의 get 요청) 처리"""
    print(f"\n[RRQ] 클라이언트 {client_address}가 '{filename}' 파일을 요청했습니다.")
    filepath = os.path.join(SERVER_ROOT, filename)
    
    # 1. 파일 존재 여부 확인 (Error Code 1 처리)
    if not os.path.exists(filepath):
        error_msg = f"File not found: {filename}"
        error_packet = create_error_packet(1, error_msg)
        sock.sendto(error_packet, client_address)
        print(f"[RRQ-ERROR] 파일 없음 오류 회신 (Code 1): {error_msg}")
        return

    # 2. 파일 읽기
    try:
        with open(filepath, 'rb') as f:
            file_data = f.read()
    except Exception as e:
        error_msg = f"Access violation: {e}"
        error_packet = create_error_packet(2, error_msg)
        sock.sendto(error_packet, client_address)
        print(f"[RRQ-ERROR] 파일 접근 오류 회신 (Code 2)")
        return
    
    file_len = len(file_data)
    block_num = 1
    file_ptr = 0
    
    # RRQ는 TID 협상을 위해 새로운 포트를 할당할 수 있지만, 
    # 단순 테스트를 위해 기본 포트를 사용하거나 새로운 소켓을 열 수 있습니다.
    # 여기서는 서버-클라이언트의 1:1 통신을 위해 새로운 소켓(TID)을 열어 응답합니다.
    # (실제 tftpd는 새로운 임시 포트를 엽니다)
    
    transfer_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    transfer_sock.settimeout(2.0)
    transfer_address = client_address

    print(f"[RRQ-DATA] 전송 시작. 파일 크기: {file_len} bytes")
    
    while True:
        start_idx = file_ptr
        end_idx = min(file_len, start_idx + BLOCK_SIZE)
        payload = file_data[start_idx:end_idx]
        
        # 3. DATA 패킷 생성 및 전송
        data_packet = create_data_packet(block_num, payload)
        
        retries = 0
        while retries < 5:
            try:
                transfer_sock.sendto(data_packet, transfer_address)
                
                # 4. ACK 수신 대기 (DATA 패킷을 보낸 TID로 회신이 옴)
                ack_packet, new_transfer_address = transfer_sock.recvfrom(4) # ACK는 4바이트
                
                # 클라이언트의 ACK가 이전 클라이언트 요청 주소에서 왔는지 확인 (TID 검사)
                if new_transfer_address == client_address:
                    ack_opcode, ack_block_num = struct.unpack('>HH', ack_packet)
                    
                    if ack_opcode == OPCODE_ACK and ack_block_num == block_num:
                        # 성공적인 ACK 수신
                        print(f"  > [ACK {ack_block_num}] 수신 완료. 다음 블록 준비...", end='\r')
                        break # ACK 받았으므로 다음 블록으로 이동
                    elif ack_opcode == OPCODE_ERROR:
                        error_code, error_message = struct.unpack('>HH', ack_packet[:4])
                        print(f"\n[RRQ-ERROR] 클라이언트 오류: {error_message}")
                        transfer_sock.close()
                        return
                    
                # TID가 맞지 않거나 패킷이 유효하지 않으면 재시도
                retries += 1
                time.sleep(0.5)

            except socket.timeout:
                retries += 1
                print(f"  > [RRQ] 블록 {block_num} ACK 타임아웃. 재전송 시도 {retries}/5")

            except Exception:
                transfer_sock.close()
                return

        if retries == 5:
            print(f"\n[RRQ-ERROR] 블록 {block_num} ACK 최대 재시도 횟수 초과. 전송 실패.")
            transfer_sock.close()
            return

        # 5. 전송 종료 조건 확인
        if len(payload) < BLOCK_SIZE:
            print(f"\n[RRQ-SUCCESS] 파일 전송 완료: {filename}")
            transfer_sock.close()
            return

        # 다음 블록 준비
        file_ptr += BLOCK_SIZE
        block_num += 1

def handle_wrq(filename, mode, client_address, sock):
    """Write Request (WRQ, 클라이언트의 put 요청) 처리"""
    print(f"\n[WRQ] 클라이언트 {client_address}가 '{filename}' 파일 업로드를 요청했습니다.")
    filepath = os.path.join(SERVER_ROOT, filename)

    # 1. 파일 이미 존재 여부 확인 (Error Code 6 처리)
    if os.path.exists(filepath):
        error_msg = f"File already exists: {filename}"
        error_packet = create_error_packet(6, error_msg)
        sock.sendto(error_packet, client_address)
        print(f"[WRQ-ERROR] 파일 이미 존재 오류 회신 (Code 6)")
        return
        
    # 2. ACK #0 전송 (전송 시작 신호)
    initial_ack = create_ack_packet(0)
    sock.sendto(initial_ack, client_address)
    print(f"[WRQ-ACK] ACK #0 전송. 클라이언트 데이터 대기 중...")
    
    # 3. 데이터 수신 루프
    expected_block = 1
    received_data = b''
    
    # WRQ는 TID 협상 후 클라이언트가 새 포트로 데이터 패킷을 보낼 수 있지만, 
    # 단순 테스트를 위해 초기 요청 포트(client_address)를 그대로 사용합니다.
    transfer_address = client_address
    
    # 서버 소켓의 타임아웃을 설정 (클라이언트가 데이터를 보내지 않을 경우)
    sock.settimeout(10.0) 

    while True:
        try:
            data_packet, current_client_address = sock.recvfrom(BLOCK_SIZE + 4)
            
            # 클라이언트 TID 일치 확인 (간단 검사)
            if current_client_address != transfer_address:
                # 다른 곳에서 온 패킷은 무시
                continue

            opcode, block_num = struct.unpack('>HH', data_packet[:4])
            payload = data_packet[4:]
            
            if opcode == OPCODE_ERROR:
                error_code, error_message = struct.unpack('>HH', data_packet[:4])
                print(f"\n[WRQ-ERROR] 클라이언트 측 오류 발생: {error_message}")
                break

            elif opcode == OPCODE_DATA:
                if block_num == expected_block:
                    # 4. 올바른 블록 수신
                    received_data += payload
                    
                    # 5. ACK 전송
                    ack_packet = create_ack_packet(block_num)
                    sock.sendto(ack_packet, transfer_address)
                    print(f"  > [DATA {block_num}] 수신 및 ACK 전송. 누적 {len(received_data)} bytes", end='\r')
                    
                    # 6. 전송 종료 조건 확인
                    if len(payload) < BLOCK_SIZE:
                        print(f"\n[WRQ-SUCCESS] 파일 수신 완료. 최종 크기: {len(received_data)} bytes")
                        break
                        
                    expected_block += 1
                
                elif block_num < expected_block:
                    # 중복 패킷: ACK 재전송
                    ack_packet = create_ack_packet(block_num)
                    sock.sendto(ack_packet, transfer_address)
                    continue
                else:
                    # 예상치 못한 블록 번호 (무시)
                    continue

        except socket.timeout:
            print("\n[WRQ-ERROR] 데이터 수신 타임아웃. 클라이언트가 데이터를 보내지 않습니다.")
            break
        except Exception as e:
            print(f"\n[WRQ-ERROR] 처리 중 예외 발생: {e}")
            break

    # 수신된 데이터 저장
    if received_data:
        try:
            with open(filepath, 'wb') as f:
                f.write(received_data)
            print(f"'{filepath}'에 파일이 성공적으로 저장되었습니다.")
        except IOError as e:
            print(f"[WRQ-ERROR] 파일 쓰기 오류: {e}")


def start_server():
    """서버 시작 메인 함수"""
    # UDP 소켓 설정
    server_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    # 69번 포트를 재사용할 수 있도록 설정
    server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    
    try:
        server_sock.bind(('127.0.0.1', TFTP_PORT))
        print("="*50)
        print(f"TFTP 더미 서버가 127.0.0.1:{TFTP_PORT}에서 실행 중입니다.")
        print(f"TFTP 루트 경로: {SERVER_ROOT}")
        print("클라이언트 터미널에서 '127.0.0.1'을 호스트로 지정하세요.")
        print("="*50)
    except socket.error as e:
        print(f"오류: 포트 {TFTP_PORT} 바인딩에 실패했습니다. (이미 사용 중일 수 있음)")
        print(f"오류 상세: {e}")
        return

    while True:
        try:
            # RRQ 또는 WRQ 요청 대기 (최대 512 + 4 바이트)
            request_data, client_address = server_sock.recvfrom(516)
            
            # Opcode 추출
            opcode = struct.unpack('>H', request_data[:2])[0]
            
            # Filename과 Mode 추출 (RRQ/WRQ 패킷 구조)
            null_byte_index = request_data.find(b'\x00', 2)
            if null_byte_index == -1: continue # malformed packet

            filename_bytes = request_data[2:null_byte_index]
            filename = filename_bytes.decode('ascii', errors='ignore')
            
            mode_start = null_byte_index + 1
            null_byte_index_2 = request_data.find(b'\x00', mode_start)
            if null_byte_index_2 == -1: continue # malformed packet

            mode_bytes = request_data[mode_start:null_byte_index_2]
            mode = mode_bytes.decode('ascii', errors='ignore')
            
            if mode.lower() != 'octet':
                # octet 모드만 지원함
                error_packet = create_error_packet(4, "Only 'octet' mode supported.")
                server_sock.sendto(error_packet, client_address)
                continue
            
            # 요청 처리
            if opcode == OPCODE_RRQ:
                handle_rrq(filename, mode, client_address, server_sock)
            elif opcode == OPCODE_WRQ:
                handle_wrq(filename, mode, client_address, server_sock)
            else:
                # DATA나 ACK가 69번 포트에 오면 무시
                pass

        except Exception as e:
            # print(f"서버 메인 루프에서 예외 발생: {e}")
            pass

if __name__ == '__main__':
    start_server()