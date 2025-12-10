# -*- coding: utf-8 -*-
"""
TFTP Client (RRQ/WRQ) Implementation using Python Sockets.
$ mytftp host [-p port] [get|put] filename
"""
import socket
import struct
import sys
import os
import argparse
import time

# TFTP Opcodes
OPCODE_RRQ = 1  # Read Request (GET)
OPCODE_WRQ = 2  # Write Request (PUT)
OPCODE_DATA = 3 # Data
OPCODE_ACK = 4  # Acknowledge
OPCODE_ERROR = 5 # Error

# TFTP Error Codes
TFTP_ERROR_FILE_NOT_FOUND = 1
TFTP_ERROR_ACCESS_VIOLATION = 2
TFTP_ERROR_DISK_FULL = 3
TFTP_ERROR_ILLEGAL_OPERATION = 4
TFTP_ERROR_UNKNOWN_TRANSFER_ID = 5
TFTP_ERROR_FILE_EXISTS = 6
TFTP_ERROR_NO_SUCH_USER = 7

# Constants
DEFAULT_PORT = 69
TRANSFER_MODE = b'octet'
BLOCK_SIZE = 512
MAX_RETRIES = 5
TIMEOUT_SEC = 3.0

def create_request_packet(opcode, filename, mode):
    """RRQ (1) or WRQ (2) 패킷 생성"""
    # Opcode (2 bytes) + Filename (string) + 0x00 + Mode (string) + 0x00
    format_string = f'>H{len(filename)}sB{len(mode)}sB'
    return struct.pack(format_string, opcode, filename, 0, mode, 0)

def create_ack_packet(block_num):
    """ACK (4) 패킷 생성"""
    # Opcode (2 bytes) + Block # (2 bytes)
    return struct.pack('>HH', OPCODE_ACK, block_num)

def create_error_packet(error_code, error_message):
    """ERROR (5) 패킷 생성 (클라이언트에서 사용될 일은 적지만, 완결성을 위해 정의)"""
    # Opcode (2 bytes) + Error Code (2 bytes) + Error Message (string) + 0x00
    encoded_message = error_message.encode('ascii')
    format_string = f'>HH{len(encoded_message)}sB'
    return struct.pack(format_string, OPCODE_ERROR, error_code, encoded_message, 0)

def parse_error_packet(data):
    """ERROR 패킷 파싱"""
    # Opcode (2 bytes) + Error Code (2 bytes) + Message (string) + 0x00
    # 최소 크기: Opcode + Error Code + Null byte = 5 bytes
    if len(data) < 5:
        return None, "Malformed ERROR packet"
    
    opcode, error_code = struct.unpack('>HH', data[:4])
    error_message = data[4:-1].decode('ascii', errors='ignore')
    return error_code, error_message

def get_file(host_ip, server_port, remote_filename, local_filename):
    """파일 다운로드 (RRQ) 구현"""
    print(f"[{remote_filename}] 파일 다운로드 요청 ({host_ip}:{server_port})...")
    
    # Check if local file already exists (prevent overwriting without warning)
    if os.path.exists(local_filename):
        print(f"오류: 로컬 파일 '{local_filename}'이 이미 존재합니다. 덮어쓰지 않고 종료합니다.")
        return

    # UDP socket setup
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(TIMEOUT_SEC)
    
    request_packet = create_request_packet(OPCODE_RRQ, remote_filename.encode('ascii'), TRANSFER_MODE)
    
    transfer_port = server_port # Initial communication port (usually 69)
    current_block = 0
    file_size = 0
    total_data = b''
    
    # Initial RRQ send loop with retries
    for attempt in range(MAX_RETRIES):
        try:
            sock.sendto(request_packet, (host_ip, server_port))
            
            # Wait for the first DATA packet (Block #1) or ERROR
            data, server_address = sock.recvfrom(BLOCK_SIZE + 4) # DATA: 4 bytes header + 512 bytes data
            
            # The server's response port (server_address[1]) is the TID for the rest of the transfer
            transfer_port = server_address[1] 
            
            # Check Opcode
            opcode = struct.unpack('>H', data[:2])[0]
            
            if opcode == OPCODE_ERROR:
                error_code, error_message = parse_error_packet(data)
                if error_code == TFTP_ERROR_FILE_NOT_FOUND:
                    print(f"오류: 서버에서 파일을 찾을 수 없습니다. (Error Code 1)")
                else:
                    print(f"오류: 서버 오류 발생 (Code {error_code}): {error_message}")
                sock.close()
                return

            elif opcode == OPCODE_DATA:
                block_num = struct.unpack('>H', data[2:4])[0]
                if block_num == 1:
                    # Received Block #1, start transfer loop
                    print(f"전송 시작. 서버 TID: {transfer_port}")
                    payload = data[4:]
                    total_data += payload
                    file_size += len(payload)
                    current_block = 1
                    
                    # Send ACK for Block #1 to the new transfer port
                    ack_packet = create_ack_packet(current_block)
                    sock.sendto(ack_packet, (host_ip, transfer_port))

                    # Break retry loop and proceed to main transfer loop
                    break 
                else:
                    # Unexpected block number in initial response
                    print(f"경고: 예상치 못한 블록 번호 {block_num} 수신. 재요청합니다.")
                    continue
            else:
                print(f"경고: 예상치 못한 Opcode {opcode} 수신. 재요청합니다.")
                continue

        except socket.timeout:
            print(f"경고: 서버 응답 없음. (시도 {attempt + 1}/{MAX_RETRIES})")
            if attempt == MAX_RETRIES - 1:
                print("오류: 최대 재시도 횟수 초과. 연결을 종료합니다.")
                sock.close()
                return
        except socket.error as e:
            print(f"소켓 오류 발생: {e}")
            sock.close()
            return
    
    # --- Main Download Loop ---
    # The initial block 1 has already been received and ACKed
    while True:
        try:
            # Wait for next DATA packet
            data, current_server_address = sock.recvfrom(BLOCK_SIZE + 4)

            # Security check: Ensure packets come from the correct TID
            if current_server_address[1] != transfer_port:
                # Send an error packet to the unexpected sender (ignore if it's the server_port 69)
                if current_server_address[1] != server_port:
                     error_transfer_id = create_error_packet(TFTP_ERROR_UNKNOWN_TRANSFER_ID, "Unknown Transfer ID")
                     sock.sendto(error_transfer_id, current_server_address)
                # Ignore the packet
                continue 

            opcode = struct.unpack('>H', data[:2])[0]
            
            if opcode == OPCODE_ERROR:
                error_code, error_message = parse_error_packet(data)
                print(f"전송 중 서버 오류 발생 (Code {error_code}): {error_message}")
                break

            elif opcode == OPCODE_DATA:
                block_num = struct.unpack('>H', data[2:4])[0]
                payload = data[4:]
                
                expected_block = current_block + 1
                
                if block_num == expected_block:
                    # Correct sequence
                    current_block = block_num
                    total_data += payload
                    file_size += len(payload)
                    
                    # Send ACK
                    ack_packet = create_ack_packet(current_block)
                    sock.sendto(ack_packet, (host_ip, transfer_port))
                    
                    # Update progress
                    print(f"수신 중... 블록 {current_block}, 누적: {file_size} bytes", end='\r')

                    # Check for termination (data size < 512 bytes)
                    if len(payload) < BLOCK_SIZE:
                        print(f"\n파일 수신 완료. 최종 크기: {file_size} bytes.")
                        break

                elif block_num == current_block:
                    # Duplicate packet (re-send ACK)
                    ack_packet = create_ack_packet(current_block)
                    sock.sendto(ack_packet, (host_ip, transfer_port))
                    continue
                
                elif block_num < current_block:
                    # Ignore old, out-of-sequence packet
                    continue
                
                else:
                    # Unexpected future block, ignore or send error (ignoring for simplicity)
                    continue

            else:
                # Unexpected opcode, ignore
                continue
                
        except socket.timeout:
            print("\n오류: 데이터 수신 타임아웃 발생. 다운로드를 종료합니다.")
            break
        except socket.error as e:
            print(f"\n소켓 오류 발생: {e}")
            break
            
    sock.close()

    # Save the file if transfer was successful
    if file_size > 0:
        try:
            with open(local_filename, 'wb') as f:
                f.write(total_data)
            print(f"'{local_filename}'에 성공적으로 저장되었습니다.")
        except IOError as e:
            print(f"오류: 로컬 파일 저장 실패: {e}")


def put_file(host_ip, server_port, remote_filename, local_filename):
    """파일 업로드 (WRQ) 구현"""
    if not os.path.exists(local_filename):
        print(f"오류: 로컬 파일 '{local_filename}'을 찾을 수 없습니다.")
        return

    print(f"[{local_filename}] 파일 업로드 요청 ({host_ip}:{server_port})...")
    
    try:
        with open(local_filename, 'rb') as f:
            file_data = f.read()
    except IOError as e:
        print(f"오류: 로컬 파일 읽기 실패: {e}")
        return

    # UDP socket setup
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(TIMEOUT_SEC)

    request_packet = create_request_packet(OPCODE_WRQ, remote_filename.encode('ascii'), TRANSFER_MODE)
    
    transfer_port = server_port # Initial communication port (usually 69)
    current_block = 0 # Starts at 0, expects ACK 0 from server
    
    # Initial WRQ send loop with retries
    for attempt in range(MAX_RETRIES):
        try:
            sock.sendto(request_packet, (host_ip, server_port))
            
            # Wait for ACK #0 or ERROR
            data, server_address = sock.recvfrom(BLOCK_SIZE + 4) 
            
            # The server's response port (server_address[1]) is the TID for the rest of the transfer
            transfer_port = server_address[1] 
            
            # Check Opcode and Block #
            opcode, block_num = struct.unpack('>HH', data[:4])
            
            if opcode == OPCODE_ERROR:
                error_code, error_message = parse_error_packet(data)
                
                if error_code == TFTP_ERROR_FILE_EXISTS:
                    print(f"오류: 서버에 파일 '{remote_filename}'이 이미 존재합니다. (Error Code 6)")
                else:
                    print(f"오류: 서버 오류 발생 (Code {error_code}): {error_message}")
                sock.close()
                return

            elif opcode == OPCODE_ACK and block_num == 0:
                # Received ACK #0, start main transfer loop
                print(f"전송 시작. 서버 TID: {transfer_port}")
                break 
            
            else:
                print(f"경고: 예상치 못한 응답 (Opcode {opcode}, Block {block_num}) 수신. 재요청합니다.")
                continue

        except socket.timeout:
            print(f"경고: 서버 응답 없음. (시도 {attempt + 1}/{MAX_RETRIES})")
            if attempt == MAX_RETRIES - 1:
                print("오류: 최대 재시도 횟수 초과. 연결을 종료합니다.")
                sock.close()
                return
        except socket.error as e:
            print(f"소켓 오류 발생: {e}")
            sock.close()
            return
    
    # --- Main Upload Loop ---
    # current_block is 0 after ACK #0. We send Block #1 next.
    
    file_ptr = 0
    file_len = len(file_data)

    while True:
        current_block += 1
        
        # Prepare DATA packet
        start_idx = (current_block - 1) * BLOCK_SIZE
        end_idx = min(file_len, start_idx + BLOCK_SIZE)
        payload = file_data[start_idx:end_idx]
        
        # Opcode (3) + Block # (2 bytes) + Data (0-512 bytes)
        data_packet = struct.pack('>HH', OPCODE_DATA, current_block) + payload
        
        # Send DATA packet with retries
        for attempt in range(MAX_RETRIES):
            try:
                sock.sendto(data_packet, (host_ip, transfer_port))
                
                # Update progress
                print(f"전송 중... 블록 {current_block}, 진행: {end_idx}/{file_len} bytes", end='\r')

                # Wait for ACK
                data, current_server_address = sock.recvfrom(BLOCK_SIZE + 4)
                
                # Security check
                if current_server_address[1] != transfer_port:
                    if current_server_address[1] != server_port:
                        error_transfer_id = create_error_packet(TFTP_ERROR_UNKNOWN_TRANSFER_ID, "Unknown Transfer ID")
                        sock.sendto(error_transfer_id, current_server_address)
                    continue 
                
                opcode, ack_block = struct.unpack('>HH', data[:4])

                if opcode == OPCODE_ERROR:
                    error_code, error_message = parse_error_packet(data)
                    print(f"\n전송 중 서버 오류 발생 (Code {error_code}): {error_message}")
                    sock.close()
                    return
                
                elif opcode == OPCODE_ACK:
                    if ack_block == current_block:
                        # Success: Move to next block or finish
                        break
                    elif ack_block < current_block:
                        # Duplicate ACK, ignore and wait for correct ACK
                        continue
                    else:
                        # Unexpected future ACK, something is wrong
                        print(f"\n경고: 예상치 못한 ACK {ack_block} 수신. 업로드를 종료합니다.")
                        sock.close()
                        return
                else:
                    # Unexpected opcode
                    continue

            except socket.timeout:
                print(f"\n경고: ACK 수신 타임아웃. 블록 {current_block} 재전송. (시도 {attempt + 1}/{MAX_RETRIES})")
                if attempt == MAX_RETRIES - 1:
                    print("\n오류: 최대 재시도 횟수 초과. 연결을 종료합니다.")
                    sock.close()
                    return
            except socket.error as e:
                print(f"\n소켓 오류 발생: {e}")
                sock.close()
                return

        # Check for termination (last packet size < 512 bytes)
        if len(payload) < BLOCK_SIZE:
            print(f"\n파일 전송 완료. 최종 크기: {file_len} bytes.")
            break
            
    sock.close()


def main():
    """메인 실행 함수"""
    parser = argparse.ArgumentParser(
        description="TFTP Client for file transfer (get/put).",
        usage='$ mytftp host [-p port] [get|put] filename'
    )
    
    # Required arguments
    parser.add_argument('host', help="TFTP 서버의 도메인 이름 또는 IP 주소")
    parser.add_argument('operation', choices=['get', 'put'], help="수행할 작업: 'get' (다운로드) 또는 'put' (업로드)")
    parser.add_argument('filename', help="전송할 파일 이름 (로컬 및 원격 파일명으로 사용)")
    
    # Optional port argument
    parser.add_argument('-p', '--port', type=int, default=DEFAULT_PORT,
                        help=f"TFTP 서버 포트 번호 (기본값: {DEFAULT_PORT})")

    if len(sys.argv) == 1:
        parser.print_help(sys.stderr)
        sys.exit(1)

    args = parser.parse_args()
    
    # 1. 호스트 이름/IP 주소 처리 (DNS Resolution)
    try:
        host_ip = socket.gethostbyname(args.host)
        print(f"호스트 '{args.host}' ({host_ip})에 연결 시도...")
    except socket.gaierror:
        print(f"오류: 호스트 이름 '{args.host}'을(를) 확인할 수 없습니다.")
        sys.exit(1)

    # 2. 파일 전송
    if args.operation == 'get':
        get_file(host_ip, args.port, args.filename, args.filename)
    elif args.operation == 'put':
        put_file(host_ip, args.port, args.filename, args.filename)

if __name__ == '__main__':
    main()