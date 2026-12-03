#!/usr/bin/env python3
"""Connect a stdio MCP host to the private system-managed service."""

import argparse
from contextlib import closing
from http.client import HTTPConnection, HTTPException
import json
from pathlib import Path
import socket as unix
import sys

from mcp.types import LATEST_PROTOCOL_VERSION


DEFAULT_SOCKET = Path.home() / '.local' / 'state' / 'cloud-compute-skill' / 'mcp.sock'
SERVER_NAME = 'cloud-compute-skill'


class SocketConnection(HTTPConnection):
    def __init__(self, path, timeout=45):
        super().__init__('127.0.0.1', port=8000, timeout=timeout)
        self.path = str(path)
        self.headers = {'Accept': 'application/json, text/event-stream',
                        'Content-Type': 'application/json', 'Host': '127.0.0.1:8000'}

    def connect(self):
        sock = unix.socket(unix.AF_UNIX, unix.SOCK_STREAM)
        try:
            sock.settimeout(self.timeout)
            sock.connect(self.path)
        except OSError:
            sock.close()
            raise
        self.sock = sock


def exchange(client, message):
    client.request('POST', '/mcp', json.dumps(message).encode(), client.headers)
    with client.getresponse() as response:
        data = response.read()
        if response.status == 202:
            return None
        if response.status != 200:
            raise HTTPException(f'MCP HTTP status {response.status}')
        return json.loads(data)


def health(socket):
    with closing(SocketConnection(socket, timeout=2)) as client:
        reply = exchange(client, {'jsonrpc': '2.0', 'id': 1, 'method': 'initialize', 'params': {
            'protocolVersion': LATEST_PROTOCOL_VERSION, 'capabilities': {},
            'clientInfo': {'name': 'cloud-compute-service-control', 'version': '1'},
        }})
        identity = reply['result']['serverInfo']['name']
        if identity != SERVER_NAME:
            raise ValueError(f'Unexpected MCP service identity: {identity}')
        return identity


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('socket', nargs='?', type=Path, default=DEFAULT_SOCKET)
    args = parser.parse_args()
    protocol = None
    for line in sys.stdin.buffer:
        try:
            message = json.loads(line)
        except (ValueError, UnicodeError):
            continue
        if not isinstance(message, dict):
            continue
        try:
            initializing = message.get('method') == 'initialize'
            # Uvicorn can close idle keep-alive sockets between tool calls.
            with closing(SocketConnection(args.socket)) as client:
                if protocol and not initializing:
                    client.headers['MCP-Protocol-Version'] = protocol
                reply = exchange(client, message)
            if initializing and reply and 'result' in reply:
                protocol = reply['result']['protocolVersion']
        except (OSError, HTTPException, ValueError, KeyError) as error:
            timed_out = isinstance(error, TimeoutError)
            code = 'mcp_timeout' if timed_out else 'mcp_unavailable'
            print(f'{code}: {type(error).__name__}', file=sys.stderr, flush=True)
            if 'id' not in message:
                continue
            action = 'Check that the MCP service is running and the client uses its socket.'
            if message.get('method') == 'tools/call' and isinstance(message.get('params'), dict):
                if message['params'].get('name') == 'compute_submit':
                    arguments = message['params'].get('arguments')
                    request_id = arguments.get('request_id') if isinstance(arguments, dict) else None
                    if isinstance(request_id, str):
                        action += ' Query compute_status with your request_id as job_id or retry with the same request_id.'
                    else:
                        action += ' Inspect the job records before submitting again. Supply a request_id for future submissions.'
            reply = {'jsonrpc': '2.0', 'id': message['id'], 'error': {
                'code': -32001, 'message': f'{code}: {action}'}}
        if reply is not None:
            print(json.dumps(reply, ensure_ascii=False), flush=True)


if __name__ == '__main__':
    main()
