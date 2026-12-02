"""CloudDrive2 (CD2) gRPC 客户端 —— em 内部使用的最小封装。

为什么是 gRPC：CD2 对外只提供 gRPC 服务（service CloudDriveFileSrv，默认 19798），
没有 REST 路由；WebDAV（/dav）是另一套协议，批量移动时每项一次 HTTP 请求，慢且容易撞 115 限流。

用法：
    from cd2grpc import CD2
    c = CD2(host='192.168.1.10:19798', token='...')
    c.list('/115/待整理音乐')      -> [{'name','is_dir','size','mtime'}]
    c.move(['/115/a'], '/115/b')   -> (ok, err)
    c.mkdir('/115/x')              -> bool
    c.delete(['/115/x'])           -> bool（默认进 115 回收站）
"""

from __future__ import annotations

import grpc
from google.protobuf.empty_pb2 import Empty

import clouddrive_pb2 as pb
import clouddrive_pb2_grpc as pbg

_OPTS = [
    ("grpc.keepalive_time_ms", 30000),
    ("grpc.keepalive_timeout_ms", 10000),
    ("grpc.keepalive_permit_without_calls", 1),
    ("grpc.max_receive_message_length", 128 * 1024 * 1024),
    ("grpc.enable_retries", 1),
]

_POLICY = {
    "overwrite": pb.MoveFileRequest.Overwrite,
    "rename": pb.MoveFileRequest.Rename,
    "skip": pb.MoveFileRequest.Skip,
}


class CD2:
    def __init__(self, host: str = "127.0.0.1:19798", token: str = "", timeout: float = 180.0):
        self.host = host
        self.token = token
        self.timeout = timeout
        self._channel = None
        self._stub = None

    # ---------- 基础设施 ----------
    def _md(self):
        return [("authorization", "Bearer " + self.token)] if self.token else []

    def stub(self):
        if self._stub is None:
            self._channel = grpc.insecure_channel(self.host, options=_OPTS)
            self._stub = pbg.CloudDriveFileSrvStub(self._channel)
        return self._stub

    def close(self):
        if self._channel is not None:
            try:
                self._channel.close()
            except Exception:
                pass
        self._channel = self._stub = None

    def system_info(self):
        """免授权探活。"""
        return self.stub().GetSystemInfo(Empty(), timeout=self.timeout)

    # ---------- 列目录 ----------
    def list(self, path: str):
        req = pb.ListSubFileRequest(path=path, forceRefresh=False)
        out = []
        entries = []
        for reply in self.stub().GetSubFiles(req, metadata=self._md(), timeout=self.timeout):
            entries.extend(reply.subFiles)
        for f in entries:
            ts = 0.0
            try:
                if f.writeTime is not None and f.writeTime.seconds:
                    ts = float(f.writeTime.seconds)
            except Exception:
                ts = 0.0
            out.append({
                "name": f.name,
                "is_dir": bool(f.isDirectory or f.fileType == pb.CloudDriveFile.Directory),
                "size": int(f.size or 0),
                "mtime": ts,
            })
        return out

    def exists(self, path: str) -> bool:
        parent = path.rstrip("/").rsplit("/", 1)[0] or "/"
        name = path.rstrip("/").rsplit("/", 1)[-1]
        try:
            return any(i["name"] == name for i in self.list(parent))
        except Exception:
            return False

    # ---------- 移动 / 改名 / 删除 ----------
    def move(self, src_paths, dst_dir: str, policy: str = "skip"):
        if isinstance(src_paths, str):
            src_paths = [src_paths]
        req = pb.MoveFileRequest(theFilePaths=list(src_paths), destPath=dst_dir,
                                 conflictPolicy=_POLICY[policy])
        r = self.stub().MoveFile(req, metadata=self._md(), timeout=self.timeout)
        return bool(r.success), (r.errorMessage or "").strip()

    def rename(self, path: str, new_name: str):
        r = self.stub().RenameFile(pb.RenameFileRequest(theFilePath=path, newName=new_name),
                                   metadata=self._md(), timeout=self.timeout)
        return bool(r.success), (r.errorMessage or "").strip()

    def mkdir(self, path: str) -> bool:
        parent = path.rstrip("/").rsplit("/", 1)[0] or "/"
        name = path.rstrip("/").rsplit("/", 1)[-1]
        try:
            r = self.stub().CreateFolder(pb.CreateFolderRequest(parentPath=parent, folderName=name),
                                         metadata=self._md(), timeout=self.timeout)
            return bool(r.result.success or (r.folderCreated and r.folderCreated.name))
        except Exception:
            return False

    def delete(self, paths, permanently: bool = False):
        if isinstance(paths, str):
            paths = [paths]
        if len(paths) == 1:
            m = "DeleteFilePermanently" if permanently else "DeleteFile"
            r = getattr(self.stub(), m)(pb.FileRequest(path=paths[0]),
                                        metadata=self._md(), timeout=self.timeout)
        else:
            m = "DeleteFilesPermanently" if permanently else "DeleteFiles"
            r = getattr(self.stub(), m)(pb.MultiFileRequest(path=list(paths)),
                                        metadata=self._md(), timeout=self.timeout)
        return bool(r.success), (r.errorMessage or "").strip()
