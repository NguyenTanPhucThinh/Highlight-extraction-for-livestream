#!/usr/bin/env python3
"""
TikTok Live Multimodal & E-Commerce Data Collector for Stream Highlight Detection
---------------------------------------------------------------------------------
Công cụ CLI thu thập dữ liệu livestream bán hàng trên TikTok phục vụ huấn luyện
mô hình Livestream Highlight Detection:
1. Nhận trực tiếp mọi định dạng link TikTok Live (full URL, short link vm/vt.tiktok.com, @username).
2. Ghi hình luồng Video/Audio chất lượng cao nhất (ORIGIN/HD1 từ HLS/FLV) qua cơ chế
   MPEG-TS (.ts) chống hỏng file, tự động remux sang MP4 (+faststart) khi kết thúc.
3. Đồng bộ hóa thời gian chuẩn xác (video_offset_sec = 0.0 tại frame đầu tiên của ffmpeg).
4. Thu thập đầy đủ sự kiện Đa phương thức + TikTok Shop (OecLiveShoppingEvent: ghim sản phẩm,
   flash sale, voucher, snapshot giá/tên), Chat, Gift, Like, Viewer Count, Share, Follow, Join.
5. Tự động xuất bộ Dataset chuẩn ML khi kết thúc phiên:
   - video.mp4
   - room_info.json
   - events.jsonl
   - timeline_1s.csv (chuỗi thời gian gom nhóm theo từng giây)
   - session_summary.json
"""

import os
import re
import csv
import sys
import time
import json
import signal
import asyncio
import argparse
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional, Dict, Any, List, Tuple
from urllib.parse import urlparse

import httpx
from TikTokLive import TikTokLiveClient
from TikTokLive.events import (
    ConnectEvent,
    CommentEvent,
    GiftEvent,
    LikeEvent,
    RoomUserSeqEvent,
    LiveEndEvent,
    DisconnectEvent,
    RoomPinEvent,
    OecLiveShoppingEvent,
    ShareEvent,
    FollowEvent,
    JoinEvent,
    LiveIntroEvent,
    CaptionEvent,
)

# Từ khóa tín hiệu mua hàng & chốt deal phổ biến trong livestream bán hàng Việt Nam
SALES_KEYWORDS = [
    "mua", "chốt", "đặt", "giá", "nhiêu", "size", "áo", "quần", "váy", "mã",
    "voucher", "sale", "deal", "giảm", "còn", "ship", "freeship", "hết", "form",
    "màu", "thêm", "lên", "ghim", "giỏ", "hàng", "tư vấn", "kg", "mẫu", "số",
]


async def resolve_tiktok_target(raw_input: str) -> str:
    """
    Trích xuất unique_id (username) từ mọi định dạng đầu vào:
    - https://www.tiktok.com/@vexreview68/live?...
    - https://www.tiktok.com/@vexreview68
    - https://vm.tiktok.com/Z.../ hoặc https://vt.tiktok.com/Z.../
    - @vexreview68 hoặc vexreview68
    """
    target = raw_input.strip()
    if not target:
        raise ValueError("Đầu vào URL hoặc username không được để trống.")

    # Nếu là URL http/https
    if target.startswith(("http://", "https://")):
        parsed = urlparse(target)
        host = (parsed.netloc or "").lower()

        # Nếu là short link (vm.tiktok.com, vt.tiktok.com), cần follow redirect
        if any(short_host in host for short_host in ("vm.tiktok.com", "vt.tiktok.com", "t.tiktok.com")):
            print(f"[*] Đang phân giải link rút gọn: {target} ...")
            async with httpx.AsyncClient(
                follow_redirects=True,
                timeout=15.0,
                headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
            ) as client:
                resp = await client.get(target)
                target = str(resp.url)
                parsed = urlparse(target)
                print(f"[+] Đã phân giải thành: {target}")

        # Tìm @username trong đường dẫn URL
        match = re.search(r"/@([a-zA-Z0-9_.-]+)", parsed.path)
        if match:
            return match.group(1)

        # Fallback: lấy segment đầu tiên nếu không có dấu @
        segments = [seg for seg in parsed.path.split("/") if seg and seg.lower() != "live"]
        if segments:
            return segments[0].lstrip("@")

        raise ValueError(f"Không thể trích xuất username từ URL: {raw_input}")

    # Nếu truyền dạng @username/live hoặc username
    target = target.lstrip("@")
    target = target.split("/")[0].split("?")[0].strip()
    return target


# Cookie đăng nhập TikTok (tùy chọn) để vượt qua giới hạn độ tuổi / stream bị khóa.
# Được nạp từ tham số CLI --sessionid / --tt-target-idc trong main().
TIKTOK_SESSIONID: Optional[str] = None
TIKTOK_TT_TARGET_IDC: Optional[str] = None


def apply_session(client: "TikTokLiveClient") -> None:
    """Nạp sessionid (nếu có) vào HTTP client + WebSocket để đăng nhập TikTok."""
    if TIKTOK_SESSIONID:
        try:
            client.web.set_session(TIKTOK_SESSIONID, TIKTOK_TT_TARGET_IDC)
        except Exception as e:
            print(f"[!] Không nạp được sessionid vào client: {e}")


async def fetch_room_and_live_status(unique_id: str) -> Tuple[Optional[int], bool]:
    """
    Lấy room_id và kiểm tra trạng thái đang LIVE một cách bền bỉ:
    Ưu tiên dùng API (fetch_room_id_from_api) để tránh lỗi chặn SIGI_STATE HTML của TikTok,
    sau đó fallback sang HTML nếu cần.
    """
    client = TikTokLiveClient(unique_id=f"@{unique_id}")
    apply_session(client)
    room_id: Optional[int] = None

    try:
        try:
            raw_room_id = await client._web.fetch_room_id_from_api(unique_id)
            if raw_room_id:
                room_id = int(raw_room_id)
        except Exception:
            raw_room_id = await client._web.fetch_room_id_from_html(unique_id)
            if raw_room_id:
                room_id = int(raw_room_id)

        if not room_id:
            return None, False

        is_live = await client._web.fetch_is_live(room_id=room_id)
        return room_id, bool(is_live)
    except Exception as e:
        print(f"[!] Lỗi khi kiểm tra trạng thái phòng live của @{unique_id}: {e}")
        return None, False
    finally:
        try:
            await client._web.close()
        except Exception:
            pass


def extract_user_info(user_obj: Any) -> Dict[str, Any]:
    """Trích xuất thông tin người dùng chuẩn xác trên TikTokLive v7+ (betterproto2)."""
    if not user_obj:
        return {"user_id": None, "unique_id": None, "nickname": None}

    user_id = getattr(user_obj, "id_str", None) or getattr(user_obj, "id", None) or getattr(user_obj, "user_id", None)
    if user_id == 0 or user_id == "0":
        user_id = None
    unique_id = (
        getattr(user_obj, "display_id", None)
        or getattr(user_obj, "unique_id", None)
        or None
    )
    nickname = getattr(user_obj, "nickname", None) or None
    return {
        "user_id": str(user_id) if user_id is not None else None,
        "unique_id": unique_id,
        "nickname": nickname,
    }


def safe_proto_to_dict(proto_obj: Any) -> Dict[str, Any]:
    """Chuyển đối tượng protobuf/betterproto2 sang dict JSON-serializable an toàn."""
    if proto_obj is None:
        return {}
    try:
        if hasattr(proto_obj, "to_dict"):
            raw = proto_obj.to_dict()
            return json.loads(json.dumps(raw, default=str))
    except Exception:
        pass
    return {}


class StreamHighlightCollector:
    def __init__(
        self,
        unique_id: str,
        output_base_dir: str = "data",
        record_video: bool = True,
        max_duration_sec: Optional[ int ] = None,
        part_index: int = 1,
    ):
        self.unique_id = unique_id.lstrip("@")
        self.output_base_dir = Path(output_base_dir)
        self.record_video = record_video
        self.max_duration_sec = max_duration_sec
        self.part_index = part_index

        self.client: Optional[TikTokLiveClient] = None
        self.ffmpeg_proc: Optional[subprocess.Popen] = None
        self.ffmpeg_monitor_task: Optional[asyncio.Task] = None
        self.duration_timer_task: Optional[asyncio.Task] = None

        self.events_file = None
        self.session_id: Optional[str] = None
        self.session_dir: Optional[Path] = None
        self.raw_ts_path: Optional[Path] = None
        self.final_mp4_path: Optional[Path] = None

        self.connect_epoch: Optional[float] = None
        self.video_start_epoch: Optional[float] = None
        self.end_epoch: Optional[float] = None

        self.is_running: bool = False
        self.ended_by_live_end: bool = False
        self.ended_by_user_or_timer: bool = False
        self.room_id: Optional[int] = None
        self.room_info: Dict[str, Any] = {}
        self.selected_stream_url: Optional[str] = None
        self.selected_stream_type: Optional[str] = None
        self.seen_msg_ids: set = set()

    def _setup_session(self, room_id: int):
        timestamp_str = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        part_suffix = f"_part{self.part_index}" if self.part_index > 1 else ""
        self.session_id = f"{self.unique_id}_{room_id}_{timestamp_str}{part_suffix}"
        self.session_dir = self.output_base_dir / self.session_id
        self.session_dir.mkdir(parents=True, exist_ok=True)

        self.raw_ts_path = self.session_dir / "video_raw.ts"
        self.final_mp4_path = self.session_dir / "video.mp4"

        events_path = self.session_dir / "events.jsonl"
        self.events_file = open(events_path, "a", encoding="utf-8")
        print(f"[*] Phiên thu thập : {self.session_id}")
        print(f"[*] Thư mục lưu trữ: {self.session_dir.resolve()}")

    def _get_reference_epoch(self) -> Optional[float]:
        return self.video_start_epoch or self.connect_epoch

    def _is_duplicate_event(self, event: Any) -> bool:
        """Khử trùng lặp sự kiện Webcast dựa trên common.msg_id (tránh lặp backlog lúc mới join phòng)."""
        common = getattr(event, "common", None)
        msg_id = getattr(common, "msg_id", None) if common else None
        if msg_id:
            if msg_id in self.seen_msg_ids:
                return True
            self.seen_msg_ids.add(msg_id)
        return False

    def _log_event(self, event_type: str, payload: Dict[str, Any]):
        if not self.events_file or self.events_file.closed:
            return

        now_epoch = time.time()
        ref_epoch = self._get_reference_epoch()
        video_offset_sec = round(now_epoch - ref_epoch, 3) if ref_epoch else 0.0

        record = {
            "session_id": self.session_id,
            "captured_at_utc": datetime.now(timezone.utc).isoformat(),
            "epoch_ts": round(now_epoch, 3),
            "video_offset_sec": video_offset_sec,
            "is_video_synced": self.video_start_epoch is not None,
            "event_type": event_type,
            "data": payload,
        }
        self.events_file.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")
        self.events_file.flush()

    def _select_best_stream_url(self, room_info: Dict[str, Any]) -> Tuple[Optional[str], Optional[str]]:
        """
        Chọn URL luồng video có chất lượng cao nhất:
        Ưu tiên:
        1. hls_pull_url_map (ORIGION / ORIGIN / HD1 / SD2 / SD1)
        2. hls_pull_url
        3. flv_pull_url (ORIGION / ORIGIN / HD1 / SD2 / SD1)
        """
        if not room_info or not isinstance(room_info, dict):
            return None, None

        stream_url_info = room_info.get("stream_url") or {}
        if not isinstance(stream_url_info, dict):
            return None, None

        quality_priority = ["ORIGION", "ORIGIN", "UHD", "HD1", "HD", "SD2", "SD1", "LD"]

        hls_map = stream_url_info.get("hls_pull_url_map")
        if isinstance(hls_map, dict) and hls_map:
            for q in quality_priority:
                if hls_map.get(q):
                    return hls_map[q], f"HLS ({q})"
            first_key = next(iter(hls_map))
            return hls_map[first_key], f"HLS ({first_key})"

        hls_direct = stream_url_info.get("hls_pull_url")
        if hls_direct:
            return hls_direct, "HLS (direct)"

        flv_map = stream_url_info.get("flv_pull_url")
        if isinstance(flv_map, dict) and flv_map:
            for q in quality_priority:
                if flv_map.get(q):
                    return flv_map[q], f"FLV ({q})"
            first_key = next(iter(flv_map))
            return flv_map[first_key], f"FLV ({first_key})"
        elif isinstance(flv_map, str) and flv_map:
            return flv_map, "FLV (direct)"

        return None, None

    def _start_video_recording(self, stream_url: str, stream_type: str):
        if not self.record_video or not stream_url:
            print("[!] Không có Stream URL hoặc chế độ ghi hình bị tắt.")
            return

        print(f"[*] Khởi động ffmpeg ({stream_type}): {stream_url[:75]}...")
        print(f"[*] Ghi luồng an toàn vào: {self.raw_ts_path.name} (sẽ tự động đóng gói sang video.mp4 khi hoàn tất)")

        cmd = [
            "ffmpeg",
            "-y",
            "-hide_banner",
            "-loglevel", "info",
            "-reconnect", "1",
            "-reconnect_streamed", "1",
            "-reconnect_delay_max", "5",
            "-i", stream_url,
            "-c", "copy",
            "-f", "mpegts",
            str(self.raw_ts_path),
        ]

        try:
            self.ffmpeg_proc = subprocess.Popen(
                cmd,
                stdin=subprocess.PIPE,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
            )
            loop = asyncio.get_running_loop()
            self.ffmpeg_monitor_task = loop.create_task(self._monitor_ffmpeg_stderr())
        except Exception as e:
            print(f"[-] Lỗi khi khởi chạy ffmpeg: {e}")
            self.ffmpeg_proc = None

    async def _monitor_ffmpeg_stderr(self):
        """
        Theo dõi stderr của ffmpeg để bắt chính xác thời điểm frame đầu tiên được ghi
        (Output #0, mpegts / Press [q] to stop), giúp đồng bộ video_offset_sec = 0.0 chuẩn xác.
        """
        if not self.ffmpeg_proc or not self.ffmpeg_proc.stderr:
            return

        loop = asyncio.get_running_loop()
        try:
            while self.ffmpeg_proc and self.ffmpeg_proc.poll() is None:
                line_bytes = await loop.run_in_executor(None, self.ffmpeg_proc.stderr.readline)
                if not line_bytes:
                    break
                line = line_bytes.decode("utf-8", errors="replace").strip()
                if self.video_start_epoch is None and (
                    "Press [q] to stop" in line or "Output #0, mpegts" in line or "frame=" in line
                ):
                    self.video_start_epoch = time.time()
                    startup_delay = round(self.video_start_epoch - (self.connect_epoch or self.video_start_epoch), 3)
                    print(f"[+] ffmpeg đã bắt đầu ghi frame đầu tiên! (Độ trễ khởi tạo luồng: {startup_delay}s)")
                    self._log_event("video_sync_locked", {
                        "video_start_epoch": self.video_start_epoch,
                        "startup_delay_sec": startup_delay,
                        "stream_type": self.selected_stream_type,
                    })
                    if self.max_duration_sec and not self.duration_timer_task:
                        self.duration_timer_task = loop.create_task(self._enforce_duration_limit())
        except asyncio.CancelledError:
            pass
        except Exception as e:
            print(f"[!] Lỗi đọc log ffmpeg: {e}")

    async def _enforce_duration_limit(self):
        try:
            print(f"[*] Đã đặt hẹn giờ thu thập: tự động dừng sau {self.max_duration_sec} giây.")
            await asyncio.sleep(self.max_duration_sec)
            if self.is_running:
                print(f"\n[*] Đã đạt thời lượng giới hạn ({self.max_duration_sec}s). Đang dừng phiên thu thập an toàn...")
                self.ended_by_user_or_timer = True
                await self.stop()
        except asyncio.CancelledError:
            pass

    def _stop_video_recording(self):
        if self.ffmpeg_proc:
            print("[*] Đang đóng tiến trình ghi hình ffmpeg...")
            try:
                if self.ffmpeg_proc.stdin and not self.ffmpeg_proc.stdin.closed:
                    self.ffmpeg_proc.stdin.write(b"q\n")
                    self.ffmpeg_proc.stdin.flush()
                self.ffmpeg_proc.wait(timeout=8)
            except Exception:
                try:
                    self.ffmpeg_proc.send_signal(signal.SIGINT)
                    self.ffmpeg_proc.wait(timeout=5)
                except Exception:
                    self.ffmpeg_proc.kill()
            self.ffmpeg_proc = None

        # Remux từ .ts sang .mp4 (+faststart)
        if self.raw_ts_path and self.raw_ts_path.exists() and self.raw_ts_path.stat().st_size > 0:
            print("[*] Đang đóng gói (remux) video_raw.ts sang video.mp4 chuẩn (+faststart)...")
            remux_cmd = [
                "ffmpeg",
                "-y",
                "-hide_banner",
                "-loglevel", "error",
                "-i", str(self.raw_ts_path),
                "-c", "copy",
                "-movflags", "+faststart",
                str(self.final_mp4_path),
            ]
            res = subprocess.run(remux_cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
            if res.returncode == 0 and self.final_mp4_path.exists() and self.final_mp4_path.stat().st_size > 0:
                size_mb = self.final_mp4_path.stat().st_size / (1024 * 1024)
                print(f"[+] Đã xuất video hoàn chỉnh: {self.final_mp4_path} ({size_mb:.2f} MB)")
                try:
                    self.raw_ts_path.unlink()
                except Exception:
                    pass
            else:
                err_msg = res.stderr.decode("utf-8", errors="replace") if res.stderr else ""
                print(f"[!] Không thể remux sang MP4 (giữ nguyên file {self.raw_ts_path.name}): {err_msg}")

    def _extract_shopping_payload(self, event: OecLiveShoppingEvent) -> Dict[str, Any]:
        """Trích xuất chi tiết sự kiện TikTok Shop (ghim sản phẩm, flash sale, voucher)."""
        raw_dict = safe_proto_to_dict(event)
        snap = getattr(event, "product_snap_shot", None)
        product_info = {}
        if snap:
            product_info = {
                "product_id": getattr(snap, "product_id", None) or None,
                "title": getattr(snap, "title", None) or None,
                "stock_type": getattr(snap, "stock_type", None),
                "timestamp": getattr(snap, "timestamp", None),
            }

        # Fallback tìm trong raw_dict nếu nằm ở pop_product hoặc oec_live_shopping_message_v2
        if not product_info.get("product_id"):
            pop_prod = raw_dict.get("pop_product") or {}
            snap_dict = raw_dict.get("product_snap_shot") or {}
            product_info["product_id"] = (
                snap_dict.get("product_id")
                or pop_prod.get("product_id")
                or str(pop_prod.get("id", "")) or None
            )
            product_info["title"] = snap_dict.get("title") or pop_prod.get("title") or None

        return {
            "action_type": getattr(event, "action_type", 0),
            "live_product_number": getattr(event, "live_product_number", 0),
            "card_type": getattr(event, "card_type", 0),
            "product_id": product_info.get("product_id"),
            "product_title": product_info.get("title"),
            "product_snapshot": product_info,
            "has_flash_sale": bool(getattr(event, "flash_sale_atmosphere_info", None)),
            "has_voucher": bool(getattr(event, "voucher", None)),
            "raw_shopping_data": raw_dict,
        }

    def _export_session_dataset(self):
        """
        Chuẩn hóa lại video_offset_sec trong events.jsonl (nếu có sự kiện đến trước khi ffmpeg khóa frame đầu),
        xuất timeline_1s.csv và session_summary.json.
        """
        if not self.session_dir or not self.session_dir.exists():
            return

        events_path = self.session_dir / "events.jsonl"
        if not events_path.exists():
            return

        events: List[Dict[str, Any]] = []
        with open(events_path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    events.append(json.loads(line))
                except json.JSONDecodeError:
                    pass

        if not events:
            return

        # Đồng bộ hóa lại toàn bộ video_offset_sec theo mốc video_start_epoch chính thức
        ref_epoch = self.video_start_epoch or self.connect_epoch
        if ref_epoch:
            for ev in events:
                if "epoch_ts" in ev:
                    ev["video_offset_sec"] = round(ev["epoch_ts"] - ref_epoch, 3)
                    ev["is_video_synced"] = self.video_start_epoch is not None

            with open(events_path, "w", encoding="utf-8") as f:
                for ev in events:
                    f.write(json.dumps(ev, ensure_ascii=False, default=str) + "\n")

        # Tính toán thống kê & tạo chuỗi thời gian 1s (timeline_1s.csv)
        max_offset = max([0.0] + [float(ev.get("video_offset_sec", 0.0)) for ev in events])
        total_seconds = max(1, int(max_offset) + 1)

        bins: Dict[int, Dict[str, Any]] = {}
        for s in range(total_seconds):
            bins[s] = {
                "sec": s,
                "comments_count": 0,
                "sales_keywords_count": 0,
                "likes_count": 0,
                "gift_diamonds": 0,
                "shares_count": 0,
                "follows_count": 0,
                "joins_count": 0,
                "shopping_events_count": 0,
                "viewer_count": None,
                "active_product_id": "",
                "active_product_title": "",
                "sample_comments": [],
            }

        counts_by_type: Dict[str, int] = {}
        unique_commenters = set()
        total_likes_received = 0
        total_gift_diamonds = 0
        total_sales_keywords = 0
        products_seen: Dict[str, str] = {}

        last_viewer_count = 0
        last_product_id = ""
        last_product_title = ""

        # Lấy viewer_count ban đầu từ room_info nếu có
        if isinstance(self.room_info, dict):
            last_viewer_count = int(self.room_info.get("user_count") or 0)

        for ev in events:
            etype = ev.get("event_type", "unknown")
            counts_by_type[etype] = counts_by_type.get(etype, 0) + 1
            data = ev.get("data") or {}
            offset = float(ev.get("video_offset_sec", 0.0))

            # Bỏ qua các sự kiện lịch sử (backlog) xảy ra trước khi luồng video bắt đầu ghi (offset < 0)
            if offset < 0 and etype not in ("viewer_count", "shopping"):
                continue

            sec_idx = max(0, min(total_seconds - 1, int(offset)))
            b = bins[sec_idx]

            if etype == "comment":
                b["comments_count"] += 1
                uid = data.get("unique_id") or data.get("user_id")
                if uid:
                    unique_commenters.add(uid)
                cmt_text = (data.get("comment") or "").strip()
                if cmt_text and len(b["sample_comments"]) < 3:
                    b["sample_comments"].append(cmt_text)
                cmt_lower = cmt_text.lower()
                kw_hits = sum(1 for kw in SALES_KEYWORDS if kw in cmt_lower)
                b["sales_keywords_count"] += kw_hits
                total_sales_keywords += kw_hits

            elif etype == "like":
                likes_inc = int(data.get("likes") or 1)
                b["likes_count"] += likes_inc
                total_likes_received += likes_inc

            elif etype == "gift":
                if data.get("is_streak_end", True):
                    diamonds = int(data.get("diamond_count") or 0) * int(data.get("repeat_count") or 1)
                    b["gift_diamonds"] += diamonds
                    total_gift_diamonds += diamonds

            elif etype == "viewer_count":
                vc = data.get("total_viewers")
                if vc is not None:
                    b["viewer_count"] = int(vc)

            elif etype == "shopping":
                b["shopping_events_count"] += 1
                pid = str(data.get("product_id") or "")
                ptitle = str(data.get("product_title") or "")
                if pid or ptitle:
                    b["active_product_id"] = pid
                    b["active_product_title"] = ptitle
                    products_seen[pid or ptitle] = ptitle

            elif etype == "share":
                b["shares_count"] += 1
            elif etype == "follow":
                b["follows_count"] += 1
            elif etype == "join":
                b["joins_count"] += 1

        # Forward-fill viewer_count và active_product qua từng giây
        timeline_csv_path = self.session_dir / "timeline_1s.csv"
        fieldnames = [
            "sec",
            "comments_count",
            "sales_keywords_count",
            "likes_count",
            "gift_diamonds",
            "shares_count",
            "follows_count",
            "joins_count",
            "shopping_events_count",
            "viewer_count",
            "active_product_id",
            "active_product_title",
            "sample_comments",
        ]
        with open(timeline_csv_path, "w", encoding="utf-8", newline="") as csv_f:
            writer = csv.DictWriter(csv_f, fieldnames=fieldnames)
            writer.writeheader()
            for s in range(total_seconds):
                row = bins[s]
                if row["viewer_count"] is not None:
                    last_viewer_count = row["viewer_count"]
                else:
                    row["viewer_count"] = last_viewer_count

                if row["active_product_id"] or row["active_product_title"]:
                    last_product_id = row["active_product_id"]
                    last_product_title = row["active_product_title"]
                else:
                    row["active_product_id"] = last_product_id
                    row["active_product_title"] = last_product_title

                row_out = dict(row)
                row_out["sample_comments"] = " | ".join(row["sample_comments"])
                writer.writerow(row_out)

        # Xuất session_summary.json
        video_exists = bool(self.final_mp4_path and self.final_mp4_path.exists())
        video_size_bytes = self.final_mp4_path.stat().st_size if video_exists else 0

        summary = {
            "session_id": self.session_id,
            "unique_id": self.unique_id,
            "room_id": self.room_id,
            "room_title": self.room_info.get("title") if isinstance(self.room_info, dict) else None,
            "stream_type": self.selected_stream_type,
            "stream_url": self.selected_stream_url,
            "connect_epoch": self.connect_epoch,
            "video_start_epoch": self.video_start_epoch,
            "end_epoch": self.end_epoch or time.time(),
            "duration_sec": round(max_offset, 2),
            "video_file": self.final_mp4_path.name if video_exists else None,
            "video_size_mb": round(video_size_bytes / (1024 * 1024), 2),
            "total_events": len(events),
            "event_counts": counts_by_type,
            "unique_commenters": len(unique_commenters),
            "total_sales_keyword_hits": total_sales_keywords,
            "total_likes_received": total_likes_received,
            "total_gift_diamonds": total_gift_diamonds,
            "products_captured": [
                {"product_id": k, "title": v} for k, v in products_seen.items()
            ],
        }
        summary_path = self.session_dir / "session_summary.json"
        with open(summary_path, "w", encoding="utf-8") as sf:
            json.dump(summary, sf, ensure_ascii=False, indent=2, default=str)

        print(f"[+] Đã xuất chuỗi thời gian 1s : {timeline_csv_path}")
        print(f"[+] Đã xuất thống kê phiên     : {summary_path}")

    async def stop(self):
        if not self.is_running and not self.client:
            return
        self.is_running = False
        if self.client and getattr(self.client, "connected", False):
            try:
                await self.client.disconnect()
            except Exception:
                pass

    def cleanup(self):
        self.is_running = False
        self.end_epoch = time.time()

        if self.duration_timer_task and not self.duration_timer_task.done():
            self.duration_timer_task.cancel()
        if self.ffmpeg_monitor_task and not self.ffmpeg_monitor_task.done():
            self.ffmpeg_monitor_task.cancel()

        self._stop_video_recording()

        if self.events_file and not self.events_file.closed:
            self._log_event("session_end", {
                "end_epoch": self.end_epoch,
                "ended_by_live_end": self.ended_by_live_end,
            })
            self.events_file.close()
            print("[+] Đã đóng file sự kiện events.jsonl.")

        self._export_session_dataset()

    async def start(self, known_room_id: Optional[int] = None):
        self.client = TikTokLiveClient(unique_id=f"@{self.unique_id}")
        apply_session(self.client)

        @self.client.on(ConnectEvent)
        async def on_connect(event: ConnectEvent):
            self.connect_epoch = time.time()
            self.is_running = True
            self.room_id = self.client.room_id or known_room_id
            self._setup_session(self.room_id)

            print(f"[+] Kết nối Webcast thành công tới @{self.unique_id} (Room ID: {self.room_id})")

            # Lưu room_info.json và lấy URL luồng video chất lượng cao nhất
            try:
                if getattr(self.client, "room_info", None):
                    self.room_info = self.client.room_info
                else:
                    self.room_info = await self.client._web.fetch_room_info()
            except Exception as e:
                print(f"[!] Không lấy được room_info đầy đủ: {e}")
                self.room_info = {}

            if self.room_info and self.session_dir:
                room_info_path = self.session_dir / "room_info.json"
                with open(room_info_path, "w", encoding="utf-8") as rf:
                    json.dump(self.room_info, rf, ensure_ascii=False, indent=2, default=str)
                print(f"[+] Đã lưu thông tin phòng live: {room_info_path.name}")

            stream_url, stream_type = self._select_best_stream_url(self.room_info)
            self.selected_stream_url = stream_url
            self.selected_stream_type = stream_type

            self._log_event("session_start", {
                "unique_id": self.unique_id,
                "room_id": self.room_id,
                "connect_epoch": self.connect_epoch,
                "stream_type": stream_type,
                "stream_url": stream_url,
                "room_title": self.room_info.get("title") if isinstance(self.room_info, dict) else None,
                "initial_user_count": self.room_info.get("user_count") if isinstance(self.room_info, dict) else None,
            })

            if self.record_video and stream_url:
                self._start_video_recording(stream_url, stream_type)
            elif self.max_duration_sec and not self.duration_timer_task:
                loop = asyncio.get_running_loop()
                self.duration_timer_task = loop.create_task(self._enforce_duration_limit())

        @self.client.on(CommentEvent)
        async def on_comment(event: CommentEvent):
            if self._is_duplicate_event(event):
                return
            u = extract_user_info( getattr(event, "user", None) )
            self._log_event("comment", {
                **u,
                "comment": getattr(event, "comment", ""),
                "content_language": getattr(event, "content_language", None),
                "user_is_super_fan": bool(getattr(event, "user_is_super_fan", False)),
            })

        @self.client.on(GiftEvent)
        async def on_gift(event: GiftEvent):
            if self._is_duplicate_event(event):
                return
            u = extract_user_info(getattr(event, "user", None))
            repeat_end = getattr(event, "repeat_end", 1)
            streaking = bool(getattr(event, "streaking", False))
            streak_finished = bool(repeat_end == 1 or not streaking)
            gift_obj = getattr(event, "gift", None)
            self._log_event("gift", {
                **u,
                "gift_id": getattr(event, "gift_id", None) or getattr(gift_obj, "id", None),
                "gift_name": getattr(gift_obj, "name", None) if gift_obj else None,
                "diamond_count": getattr(gift_obj, "diamond_count", 0) if gift_obj else 0,
                "repeat_count": getattr(event, "repeat_count", 1),
                "combo_count": getattr(event, "combo_count", 1),
                "repeat_end": repeat_end,
                "is_streak_end": streak_finished,
            })

        @self.client.on(LikeEvent)
        async def on_like(event: LikeEvent):
            if self._is_duplicate_event(event):
                return
            u = extract_user_info(getattr(event, "user", None))
            likes_cnt = getattr(event, "count", None) or getattr(event, "likes", None) or 1
            total_likes = getattr(event, "total", None) or getattr(event, "total_likes", None)
            self._log_event("like", {
                **u,
                "likes": likes_cnt,
                "total_likes": total_likes,
            })

        @self.client.on(RoomUserSeqEvent)
        async def on_viewer_update(event: RoomUserSeqEvent):
            if self._is_duplicate_event(event):
                return
            self._log_event("viewer_count", {
                "total_viewers": getattr(event, "total", None),
                "total_user": getattr(event, "total_user", None),
                "popularity": getattr(event, "popularity", None),
            })

        @self.client.on(OecLiveShoppingEvent)
        async def on_shopping(event: OecLiveShoppingEvent):
            if self._is_duplicate_event(event):
                return
            payload = self._extract_shopping_payload(event)
            self._log_event("shopping", payload)

        @self.client.on(RoomPinEvent)
        async def on_room_pin(event: RoomPinEvent):
            chat_msg = getattr(event, "chat_message", None)
            pinned_text = getattr(chat_msg, "comment", None) if chat_msg else getattr(event, "comment", None)
            self._log_event("room_pin_comment", {
                "action": getattr(event, "action", None),
                "pin_msg_id": getattr(event, "pin_msg_id", None),
                "pinned_text": pinned_text,
            })

        @self.client.on(ShareEvent)
        async def on_share(event: ShareEvent):
            u = extract_user_info(getattr(event, "user", None))
            self._log_event("share", {
                **u,
                "share_type": getattr(event, "share_type", None),
                "share_target": getattr(event, "share_target", None),
                "share_count": getattr(event, "share_count", None),
            })

        @self.client.on(FollowEvent)
        async def on_follow(event: FollowEvent):
            u = extract_user_info(getattr(event, "user", None))
            self._log_event("follow", {
                **u,
                "follow_count": getattr(event, "follow_count", None),
            })

        @self.client.on(JoinEvent)
        async def on_join(event: JoinEvent):
            u = extract_user_info(getattr(event, "user", None))
            self._log_event("join", {
                **u,
                "member_count": getattr(event, "member_count", None),
            })

        @self.client.on(LiveIntroEvent)
        async def on_live_intro(event: LiveIntroEvent):
            self._log_event("live_intro", safe_proto_to_dict(event))

        @self.client.on(CaptionEvent)
        async def on_caption(event: CaptionEvent):
            self._log_event("caption", safe_proto_to_dict(event))

        @self.client.on(LiveEndEvent)
        async def on_live_end(event: LiveEndEvent):
            print("\n[!] Phiên Livestream đã được chủ kênh kết thúc.")
            self.ended_by_live_end = True
            self._log_event("live_end", {})
            await self.stop()

        @self.client.on(DisconnectEvent)
        async def on_disconnect(event: DisconnectEvent):
            print("\n[*] Đã ngắt kết nối khỏi máy chủ Webcast.")
            self._log_event("disconnect", {})

        try:
            # Sử dụng connect() (future-blocking) và truyền trực tiếp room_id đã lấy qua API
            await self.client.connect(
                room_id=known_room_id,
                fetch_room_info=True,
                fetch_gift_info=False,
                fetch_live_check=False if known_room_id else True,
            )
        except asyncio.CancelledError:
            pass
        except Exception as e:
            print(f"[-] Lỗi kết nối Webcast: {e}")
        finally:
            self.cleanup()


async def wait_and_record(
    raw_target: str,
    output_dir: str,
    poll_interval: int,
    record_video: bool,
    max_duration: Optional[int],
    auto_reconnect: bool,
):
    unique_id = await resolve_tiktok_target(raw_target)
    print("=" * 70)
    print(" CÀO DỮ LIỆU LIVESTREAM BÁN HÀNG TIKTOK CHO HIGHLIGHT DETECTION")
    print(f" Đầu vào       : {raw_target}")
    print(f" Kênh mục tiêu : @{unique_id}")
    print(f" Ghi video     : {'BẬT (MPEG-TS -> MP4 +faststart)' if record_video else 'TẮT'}")
    if max_duration:
        print(f" Giới hạn giờ  : {max_duration} giây")
    print(f" Tự reconnect  : {'BẬT (tách part mới tránh lệch offset)' if auto_reconnect else 'TẮT'}")
    print("=" * 70)

    part_idx = 1
    active_collector: Optional[StreamHighlightCollector] = None
    stop_requested = False

    def handle_sig():
        nonlocal stop_requested
        stop_requested = True
        if active_collector:
            active_collector.ended_by_user_or_timer = True
            asyncio.create_task(active_collector.stop())

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, handle_sig)
        except NotImplementedError:
            pass

    while not stop_requested:
        print(f"[*] Đang kiểm tra trạng thái live của kênh @{unique_id}...")
        room_id, is_live = await fetch_room_and_live_status(unique_id)

        if is_live and room_id:
            print(f"[+] Kênh @{unique_id} ĐANG LIVE (Room ID: {room_id})! Bắt đầu thu thập (Part {part_idx})...")
            active_collector = StreamHighlightCollector(
                unique_id=unique_id,
                output_base_dir=output_dir,
                record_video=record_video,
                max_duration_sec=max_duration,
                part_index=part_idx,
            )
            await active_collector.start(known_room_id=room_id)

            if stop_requested or active_collector.ended_by_user_or_timer or active_collector.ended_by_live_end:
                break

            if not auto_reconnect:
                break

            print("[!] Kết nối bị ngắt nhưng chưa có tín hiệu kết thúc live. Chờ 5s để kiểm tra và reconnect...")
            part_idx += 1
            await asyncio.sleep(5)
        else:
            now_str = datetime.now().strftime("%H:%M:%S")
            print(f"[{now_str}] Kênh @{unique_id} hiện CHƯA live. Chờ {poll_interval}s kiểm tra lại... (Nhấn Ctrl+C để dừng)")
            await asyncio.sleep(poll_interval)


def main():
    parser = argparse.ArgumentParser(
        description="TikTok Live Multimodal & E-Commerce Collector for Highlight Detection"
    )
    parser.add_argument(
        "target",
        nargs="?",
        default=None,
        help="Link livestream TikTok (full URL, short link vm/vt.tiktok.com) hoặc @username",
    )
    parser.add_argument(
        "-u", "--user", "--url",
        dest="user_flag",
        default=None,
        help="Link livestream TikTok hoặc @username (tương đương tham số vị trí target)",
    )
    parser.add_argument(
        "-o", "--output-dir",
        default="data",
        help="Thư mục gốc lưu dữ liệu (mặc định: data)",
    )
    parser.add_argument(
        "-d", "--duration",
        type=int,
        default=None,
        help="Giới hạn thời gian cào (giây). Tự động dừng và xuất dataset sau N giây.",
    )
    parser.add_argument(
        "--no-video",
        action="store_true",
        help="Chỉ thu thập sự kiện Webcast (chat/shop/gift/like), không ghi video",
    )
    parser.add_argument(
        "--poll-interval",
        type=int,
        default=30,
        help="Chu kỳ kiểm tra lại (giây) nếu kênh chưa live (mặc định: 30s)",
    )
    parser.add_argument(
        "--no-reconnect",
        action="store_true",
        help="Tắt chế độ tự động reconnect khi rớt mạng giữa chừng",
    )
    parser.add_argument(
        "--sessionid",
        default=None,
        help="Cookie sessionid của tài khoản TikTok đã đăng nhập (vượt giới hạn độ tuổi / stream bị khóa)",
    )
    parser.add_argument(
        "--tt-target-idc",
        default=None,
        help="Cookie tt-target-idc (data center của tài khoản, ví dụ eu-ttp2 / alisg). Tùy chọn, đi kèm --sessionid",
    )
    args = parser.parse_args()

    global TIKTOK_SESSIONID, TIKTOK_TT_TARGET_IDC
    TIKTOK_SESSIONID = args.sessionid
    TIKTOK_TT_TARGET_IDC = args.tt_target_idc
    if TIKTOK_SESSIONID:
        print("[*] Đã bật chế độ đăng nhập bằng sessionid TikTok.")

    raw_target = args.target or args.user_flag or "https://www.tiktok.com/@vexreview68/live"

    try:
        asyncio.run(
            wait_and_record(
                raw_target=raw_target,
                output_dir=args.output_dir,
                poll_interval=args.poll_interval,
                record_video=not args.no_video,
                max_duration=args.duration,
                auto_reconnect=not args.no_reconnect,
            )
        )
    except KeyboardInterrupt:
        print("\n[!] Đã dừng tiến trình thu thập bởi người dùng.")


if __name__ == "__main__":
    main()
