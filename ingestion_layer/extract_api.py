import os
from typing import Tuple, List, Dict, Optional, Any,Union
import requests
from logs.logger_config import setup_logger
from ingestion_layer.config import GITHUB_API,GITHUB_TOKEN , GITHUB_TIMEOUT,POOL_INTERVAL
import time

# Lấy đúng tên file module, KHÔNG phụ thuộc vào main
script_name = os.path.splitext(os.path.basename(__file__))[0]

# Sử dụng tên file (script_name) làm tên logger
logger = setup_logger(script_name, __file__)

#Xaay ddựng header
def build_header(etag: Optional[str] = None) -> Dict[str, str]:
    headers = {
        "Accept" : "application/vnd.github+json",
        "User-Agent" : "github-realtime-tracker"
    }

    if GITHUB_TOKEN:
       headers["Authorization"] = f"Bearer {GITHUB_TOKEN}"

    if etag :
        headers["If-None-Match"] = etag
    return headers

#Xử lý khi đạt giới hạn requests dữ liệu
def handle_rate_limit( response : requests.Response ):
    if response.status_code == 403:
        reset_time= response.headers.get("X-RateLimit-Reset")
        if reset_time:
            sleep_time = int(reset_time) - int(time.time())
            if sleep_time > 0 :
                logger.info(f"[RATE LIMIT] Sleeping {sleep_time}s")
                time.sleep(sleep_time)
    elif response.status_code == 429:
        retry_after = response.headers.get("Retry-After")
        if retry_after:
            sleep_seconds = int(retry_after)
        else:
            # fallback nếu không có header
            sleep_seconds = 60
        logger.info(f"[RATE LIMIT 429] Sleeping {sleep_seconds}s")
        time.sleep(sleep_seconds)


def get_api(etag: Optional[str] = None) -> Union[None,Tuple[Any, Optional[str]],Tuple[List[Any], Optional[str]]]:
    try :
        headers = build_header(etag)
        logger.info("Đang gọi API")

        response = requests.get(GITHUB_API , headers = headers,timeout=GITHUB_TIMEOUT)

        if response.status_code != 200 :
            logger.error(f"API đang trả về lỗi {response.status_code}")
            return [],None

        # Không có sự kiênn mới
        if response.status_code == 304 :
            return [], etag

        #rate limit
        if response.status_code == 403 :
            return [] , etag

        new_etag = response.headers.get("ETag")
        events = response.json()

        return  events , new_etag

    except requests.exceptions.RequestException as e :
        logger.error(f"Lỗi khi kết lỗi với API : {e}")
    except Exception as e :
        logger.error(f"Nội dung lỗi : {e}")
    finally :
        logger.info(f"<<Chương trình đã kết thúc >>\n")