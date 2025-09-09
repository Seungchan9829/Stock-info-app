import requests, threading
from urllib3.util.retry import Retry
from requests.adapters import HTTPAdapter

tls = threading.local()

class TimeoutHttpAdapter(HTTPAdapter):
    def __init__(self, *args, timeout=30, **kwargs):
        self._timeout = timeout
        super().__init__(*args, **kwargs)
    
    def send(self, request, **kwargs):
        kwargs.setdefault("timeout", self._timeout)
        return super().send(request, **kwargs)

def build_session(timeout = (5, 15), pool_connection = 12, pool_maxsize = 8):
    s = requests.Session()

    retry = Retry(
        total = 5,
        connect = 3,
        read = 3,
        backoff_factor=0.8,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset(["GET", "HEAD", "OPTIONS"]),
        raise_on_status=False,
    )

    adapter = TimeoutHttpAdapter(timeout=timeout, pool_connections=pool_connection, pool_maxsize=pool_maxsize)
    adapter.max_retries = retry
    s.mount("https://", adapter)
    s.mount("http://", adapter)
    s.headers["User-Agent"] = (
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome Safari"
    )
    return s

def init_worker():
    tls.session = build_session()

def get_session():

    s = getattr(tls, "session", None)
    if s is None:
        s = build_session()
        tls.session = s
    return s