FROM python:3.11-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ffmpeg curl ca-certificates \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Install QuickJS-NG static binary (~2.4 MB, ~15 MB RAM vs Deno's 400+ MB OOM on Render 512 MB!)
RUN curl -fsSL https://github.com/quickjs-ng/quickjs/releases/latest/download/qjs-linux-x86_64 -o /usr/local/bin/qjs \
    && chmod +x /usr/local/bin/qjs \
    && /usr/local/bin/qjs --version

WORKDIR /app
COPY requirements.txt .
RUN pip3 install --no-cache-dir -U -r requirements.txt

RUN mkdir -p /etc/yt-dlp \
    && printf "%s\n" "--js-runtimes quickjs" > /etc/yt-dlp/config \
    && python3 -c "from yt_dlp.utils._jsruntime import QuickJsRuntime; info = QuickJsRuntime().info; assert info and info.supported, f'QuickJS unsupported: {info}'; print('QuickJS ready:', info.name, info.version)"

COPY . .

CMD ["sh", "-c", "uvicorn app:app --host 0.0.0.0 --port ${PORT:-8000} --workers 1"]
