# PO-token helper (makes YouTube work better from cloud servers)
FROM brainicism/bgutil-ytdlp-pot-provider:latest AS pot

FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg libstdc++6 && rm -rf /var/lib/apt/lists/*
COPY --from=pot /usr/local/bin/node /usr/local/bin/node
COPY --from=pot /app /pot
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
ENV PORT=8000 OMNIDL_FILE_TTL_HOURS=2
EXPOSE 8000
CMD ["sh","-c","(cd /pot && node build/main.js --port 4416 > /tmp/pot.log 2>&1 &) ; python app.py"]
